using System.Buffers.Binary;
using System.IO.Compression;
using K4os.Compression.LZ4;
using ZstdSharp;

namespace ZarrNET;

/// <summary>
/// Blosc bytes-to-bytes codec.
///
/// Blosc is a meta-compressor: it applies an optional shuffle filter to improve
/// compressibility, then compresses each block with an inner codec (lz4, zstd, zlib,
/// blosclz, snappy). The 16-byte Blosc1 frame header stores the parameters needed
/// to decode, so decoding is self-describing from the frame alone.
///
/// Blosc1 frame layout:
///   [16-byte header]
///   [bstarts table: nblocks x int32] -- byte offsets of each block from the start of the frame
///   [block data -- nblocks contiguous compressed/raw blocks]
///
/// Shuffle is applied per-block before compression, so unshuffle must also be per-block.
///
/// Supported inner codecs: lz4, lz4hc, zstd, zlib
/// Bit-shuffle decoding is supported; bit-shuffle encoding, blosclz and snappy are unsupported.
///
/// NuGet dependencies:
///   K4os.Compression.LZ4  (lz4 / lz4hc inner codec)
///   ZstdSharp.Port         (zstd inner codec -- already a project dependency)
/// </summary>
public sealed class BloscCodec : IZarrCodec
{
    private const int MinBufferSize = 128;
    private const int MaxBlockSize = (int.MaxValue - 255 * sizeof(int)) / 3; // BLOSC_MAX_BLOCKSIZE
    private const byte DontSplit = 0x10;

    public string Name => "blosc";

    // Encoding configuration -- decoding always reads these from the frame header.
    private readonly BloscInternalCodec _cname;
    private readonly int                _clevel;
    private readonly BloscShuffle       _shuffle;
    private readonly int                _typesize;
    private readonly int                _blocksize;   // 0 = use blosc default

    /// <param name="cname">Inner compressor name: "lz4", "lz4hc", "zstd", "zlib".</param>
    /// <param name="clevel">Compression level. Meaning is inner-codec-specific.</param>
    /// <param name="shuffle">Shuffle filter applied before compression.</param>
    /// <param name="typesize">Element size in bytes, used by the shuffle filter.</param>
    /// <param name="blocksize">Uncompressed block size in bytes. 0 = auto (256 KiB).</param>
    public BloscCodec(
        string       cname     = "lz4",
        int          clevel    = 5,
        BloscShuffle shuffle   = BloscShuffle.ByteShuffle,
        int          typesize  = 1,
        int          blocksize = 0)
    {
        if (typesize is < 0 or > 255)
            throw new ArgumentOutOfRangeException(nameof(typesize));
        if (blocksize is < 0 or > MaxBlockSize)
            throw new ArgumentOutOfRangeException(nameof(blocksize));

        _cname     = ParseInternalCodecName(cname);
        _clevel    = clevel;
        _shuffle   = shuffle;
        _typesize  = Math.Max(1, typesize);
        _blocksize = blocksize;
    }

    // -------------------------------------------------------------------------
    // IZarrCodec
    // -------------------------------------------------------------------------

    public Task<byte[]> DecodeAsync(byte[] input, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();

        var header = ParseFrameHeader(input);
        if (header.IsMemcpy)
            return Task.FromResult(input[16..]);

        // Check the table and every stream boundary before allocating the decoded chunk.
        var order = GetPhysicalOrder(input, header);
        ProcessBlocks(input, header, order, null);
        var output = new byte[header.UncompressedBytes];
        ProcessBlocks(input, header, order, output);
        return Task.FromResult(output);
    }

    public Task<byte[]> EncodeAsync(byte[] input, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();

        if (_shuffle is not (BloscShuffle.None or BloscShuffle.ByteShuffle))
            throw new NotSupportedException($"Unsupported Blosc shuffle mode: {_shuffle}.");

        var blockSize = ResolveBlockSize(_blocksize, input.Length);
        var blockCount = input.Length == 0 ? 0 : 1 + (input.Length - 1) / blockSize;
        var frame = _clevel == 0 || input.Length < MinBufferSize
            ? WriteFrame(input, blockSize, null)
            : CompressAndWriteFrame(input, blockSize, blockCount);

        return Task.FromResult(frame);
    }

    // -------------------------------------------------------------------------
    // Frame header
    // -------------------------------------------------------------------------

    /// <summary>
    /// Blosc1 frame header -- 16 bytes, all fields little-endian.
    /// </summary>
    private readonly struct BloscFrameHeader
    {
        public BloscInternalCodec InternalCodec     { get; init; }  // flags bits 5-7
        public BloscShuffle       Shuffle           { get; init; }  // flags bits 0,2
        public bool               Legacy            { get; init; }
        public int                FullBlockStreams  { get; init; }
        public bool               IsMemcpy          { get; init; }  // flags bit 1 (0x02): raw copy, no bstarts
        public int                TypeSize          { get; init; }  // byte 3
        public int                UncompressedBytes { get; init; }  // bytes 4-7
        public int                BlockSize         { get; init; }  // bytes 8-11
        public int                BlockCount        { get; init; }
    }

    private static BloscFrameHeader ParseFrameHeader(byte[] frame)
    {
        if (frame.Length < 16)
            throw new InvalidDataException(
                $"Blosc frame too short: {frame.Length} bytes (minimum 16 for header).");

        var flags    = frame[2];
        var typeSize = frame[3];
        var legacy   = frame[0] == 1;
        if (frame[0] is not (1 or 2) || frame[1] != 1 || (flags & 0x08) != 0 || (flags & 5) == 5)
            throw new InvalidDataException("Invalid or unsupported Blosc1 header.");

        var uncompressedBytes = BinaryPrimitives.ReadInt32LittleEndian(frame.AsSpan(4,  4));
        var blockSize         = BinaryPrimitives.ReadInt32LittleEndian(frame.AsSpan(8,  4));
        var compressedBytes   = BinaryPrimitives.ReadInt32LittleEndian(frame.AsSpan(12, 4));

        if (compressedBytes > frame.Length)
            throw new InvalidDataException(
                $"Truncated Blosc frame. The header declares {compressedBytes} bytes, but only {frame.Length} are available.");

        var byteShuffle = (flags & 0x01) != 0;
        var isMemcpy    = (flags & 0x02) != 0;
        var bitShuffle  = (flags & 0x04) != 0;
        var internalId  = (BloscInternalCodec)(flags >> 5);
        var dontSplit   = (flags & DontSplit) != 0;

        if (typeSize == 0 || blockSize is <= 0 or > MaxBlockSize ||
            uncompressedBytes < 0 || uncompressedBytes > Array.MaxLength ||
            compressedBytes != frame.Length ||
            (!legacy && uncompressedBytes > 0 && blockSize > uncompressedBytes))
            throw new InvalidDataException("Invalid Blosc frame sizes.");

        // d7f500e used bit 4 to signal a split, including on short final blocks.
        // Never guess a layout for a damaged version 2 frame.
        if (legacy && (isMemcpy || bitShuffle || dontSplit != (byteShuffle && typeSize > 1)))
            throw new InvalidDataException("Unrecognized legacy Blosc frame.");

        if (isMemcpy)
        {
            if (uncompressedBytes != frame.Length - 16)
                throw new InvalidDataException("Incorrect Blosc raw copy length.");
            return new BloscFrameHeader { IsMemcpy = true };
        }

        if (internalId is not (BloscInternalCodec.Lz4 or BloscInternalCodec.Zstd or BloscInternalCodec.Zlib))
            throw new NotSupportedException($"Unsupported Blosc compressor: {internalId}.");

        if (uncompressedBytes == 0)
            throw new InvalidDataException("Empty compressed Blosc frame.");
        var blockCount = 1 + (uncompressedBytes - 1) / blockSize;
        if (blockCount > (frame.Length - 16) / 8)
            throw new InvalidDataException("Truncated Blosc block table or stream headers.");

        var split = legacy ? dontSplit : !dontSplit && CanSplit(blockSize, typeSize);
        if (!legacy && split && blockSize % typeSize != 0)
            throw new InvalidDataException("Blosc split streams must cover the entire block.");

        return new BloscFrameHeader
        {
            InternalCodec     = internalId,
            Shuffle           = bitShuffle ? BloscShuffle.BitShuffle
                              : byteShuffle ? BloscShuffle.ByteShuffle : BloscShuffle.None,
            Legacy            = legacy,
            FullBlockStreams  = split ? typeSize : 1,
            TypeSize          = typeSize,
            UncompressedBytes = uncompressedBytes,
            BlockSize         = blockSize,
            BlockCount        = blockCount,
        };
    }

    // C-Blosc blosc_d also applies these limits to chunks predating the dont_split bit.
    private static bool CanSplit(int blockSize, int typeSize) =>
        typeSize is > 1 and <= 16 && blockSize / typeSize >= MinBufferSize;

    // -------------------------------------------------------------------------
    // Block decompression
    // -------------------------------------------------------------------------

    private static int BlockStart(byte[] frame, int index) =>
        BinaryPrimitives.ReadInt32LittleEndian(frame.AsSpan(16 + index * 4));

    // Parallel C-Blosc writers can complete blocks out of logical order.
    // Avoid allocating an index for the usual ordered case.
    private static int[]? GetPhysicalOrder(byte[] frame, BloscFrameHeader header)
    {
        for (int i = 1; i < header.BlockCount; i++)
        {
            if (BlockStart(frame, i) >= BlockStart(frame, i - 1))
                continue;
            if (header.Legacy)
                throw new InvalidDataException("Unordered legacy Blosc blocks.");
            var order = Enumerable.Range(0, header.BlockCount).ToArray();
            Array.Sort(order, (a, b) => BlockStart(frame, a).CompareTo(BlockStart(frame, b)));
            return order;
        }
        return null;
    }

    // A null output performs only structural validation. Following physical order
    // lets the same cursor detect gaps, overlaps, duplicate offsets and trailing data.
    private static void ProcessBlocks(byte[] frame, BloscFrameHeader header, int[]? order, byte[]? output)
    {
        int position = 16 + 4 * header.BlockCount;
        for (int i = 0; i < header.BlockCount; i++)
        {
            int index = order?[i] ?? i;
            if (BlockStart(frame, index) != position)
                throw new InvalidDataException("Invalid Blosc block offset.");

            int start = index * header.BlockSize;
            int length = Math.Min(header.BlockSize, header.UncompressedBytes - start);
            int streams = header.Legacy || length == header.BlockSize ? header.FullBlockStreams : 1;
            int written = 0;
            for (int j = 0; j < streams; j++)
            {
                // Only the old writer split uneven blocks, putting extra bytes first.
                int size = length / streams + (j < length % streams ? 1 : 0);
                if (frame.Length - position < 4)
                    throw new InvalidDataException("Missing Blosc stream length.");
                int stored = BinaryPrimitives.ReadInt32LittleEndian(frame.AsSpan(position));
                position += 4;
                if (stored < 0 || stored > frame.Length - position || (size == 0 && stored != 0))
                    throw new InvalidDataException("Invalid Blosc stream length.");

                if (output != null)
                {
                    var dest = output.AsSpan(start + written, size);
                    if (stored == 0)
                        dest.Clear();
                    else if (stored == size)
                        frame.AsSpan(position, stored).CopyTo(dest);
                    else
                        DecompressBlock(header, frame, position, stored, dest);
                }
                written += size;
                position += stored;
            }

            // The old writer skipped shuffling the entire block for fractional elements.
            if (output != null && (!header.Legacy || length % header.TypeSize == 0))
                ApplyUnshuffle(output.AsSpan(start, length), header.TypeSize, header.Shuffle);
        }
        if (position != frame.Length)
            throw new InvalidDataException("Trailing data in Blosc frame.");
    }

    private static void DecompressBlock(
        BloscFrameHeader header, byte[] frame, int position, int stored, Span<byte> output)
    {
        var compressed = frame.AsSpan(position, stored);
        int decoded;
        switch (header.InternalCodec)
        {
            case BloscInternalCodec.Lz4:
                decoded = LZ4Codec.Decode(compressed, output);
                break;
            case BloscInternalCodec.Zstd:
                using (var decompressor = new Decompressor())
                {
                    try { decoded = decompressor.Unwrap(compressed, output); }
                    catch (ZstdException ex) { throw new InvalidDataException("Invalid Blosc Zstd stream.", ex); }
                }
                break;
            case BloscInternalCodec.Zlib:
                DecompressZlibBlock(frame, position, stored, output, header.Legacy);
                return;
            default:
                throw new NotSupportedException($"Unsupported Blosc compressor: {header.InternalCodec}.");
        }
        if (decoded != output.Length)
            throw new InvalidDataException($"Blosc decoded {decoded} bytes, expected {output.Length}.");
    }

    // DeflateStream can treat EOF as success even if the zlib trailer is incomplete.
    // A complete stream reaches its end marker without reading past the supplied slice.
    private sealed class ZlibInput(byte[] frame, int start, int count)
        : MemoryStream(frame, start, count, writable: false)
    {
        public override int Read(byte[] buffer, int offset, int count) =>
            Position == Length && count > 0
                ? throw new InvalidDataException("Truncated Blosc zlib stream.")
                : base.Read(buffer, offset, count);

        public override int Read(Span<byte> buffer) =>
            Position == Length && !buffer.IsEmpty
                ? throw new InvalidDataException("Truncated Blosc zlib stream.")
                : base.Read(buffer);
    }

    private static void DecompressZlibBlock(byte[] frame, int start, int count, Span<byte> output, bool legacy)
    {
        using var input = new ZlibInput(frame, start, count);
        using Stream inflater = legacy
            ? new DeflateStream(input, CompressionMode.Decompress)
            : new ZLibStream(input, CompressionMode.Decompress);
        try
        {
            inflater.ReadExactly(output);
        }
        catch (EndOfStreamException ex)
        {
            throw new InvalidDataException("Short Blosc zlib stream.", ex);
        }
        if (inflater.ReadByte() != -1 || input.Position != input.Length)
            throw new InvalidDataException("Excess data in Blosc zlib stream.");
    }

    // -------------------------------------------------------------------------
    // Shuffle / unshuffle
    // -------------------------------------------------------------------------

    /// <summary>
    /// Byte shuffle: groups bytes by their position within each T-byte element.
    /// Applied per-block before compression.
    /// e.g. typesize=2, input=[A0 A1 B0 B1], output=[A0 B0 A1 B1]
    /// where A0/B0 are low bytes and A1/B1 are high bytes.
    /// </summary>
    private static byte[] ApplyShuffle(ReadOnlySpan<byte> input, int typesize)
    {
        if (typesize <= 1)
            return input.ToArray();

        var output    = new byte[input.Length];
        var nElements = input.Length / typesize;

        for (int bytePos = 0; bytePos < typesize; bytePos++)
        {
            for (int elem = 0; elem < nElements; elem++)
            {
                output[bytePos * nElements + elem] = input[elem * typesize + bytePos];
            }
        }

        input[(nElements * typesize)..].CopyTo(output.AsSpan(nElements * typesize));
        return output;
    }

    /// <summary>
    /// Byte unshuffle: reverses the shuffle transform. Operates in-place via a temp buffer.
    /// Applied per-block after decompression.
    /// </summary>
    private static void ApplyUnshuffle(Span<byte> data, int typesize, BloscShuffle shuffle)
    {
        if (shuffle == BloscShuffle.None)
            return;

        if (shuffle == BloscShuffle.BitShuffle)
        {
            if (data.Length % typesize != 0)
                throw new InvalidDataException("Invalid Blosc bit-shuffled block length.");
            ApplyBitUnshuffle(data, typesize);
            return;
        }

        if (typesize <= 1)
            return;

        var temp      = new byte[data.Length];
        var nElements = data.Length / typesize;

        for (int bytePos = 0; bytePos < typesize; bytePos++)
        {
            for (int elem = 0; elem < nElements; elem++)
            {
                temp[elem * typesize + bytePos] = data[bytePos * nElements + elem];
            }
        }

        temp.AsSpan(0, nElements * typesize).CopyTo(data);
    }

    /// <summary>
    /// Reverses Blosc/Bitshuffle's scalar bit transpose. Bitshuffle stores one row
    /// for every bit of every byte in an element. Each byte in a row contains that
    /// bit for eight consecutive elements.
    /// </summary>
    private static void ApplyBitUnshuffle(Span<byte> data, int typesize)
    {
        var elementCount = data.Length / typesize;
        if (elementCount % 8 != 0)
            throw new InvalidDataException(
                $"A bit-shuffled Blosc block must contain a multiple of 8 elements; " +
                $"got {elementCount} elements of {typesize} bytes.");

        var bytesPerBitRow = elementCount / 8;
        var groupedBits = new byte[data.Length];

        // Convert the bit-row layout into groups containing eight bit-plane bytes
        // for each byte position within an element.
        for (int bytePos = 0; bytePos < typesize; bytePos++)
        {
            for (int group = 0; group < bytesPerBitRow; group++)
            {
                for (int bit = 0; bit < 8; bit++)
                {
                    groupedBits[group * 8 * typesize + bytePos * 8 + bit] =
                        data[(bytePos * 8 + bit) * bytesPerBitRow + group];
                }
            }
        }

        var output = new byte[data.Length];
        for (int groupOffset = 0; groupOffset < data.Length; groupOffset += 8 * typesize)
        {
            for (int bytePos = 0; bytePos < typesize; bytePos++)
            {
                var bits = BinaryPrimitives.ReadUInt64LittleEndian(
                    groupedBits.AsSpan(groupOffset + bytePos * 8, 8));
                bits = TransposeBits8x8(bits);

                for (int element = 0; element < 8; element++)
                {
                    output[groupOffset + element * typesize + bytePos] = (byte)bits;
                    bits >>= 8;
                }
            }
        }

        output.AsSpan().CopyTo(data);
    }

    private static ulong TransposeBits8x8(ulong value)
    {
        var temp = (value ^ (value >> 7)) & 0x00AA00AA00AA00AAUL;
        value ^= temp ^ (temp << 7);
        temp = (value ^ (value >> 14)) & 0x0000CCCC0000CCCCUL;
        value ^= temp ^ (temp << 14);
        temp = (value ^ (value >> 28)) & 0x00000000F0F0F0F0UL;
        return value ^ temp ^ (temp << 28);
    }

    // -------------------------------------------------------------------------
    // Block compression + frame writing (for encode)
    // -------------------------------------------------------------------------

    private byte[] CompressAndWriteFrame(byte[] input, int blockSize, int blockCount)
    {
        var nSplits          = SplitOnWrite(blockSize) ? _typesize : 1;
        var compressedBlocks = new byte[blockCount][];

        for (int blockIdx = 0; blockIdx < blockCount; blockIdx++)
        {
            var isLastBlock = blockIdx == blockCount - 1;
            var blockStart  = blockIdx * blockSize;
            var blockLength = isLastBlock ? input.Length - blockStart : blockSize;
            var blockSpan   = input.AsSpan(blockStart, blockLength);

            compressedBlocks[blockIdx] = CompressBlockToStreams(blockSpan, blockLength == blockSize ? nSplits : 1);
        }

        return WriteFrame(input, blockSize, compressedBlocks);
    }

    /// <summary>
    /// Shuffles the block then compresses it as nSplits independent streams,
    /// each prefixed by its int32 csize. Returns all streams concatenated.
    /// </summary>
    private byte[] CompressBlockToStreams(ReadOnlySpan<byte> block, int nSplits)
    {
        var shuffled  = _shuffle == BloscShuffle.None
            ? block.ToArray()
            : ApplyShuffle(block, _typesize);

        if (nSplits == 1)
        {
            var compressed = CompressBlock(shuffled, shuffled.Length);
            var stream     = new byte[4 + compressed.Length];
            BinaryPrimitives.WriteInt32LittleEndian(stream.AsSpan(0, 4), compressed.Length);
            compressed.CopyTo(stream, 4);
            return stream;
        }

        // Only full, element-aligned blocks can be split.
        var splitSize   = shuffled.Length / nSplits;
        var streamParts = new byte[nSplits][];

        for (int splitIdx = 0; splitIdx < nSplits; splitIdx++)
        {
            var segment    = shuffled.AsSpan(splitIdx * splitSize, splitSize).ToArray();
            var compressed = CompressBlock(segment, splitSize);
            var part       = new byte[4 + compressed.Length];
            BinaryPrimitives.WriteInt32LittleEndian(part.AsSpan(0, 4), compressed.Length);
            compressed.CopyTo(part, 4);
            streamParts[splitIdx] = part;
        }

        var totalSize = streamParts.Sum(p => p.Length);
        var result    = new byte[totalSize];
        var pos       = 0;
        foreach (var part in streamParts) { part.CopyTo(result, pos); pos += part.Length; }
        return result;
    }

    private byte[] CompressBlock(byte[] input, int uncompressedSize)
    {
        var compressed = _cname switch
        {
            BloscInternalCodec.Lz4  => CompressLz4Block(input),
            BloscInternalCodec.Zstd => CompressZstdBlock(input),
            BloscInternalCodec.Zlib => CompressZlibBlock(input),
            _                       => throw new NotSupportedException(
                                           $"Blosc encoding with inner codec '{_cname}' is not supported.")
        };

        // If compression expanded the data, store the block raw (Blosc convention).
        return compressed.Length >= uncompressedSize
            ? input[..uncompressedSize]
            : compressed;
    }
    private static byte[] CompressLz4Block(byte[] input)
    {
        var maxSize = LZ4Codec.MaximumOutputSize(input.Length);
        var buffer  = new byte[maxSize];
        var encoded = LZ4Codec.Encode(input.AsSpan(), buffer.AsSpan());
        return buffer[..encoded];
    }

    private byte[] CompressZstdBlock(byte[] input)
    {
        using var compressor = new Compressor(_clevel);
        return compressor.Wrap(input).ToArray();
    }

    private static byte[] CompressZlibBlock(byte[] input)
    {
        using var outputStream = new MemoryStream();
        using (var deflate = new ZLibStream(outputStream, CompressionLevel.Optimal))
        {
            deflate.Write(input);
        }
        return outputStream.ToArray();
    }

    // -------------------------------------------------------------------------
    // Frame writing
    // -------------------------------------------------------------------------

    /// <summary>
    /// Writes the Blosc1 frame. compressedBlocks[j] already contains the complete stream bytes
    /// for block j (csize-prefixed splits concatenated by CompressBlockToStreams).
    /// bstarts[j] is the absolute frame offset to the start of block j's stream data.
    /// </summary>
    private byte[] WriteFrame(byte[] input, int blockSize, byte[][]? compressedBlocks)
    {
        int nblocks = compressedBlocks?.Length ?? 0;
        long stored = 4L * nblocks + (compressedBlocks?.Sum(b => (long)b.Length) ?? 0);
        bool memcpy = compressedBlocks == null || stored >= input.Length;
        var frame = new byte[checked(16 + (memcpy ? input.Length : (int)stored))];

        frame[0] = 2;  // BLOSC_VERSION_FORMAT
        frame[1] = 1;  // compressor format for all supported codecs
        frame[2] = BuildFlagsField(blockSize);
        frame[3] = (byte)_typesize;

        BinaryPrimitives.WriteInt32LittleEndian(frame.AsSpan(4),  input.Length);
        BinaryPrimitives.WriteInt32LittleEndian(frame.AsSpan(8),  blockSize);
        BinaryPrimitives.WriteInt32LittleEndian(frame.AsSpan(12), frame.Length);

        if (memcpy)
        {
            frame[2] |= 0x02;
            input.CopyTo(frame, 16);
            return frame;
        }

        var bstartsBase = 16;
        var writePos    = bstartsBase + nblocks * 4;  // ntbytes starts here, matching c-blosc

        for (int blockIdx = 0; blockIdx < nblocks; blockIdx++)
        {
            BinaryPrimitives.WriteInt32LittleEndian(
                frame.AsSpan(bstartsBase + blockIdx * 4, 4),
                writePos);  // absolute frame offset

            compressedBlocks![blockIdx].CopyTo(frame, writePos);
            writePos += compressedBlocks[blockIdx].Length;
        }

        return frame;
    }

    private bool SplitOnWrite(int blockSize) =>
        _shuffle == BloscShuffle.ByteShuffle && CanSplit(blockSize, _typesize);

    private byte BuildFlagsField(int blockSize)
    {
        int shuffle = _shuffle == BloscShuffle.ByteShuffle ? 1 : 0;
        int splitFlag = SplitOnWrite(blockSize) ? 0 : DontSplit;
        return (byte)(shuffle | splitFlag | ((int)_cname << 5));
    }

    // -------------------------------------------------------------------------
    // Helpers
    // -------------------------------------------------------------------------

    private int ResolveBlockSize(int configuredBlockSize, int totalSize)
    {
        if (totalSize < _typesize)
            return 1;

        const int DefaultBlockSize = 256 * 1024;
        int requested = configuredBlockSize == 0 ? DefaultBlockSize : Math.Max(MinBufferSize, configuredBlockSize);
        int size = Math.Min(totalSize, requested);
        return size < _typesize ? _typesize : size - size % _typesize;
    }

    private static BloscInternalCodec ParseInternalCodecName(string name)
    {
        return name.ToLowerInvariant() switch
        {
            "lz4"     => BloscInternalCodec.Lz4,
            "lz4hc"   => BloscInternalCodec.Lz4,    // same decompressor as lz4
            "zstd"    => BloscInternalCodec.Zstd,
            "zlib"    => BloscInternalCodec.Zlib,
            "blosclz" => throw new NotSupportedException(
                             "BloscLZ inner codec is not yet supported. Use 'lz4', 'zstd', or 'zlib'."),
            "snappy"  => throw new NotSupportedException(
                             "Snappy inner codec is not yet supported. Use 'lz4', 'zstd', or 'zlib'."),
            _         => throw new ArgumentException(
                             $"Unknown Blosc inner codec name: '{name}'.")
        };
    }
}

// =============================================================================
// Supporting enums
// =============================================================================

/// <summary>Shuffle filter mode stored in the Blosc frame header flags byte.</summary>
public enum BloscShuffle
{
    None        = 0,
    ByteShuffle = 1,
    BitShuffle  = 2
}

/// <summary>
/// Inner compressor IDs encoded in bits 5-7 of the Blosc1 frame flags byte.
/// LZ4 and LZ4HC share the same ID (1) because they use the same decompressor.
/// </summary>
internal enum BloscInternalCodec
{
    BloscLZ = 0,
    Lz4     = 1,    // also covers LZ4HC -- same decompressor, same frame ID
    Snappy  = 2,
    Zlib    = 3,
    Zstd    = 4
}
