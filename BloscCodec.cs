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
///   [bstarts table: nblocks x int32] -- absolute byte offsets of each block
///   [block data -- nblocks contiguous compressed/raw blocks]
///
/// Shuffle is applied per-block before compression, so unshuffle must also be per-block.
///
/// Supported inner codecs: lz4, lz4hc, zstd, zlib
/// Unsupported (throws NotSupportedException): blosclz, snappy
///
/// NuGet dependencies:
///   K4os.Compression.LZ4  (lz4 / lz4hc inner codec)
///   ZstdSharp.Port         (zstd inner codec -- already a project dependency)
/// </summary>
public sealed class BloscCodec : IZarrCodec
{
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
        var output = new byte[header.UncompressedBytes];

        DecompressBlocks(input.AsSpan(0, header.CompressedBytes), header, output);

        return Task.FromResult(output);
    }

    public Task<byte[]> EncodeAsync(byte[] input, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();

        if (_shuffle == BloscShuffle.BitShuffle)
            throw new NotSupportedException("Blosc bit-shuffle encoding is not supported.");

        int blockSize = ResolveBlockSize(_blocksize, input.Length);
        if (_clevel == 0 || input.Length == 0 || _typesize > byte.MaxValue ||
            (_shuffle != BloscShuffle.None && input.Length % _typesize != 0))
            return Task.FromResult(WriteRawFrame(input, blockSize));

        if (_shuffle != BloscShuffle.None)
            blockSize = Math.Max(_typesize, blockSize - blockSize % _typesize);
        int blockCount = (input.Length - 1) / blockSize + 1;
        byte[] frame = CompressAndWriteFrame(input, blockSize, blockCount, ct);
        return Task.FromResult(frame.Length - 16 < input.Length ? frame : WriteRawFrame(input, blockSize));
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
        public bool               IsMemcpy          { get; init; }  // flags bit 1 (0x02): raw copy, no bstarts
        public int                TypeSize          { get; init; }  // byte 3
        public int                UncompressedBytes { get; init; }  // bytes 4-7
        public int                BlockSize         { get; init; }  // bytes 8-11
        public int                CompressedBytes   { get; init; }  // bytes 12-15 (cbytes)
        public int                BlockCount        { get; init; }
    }

    private static BloscFrameHeader ParseFrameHeader(byte[] frame)
    {
        if (frame.Length < 16)
            throw new InvalidDataException(
                $"Blosc frame too short: {frame.Length} bytes (minimum 16 for header).");

        var flags    = frame[2];
        var typeSize = Math.Max(1, (int)frame[3]);

        var uncompressedBytes = BinaryPrimitives.ReadInt32LittleEndian(frame.AsSpan(4,  4));
        var blockSize         = BinaryPrimitives.ReadInt32LittleEndian(frame.AsSpan(8,  4));
        var compressedBytes   = BinaryPrimitives.ReadInt32LittleEndian(frame.AsSpan(12, 4));

        var byteShuffle = (flags & 0x01) != 0;
        var isMemcpy    = (flags & 0x02) != 0;
        var bitShuffle  = (flags & 0x04) != 0;
        var internalId  = (BloscInternalCodec)((flags >> 5) & 0x07);

        var shuffle = bitShuffle  ? BloscShuffle.BitShuffle
                    : byteShuffle ? BloscShuffle.ByteShuffle
                                  : BloscShuffle.None;

        if (compressedBytes < 16)
            throw new InvalidDataException($"Invalid Blosc frame length {compressedBytes}.");
        if (compressedBytes > frame.Length)
            throw new InvalidDataException(
                $"Truncated Blosc frame. The header declares {compressedBytes} bytes, but only {frame.Length} are available.");
        if (uncompressedBytes < 0 || uncompressedBytes > Array.MaxLength ||
            (uncompressedBytes > 0 && blockSize <= 0))
            throw new InvalidDataException("Invalid Blosc uncompressed size or block size.");

        int blockCount = uncompressedBytes == 0 ? 0 : (uncompressedBytes - 1) / blockSize + 1;
        if (isMemcpy)
        {
            if (compressedBytes - 16 != uncompressedBytes)
                throw new InvalidDataException("The Blosc raw frame length does not match its uncompressed size.");
        }
        else
        {
            if (blockCount > (compressedBytes - 16) / 4)
                throw new InvalidDataException("The Blosc block offset table is truncated.");

            int blockDataStart = 16 + blockCount * 4;
            for (int i = 0; i < blockCount; i++)
            {
                int offset = BinaryPrimitives.ReadInt32LittleEndian(frame.AsSpan(16 + i * 4, 4));
                if (offset < blockDataStart || offset > compressedBytes - 4)
                    throw new InvalidDataException($"Invalid Blosc offset for block {i}.");
            }
        }

        if (internalId == BloscInternalCodec.BloscLZ)
            throw new NotSupportedException(
                "BloscLZ inner codec is not yet supported. " +
                "Re-save with cname='lz4', 'zstd', or 'zlib'.");

        if (internalId == BloscInternalCodec.Snappy)
            throw new NotSupportedException(
                "Snappy inner codec is not yet supported. " +
                "Re-save with cname='lz4', 'zstd', or 'zlib'.");

        return new BloscFrameHeader
        {
            InternalCodec     = internalId,
            Shuffle           = shuffle,
            IsMemcpy          = isMemcpy,
            TypeSize          = typeSize,
            UncompressedBytes = uncompressedBytes,
            BlockSize         = blockSize,
            CompressedBytes   = compressedBytes,
            BlockCount        = blockCount,
        };
    }

    // -------------------------------------------------------------------------
    // Block decompression
    // -------------------------------------------------------------------------

    /// <summary>
    /// Decompresses all blocks in the frame into output.
    ///
    /// bstarts[j] is an absolute frame offset pointing to the first compressed stream of block j.
    ///
    /// Each block may contain one stream or up to typesize streams. The frame flag is
    /// advisory here because earlier ZarrNET releases wrote the opposite split bit.
    ///
    /// Stream layout at each bstart position:
    ///   [int32 csize][csize bytes of compressed data]
    ///   Special: csize == 0 → stream is all zeros, no data bytes follow.
    ///
    /// The MEMCPY flag means the entire chunk is a raw copy — no bstarts, no csize prefixes.
    /// </summary>
    private static void DecompressBlocks(ReadOnlySpan<byte> frame, BloscFrameHeader header, byte[] output)
    {
        if (header.IsMemcpy)
        {
            // Memcpy chunks have no bstarts table. Raw data starts after the header.
            frame.Slice(16, header.UncompressedBytes).CopyTo(output);
            return;
        }

        int nSplits = header.TypeSize;
        for (int blockIdx = 0; blockIdx < header.BlockCount; blockIdx++)
        {
            int bstart = BinaryPrimitives.ReadInt32LittleEndian(frame.Slice(16 + blockIdx * 4, 4));
            int outputOffset = blockIdx * header.BlockSize;
            int outputLength = Math.Min(header.BlockSize, header.UncompressedBytes - outputOffset);

            // Parallel encoders can store blocks in a different order from their table indices.
            int nextBstart = frame.Length;
            for (int i = 0; i < header.BlockCount; i++)
            {
                int candidate = BinaryPrimitives.ReadInt32LittleEndian(frame.Slice(16 + i * 4, 4));
                if (candidate > bstart && candidate < nextBstart)
                    nextBstart = candidate;
            }

            DecompressBlockSplits(frame.Slice(bstart, nextBstart - bstart),
                header, nSplits, output.AsSpan(outputOffset, outputLength));
        }
    }

    private static void DecompressBlockSplits(
        ReadOnlySpan<byte> block, BloscFrameHeader header, int nSplits, Span<byte> outputBlock)
    {
        if (block.Length < 4)
            throw new InvalidDataException("A Blosc block is missing its first stream length.");

        int firstCsize = BinaryPrimitives.ReadInt32LittleEndian(block);
        if (nSplits == 1 || firstCsize == block.Length - 4)
        {
            DecompressStream(header.InternalCodec, block, 0, outputBlock);
            ApplyUnshuffle(outputBlock, header.TypeSize, header.Shuffle);
            return;
        }

        // Extra bytes from an uneven split belong to the first streams.
        int baseSplitSize = outputBlock.Length / nSplits;
        int remainder = outputBlock.Length % nSplits;
        var shuffled = new byte[outputBlock.Length];
        int streamOffset = 0;
        int splitOffset = 0;
        for (int splitIdx = 0; splitIdx < nSplits; splitIdx++)
        {
            int splitSize = baseSplitSize + (splitIdx < remainder ? 1 : 0);
            streamOffset = DecompressStream(header.InternalCodec, block, streamOffset, shuffled.AsSpan(splitOffset, splitSize));
            splitOffset += splitSize;
        }

        ApplyUnshuffle(shuffled.AsSpan(), header.TypeSize, header.Shuffle);
        shuffled.AsSpan().CopyTo(outputBlock);
    }

    /// <summary>
    /// Decodes one length-prefixed stream and returns the offset immediately after it.
    /// A zero-length stream represents zero-filled pixels.
    /// </summary>
    private static int DecompressStream(
        BloscInternalCodec codec, ReadOnlySpan<byte> block, int streamOffset, Span<byte> dest)
    {
        if (streamOffset > block.Length - 4)
            throw new InvalidDataException("A Blosc stream is missing its length.");

        int csize = BinaryPrimitives.ReadInt32LittleEndian(block[streamOffset..]);
        streamOffset += 4;
        if (csize < 0 || csize > block.Length - streamOffset)
            throw new InvalidDataException($"Invalid Blosc stream length {csize} for the remaining block data.");

        if (csize == 0)
        {
            dest.Clear();
            return streamOffset;
        }

        // Raw streams can have padding after the uncompressed data.
        if (csize >= dest.Length)
            block.Slice(streamOffset, dest.Length).CopyTo(dest);
        else
            DecompressBlock(codec, block.Slice(streamOffset, csize), dest);

        return streamOffset + csize;
    }

    private static void DecompressBlock(
        BloscInternalCodec codec,
        ReadOnlySpan<byte> compressed,
        Span<byte>         output)
    {
        switch (codec)
        {
            case BloscInternalCodec.Lz4:    // covers LZ4 and LZ4HC (same decompressor, same ID)
                DecompressLz4Block(compressed, output);
                break;

            case BloscInternalCodec.Zstd:
                DecompressZstdBlock(compressed, output);
                break;

            case BloscInternalCodec.Zlib:
                DecompressZlibBlock(compressed, output);
                break;

            default:
                throw new NotSupportedException(
                    $"Blosc inner codec '{codec}' is not supported.");
        }
    }

    private static void DecompressLz4Block(ReadOnlySpan<byte> compressed, Span<byte> output)
    {
        // LZ4Codec.Decode returns the number of bytes written into output.
        // A result less than output.Length is legitimate when the compressed stream
        // represents fewer bytes than the span we allocated (e.g. the final split of a
        // block whose size doesn't divide evenly). The unwritten tail stays zero, which
        // is the correct fill value. A negative return signals actual decompression failure.
        var decoded = LZ4Codec.Decode(compressed, output);
        if (decoded < 0)
            throw new InvalidDataException($"LZ4 decompression failed (codec returned {decoded}). " +
                $"Compressed size: {compressed.Length}, expected output: {output.Length} bytes.");
    }

    private static void DecompressZstdBlock(ReadOnlySpan<byte> compressed, Span<byte> output)
    {
        // Same contract as DecompressLz4Block: partial fill is legitimate,
        // only a negative return indicates actual decompression failure.
        using var decompressor = new Decompressor();
        try
        {
            var decoded = decompressor.Unwrap(compressed, output);
            if (decoded < 0)
                throw new InvalidDataException($"Zstd decompression failed (codec returned {decoded}).");
        }
        catch (ZstdException ex)
        {
            throw new InvalidDataException("Zstd decompression failed in a Blosc stream.", ex);
        }
    }

    private static void DecompressZlibBlock(ReadOnlySpan<byte> compressed, Span<byte> output)
    {
        // Blosc stores zlib blocks as raw deflate (no zlib wrapper).
        using var inputStream  = new MemoryStream(compressed.ToArray());
        using var deflate      = new DeflateStream(inputStream, CompressionMode.Decompress);
        using var outputStream = new MemoryStream(output.Length);

        deflate.CopyTo(outputStream);

        var decompressed = outputStream.GetBuffer().AsSpan(0, (int)outputStream.Length);

        if (decompressed.Length != output.Length)
            throw new InvalidDataException(
                $"Zlib decompressed {decompressed.Length} bytes but expected {output.Length}.");

        decompressed.CopyTo(output);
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
        if (typesize <= 1 || input.Length % typesize != 0)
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

        return output;
    }

    /// <summary>
    /// Byte unshuffle: reverses the shuffle transform. Operates in-place via a temp buffer.
    /// Applied per-block after decompression.
    /// </summary>
    private static void ApplyUnshuffle(Span<byte> data, int typesize, BloscShuffle shuffle)
    {
        if (shuffle == BloscShuffle.None || data.Length % typesize != 0)
            return;

        if (shuffle == BloscShuffle.BitShuffle)
        {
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

        temp.AsSpan().CopyTo(data);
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

    private byte[] CompressAndWriteFrame(byte[] input, int blockSize, int blockCount, CancellationToken ct)
    {
        var compressedBlocks = new byte[blockCount][];

        for (int blockIdx = 0; blockIdx < blockCount; blockIdx++)
        {
            ct.ThrowIfCancellationRequested();
            int blockStart = blockIdx * blockSize;
            int blockLength = Math.Min(blockSize, input.Length - blockStart);
            var block = input.AsSpan(blockStart, blockLength);
            var shuffled = _shuffle == BloscShuffle.None ? block.ToArray() : ApplyShuffle(block, _typesize);
            byte[] compressed = CompressBlock(shuffled, shuffled.Length);
            var stream = new byte[4 + compressed.Length];
            BinaryPrimitives.WriteInt32LittleEndian(stream, compressed.Length);
            compressed.CopyTo(stream, 4);
            compressedBlocks[blockIdx] = stream;
        }

        return WriteFrame(compressedBlocks, input.Length, blockSize);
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
        using (var deflate = new DeflateStream(outputStream, CompressionLevel.Optimal))
        {
            deflate.Write(input);
        }
        return outputStream.ToArray();
    }

    // -------------------------------------------------------------------------
    // Frame writing
    // -------------------------------------------------------------------------

    /// <summary>
    /// Writes the Blosc1 frame. compressedBlocks[j] contains the length-prefixed stream
    /// for block j.
    /// bstarts[j] is the absolute frame offset to the start of block j's stream data.
    /// </summary>
    private byte[] WriteFrame(byte[][] compressedBlocks, int uncompressedBytes, int blockSize)
    {
        var nblocks        = compressedBlocks.Length;
        var blockDataSize  = compressedBlocks.Sum(b => b.Length);
        var totalFrameSize = 16 + nblocks * 4 + blockDataSize;

        var frame = new byte[totalFrameSize];

        WriteHeader(frame, uncompressedBytes, blockSize, memcpy: false);

        var bstartsBase = 16;
        var writePos    = bstartsBase + nblocks * 4;  // ntbytes starts here, matching c-blosc

        for (int blockIdx = 0; blockIdx < nblocks; blockIdx++)
        {
            BinaryPrimitives.WriteInt32LittleEndian(
                frame.AsSpan(bstartsBase + blockIdx * 4, 4),
                writePos);  // absolute frame offset

            compressedBlocks[blockIdx].CopyTo(frame, writePos);
            writePos += compressedBlocks[blockIdx].Length;
        }

        return frame;
    }

    private byte[] WriteRawFrame(byte[] input, int blockSize)
    {
        var frame = new byte[16 + input.Length];
        WriteHeader(frame, input.Length, Math.Max(1, blockSize), memcpy: true);
        input.CopyTo(frame, 16);
        return frame;
    }

    private void WriteHeader(byte[] frame, int uncompressedBytes, int blockSize, bool memcpy)
    {
        const byte noSplit = 0x10; // We write one stream per block.
        byte filterBits = memcpy ? (byte)0x02 : _shuffle == BloscShuffle.ByteShuffle ? (byte)0x01 : (byte)0x00;
        var codecBits = (byte)(((int)_cname & 0x07) << 5);
        frame[0] = 2; // c-blosc format version.
        frame[1] = 1; // Inner compressor format version.
        frame[2] = (byte)(noSplit | filterBits | codecBits);
        frame[3] = (byte)Math.Min(byte.MaxValue, _typesize);

        BinaryPrimitives.WriteInt32LittleEndian(frame.AsSpan(4), uncompressedBytes);
        BinaryPrimitives.WriteInt32LittleEndian(frame.AsSpan(8), blockSize);
        BinaryPrimitives.WriteInt32LittleEndian(frame.AsSpan(12), frame.Length);
    }

    // -------------------------------------------------------------------------
    // Helpers
    // -------------------------------------------------------------------------

    private static int ResolveBlockSize(int configuredBlockSize, int totalSize)
    {
        if (configuredBlockSize > 0)
            return configuredBlockSize;

        const int DefaultBlockSize = 256 * 1024;
        return Math.Min(DefaultBlockSize, totalSize);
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
