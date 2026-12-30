using System.Buffers.Binary;
using ZarrNET;
using ZarrNET.Core.Zarr.Store;

namespace ZarrNET;

/// <summary>
/// Configuration for a sharding_indexed codec parsed from zarr.json.
///
/// Sharding packs multiple "inner chunks" (sub-chunks) into a single shard
/// file. The shard file contains the compressed inner chunks plus a binary
/// index that maps each inner chunk's grid position to its (offset, length)
/// within the shard.
///
/// zarr.json example:
/// <code>
///   "codecs": [{
///     "name": "sharding_indexed",
///     "configuration": {
///       "chunk_shape": [64, 64],
///       "codecs": [{"name": "bytes"}, {"name": "blosc", ...}],
///       "index_codecs": [{"name": "bytes", "configuration": {"endian": "little"}}],
///       "index_location": "end"
///     }
///   }]
/// </code>
///
/// The outer chunk_grid.chunk_shape in zarr.json defines the shard shape.
/// The inner chunk_shape here defines the sub-chunk shape within each shard.
/// </summary>
public sealed class ShardingConfig
{
    /// <summary>Inner chunk (sub-chunk) shape within each shard.</summary>
    public int[]         InnerChunkShape  { get; init; } = Array.Empty<int>();

    /// <summary>Codec pipeline applied to each inner chunk.</summary>
    public CodecPipeline InnerPipeline    { get; init; } = null!;

    /// <summary>Codec pipeline applied to the binary shard index.</summary>
    public CodecPipeline IndexPipeline    { get; init; } = null!;

    /// <summary>Where the index sits within the shard file: "end" or "start".</summary>
    public ShardIndexLocation IndexLocation { get; init; } = ShardIndexLocation.End;

    /// <summary>
    /// Number of inner chunks per shard along each axis.
    /// Computed from shard shape / inner chunk shape.
    /// </summary>
    public int[]         InnerChunksPerShard { get; init; } = Array.Empty<int>();

    /// <summary>Total number of inner chunks per shard (product of InnerChunksPerShard).</summary>
    public int           TotalInnerChunks { get; init; }

    /// <summary>
    /// Total byte size of the encoded shard index as stored on disk.
    /// This is the raw index data (TotalInnerChunks × 16 bytes) plus any
    /// overhead added by the index codecs (e.g. crc32c adds 4 bytes).
    ///
    /// Used by ShardReader to know how many bytes to slice from the shard
    /// file before feeding them into the index codec pipeline for decoding.
    /// </summary>
    public int           IndexEncodedSize { get; init; }
}

public enum ShardIndexLocation
{
    End,
    Start
}

/// <summary>
/// Reads individual inner chunks from a shard file.
///
/// Shard binary layout (index_location = "end"):
///   [inner chunk 0 bytes] [inner chunk 1 bytes] ... [index]
///
/// Index layout:
///   For each inner chunk in C-order grid position:
///     uint64 offset   (byte offset from start of shard, or 2^64-1 if empty)
///     uint64 nbytes   (byte count of the compressed inner chunk)
///
/// The index is decoded by the index_codecs pipeline (typically just "bytes"
/// with little-endian). Empty chunks are indicated by offset = 0xFFFFFFFFFFFFFFFF
/// and nbytes = 0xFFFFFFFFFFFFFFFF.
/// </summary>
public static class ShardReader
{
    private const ulong EmptyMarker = 0xFFFF_FFFF_FFFF_FFFF;

    // -------------------------------------------------------------------------
    // Public API
    // -------------------------------------------------------------------------

    /// <summary>
    /// Reads a single inner chunk from a shard file.
    ///
    /// <paramref name="shardBytes"/> is the raw shard file content.
    /// <paramref name="innerChunkCoord"/> is the inner chunk's grid position
    /// within the shard (not the global chunk coordinate).
    /// </summary>
    public static async Task<byte[]?> ReadInnerChunkAsync(
        byte[]          shardBytes,
        long[]          innerChunkCoord,
        ShardingConfig  config,
        CancellationToken ct = default)
    {
        // Parse the shard index
        var index = await ParseShardIndexAsync(shardBytes, config, ct).ConfigureAwait(false);

        // Find this inner chunk in the index
        var flatIndex    = ComputeFlatInnerIndex(innerChunkCoord, config.InnerChunksPerShard);
        var indexEntry   = index[flatIndex];

        // Empty chunk — caller should use fill value
        if (indexEntry.Offset == EmptyMarker && indexEntry.NBytes == EmptyMarker)
            return null;

        // Index offsets are relative to the whole shard, but payloads cannot overlap the index.
        bool indexAtStart = config.IndexLocation == ShardIndexLocation.Start;
        ulong dataStart = indexAtStart ? (ulong)config.IndexEncodedSize : 0;
        ulong dataEnd = (ulong)(indexAtStart ? shardBytes.Length : shardBytes.Length - config.IndexEncodedSize);
        if (indexEntry.Offset < dataStart || indexEntry.Offset > dataEnd ||
            indexEntry.NBytes > dataEnd - indexEntry.Offset)
            throw new InvalidDataException("A Zarr inner chunk points outside the shard payload.");

        byte[] compressed = shardBytes.AsSpan((int)indexEntry.Offset, (int)indexEntry.NBytes).ToArray();
        return await config.InnerPipeline.DecodeAsync(compressed, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Locates one inner chunk using only the encoded shard index. This allows
    /// HTTP readers to fetch an index suffix and then just the needed payload.
    /// </summary>
    public static async Task<(long Offset, int Length)?> LocateInnerChunkAsync(
        byte[] encodedIndex, long shardLength, long[] innerChunkCoord,
        ShardingConfig config, CancellationToken ct = default)
    {
        if (encodedIndex.Length != config.IndexEncodedSize || shardLength < config.IndexEncodedSize)
            throw new InvalidDataException("The Zarr shard index is truncated.");
        byte[] decoded = await config.IndexPipeline.DecodeAsync(encodedIndex, ct).ConfigureAwait(false);
        if (decoded.Length != (long)config.TotalInnerChunks * 16)
            throw new InvalidDataException("The decoded Zarr shard index has an unexpected length.");
        int position = checked(ComputeFlatInnerIndex(innerChunkCoord, config.InnerChunksPerShard) * 16);
        ulong offset = BinaryPrimitives.ReadUInt64LittleEndian(decoded.AsSpan(position, 8));
        ulong length = BinaryPrimitives.ReadUInt64LittleEndian(decoded.AsSpan(position + 8, 8));
        if (offset == EmptyMarker && length == EmptyMarker) return null;
        ulong dataStart = config.IndexLocation == ShardIndexLocation.Start ? (ulong)config.IndexEncodedSize : 0;
        ulong dataEnd = (ulong)(config.IndexLocation == ShardIndexLocation.Start
            ? shardLength : shardLength - config.IndexEncodedSize);
        if (length == 0 || offset < dataStart || offset > dataEnd || length > dataEnd - offset ||
            offset > long.MaxValue || length > int.MaxValue)
            throw new InvalidDataException("A Zarr inner chunk points outside the shard payload.");
        return ((long)offset, (int)length);
    }

    // -------------------------------------------------------------------------
    // Index parsing
    // -------------------------------------------------------------------------

    /// <summary>
    /// Extracts and decodes the shard index from the shard file bytes.
    /// The index is an array of (offset, nbytes) pairs, one per inner chunk.
    /// </summary>
    private static async Task<ShardIndexEntry[]> ParseShardIndexAsync(
        byte[]          shardBytes,
        ShardingConfig  config,
        CancellationToken ct)
    {
        var entryCount      = config.TotalInnerChunks;
        var encodedIndexSize = config.IndexEncodedSize;

        if ((uint)encodedIndexSize > (uint)shardBytes.Length)
            throw new InvalidDataException("The Zarr shard index is truncated.");

        int indexStart = config.IndexLocation == ShardIndexLocation.End ? shardBytes.Length - encodedIndexSize : 0;
        byte[] encodedIndexBytes = shardBytes.AsSpan(indexStart, encodedIndexSize).ToArray();
        var decodedIndex = await config.IndexPipeline.DecodeAsync(encodedIndexBytes, ct).ConfigureAwait(false);
        if (decodedIndex.Length != (long)entryCount * 16)
            throw new InvalidDataException("The decoded Zarr shard index has an unexpected length.");

        // Parse the (offset, nbytes) pairs
        var entries = new ShardIndexEntry[entryCount];
        for (int i = 0; i < entryCount; i++)
        {
            var byteOffset = i * 16;
            var offset     = BinaryPrimitives.ReadUInt64LittleEndian(
                                decodedIndex.AsSpan(byteOffset, 8));
            var nbytes     = BinaryPrimitives.ReadUInt64LittleEndian(
                                decodedIndex.AsSpan(byteOffset + 8, 8));

            entries[i] = new ShardIndexEntry(offset, nbytes);
        }

        return entries;
    }

    // -------------------------------------------------------------------------
    // Coordinate mapping
    // -------------------------------------------------------------------------

    /// <summary>
    /// Converts an N-dimensional inner chunk coordinate to a flat index
    /// in C-order (row-major) within the shard's inner chunk grid.
    /// </summary>
    private static int ComputeFlatInnerIndex(long[] innerCoord, int[] innerChunksPerShard)
    {
        int index  = 0;
        int stride = 1;

        for (int d = innerCoord.Length - 1; d >= 0; d--)
        {
            index  += (int)innerCoord[d] * stride;
            stride *= innerChunksPerShard[d];
        }

        return index;
    }

    // -------------------------------------------------------------------------
    // Types
    // -------------------------------------------------------------------------

    private readonly record struct ShardIndexEntry(ulong Offset, ulong NBytes);
}
