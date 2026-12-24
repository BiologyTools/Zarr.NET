
using System.Text.Json;

namespace ZarrNET;

/// <summary>
/// Builds a CodecPipeline from the CodecInfo descriptors stored in ZarrArrayMetadata.
/// This is the only place that knows which codec name maps to which implementation.
/// Handles both Zarr v3 (named pipeline) and Zarr v2 (single compressor, synthesised pipeline).
///
/// Sharding is handled specially: when the codec list contains "sharding_indexed",
/// the factory extracts the sharding configuration (inner chunk shape, inner codecs,
/// index codecs) and attaches it to the metadata. The returned pipeline is empty
/// because sharding replaces the normal codec flow — ZarrArray uses ShardReader
/// directly instead of piping shard bytes through a codec.
/// </summary>
public static class CodecFactory
{
    public static CodecPipeline BuildPipeline(ZarrArrayMetadata metadata)
    {
        // Check for sharding first — it replaces the entire pipeline
        var shardingCodecInfo = metadata.Codecs
            .FirstOrDefault(c => c.Name == "sharding_indexed");

        if (shardingCodecInfo is not null)
        {
            var shardingConfig = BuildShardingConfig(shardingCodecInfo, metadata);
            metadata.Sharding = shardingConfig;

            // Return an empty pipeline — ZarrArray will use ShardReader directly
            return new CodecPipeline(Array.Empty<IZarrCodec>(), metadata.DataType.ByteOrderElementSize);
        }

        var codecs = metadata.Codecs
            .Select(info => BuildCodec(info, metadata, metadata.ChunkShape))
            .ToList();

        return new CodecPipeline(codecs, metadata.DataType.ByteOrderElementSize);
    }

    // -------------------------------------------------------------------------
    // v3 codec building — from CodecInfo descriptors in zarr.json
    // -------------------------------------------------------------------------

    private static IZarrCodec BuildCodec(CodecInfo info, ZarrArrayMetadata metadata, int[] chunkShape)
    {
        return info.Name switch
        {
            "bytes"  => BuildBytesCodec(info),
            "gzip"   => BuildGzipCodec(info),
            "zstd"   => BuildZstdCodec(info),
            "blosc"  => BuildBloscCodecFromV3(info),
            "crc32c" => new Crc32cCodec(),
            "transpose" => BuildTransposeCodec(info, chunkShape, metadata.DataType.ElementSize),
            _        => throw new NotSupportedException(
                           $"Unknown or unsupported codec: '{info.Name}'")
        };
    }

    private static TransposeCodec BuildTransposeCodec(CodecInfo info, int[] chunkShape, int elementSize)
    {
        var order = info.Configuration?.TryGetProperty("order", out var orderProp) == true
            ? System.Text.Json.JsonSerializer.Deserialize<int[]>(orderProp.GetRawText())
            : null;
        return new TransposeCodec(order ?? throw new InvalidOperationException("transpose codec is missing 'order'."),
            chunkShape, elementSize);
    }

    private static BytesCodec BuildBytesCodec(CodecInfo info)
    {
        var endian = info.Configuration?.TryGetProperty("endian", out var endianProp) == true
            ? endianProp.GetString()
            : "little";

        var byteOrder = endian == "big"
            ? ByteOrder.BigEndian
            : ByteOrder.LittleEndian;

        return new BytesCodec(byteOrder);
    }

    private static GzipCodec BuildGzipCodec(CodecInfo info)
    {
        var level = info.Configuration?.TryGetProperty("level", out var levelProp) == true
            ? levelProp.GetInt32()
            : 6;

        return new GzipCodec(level);
    }

    private static ZstdCodec BuildZstdCodec(CodecInfo info)
    {
        var level = info.Configuration?.TryGetProperty("level", out var levelProp) == true
            ? levelProp.GetInt32()
            : 3;

        return new ZstdCodec(level);
    }

    private static BloscCodec BuildBloscCodecFromV3(CodecInfo info)
    {
        if (info.Configuration is not { ValueKind: JsonValueKind.Object } cfg ||
            !cfg.TryGetProperty("shuffle", out var shuffleProp))
            throw new InvalidDataException("Blosc configuration requires a shuffle mode.");

        // cname — inner compressor name
        var cname = cfg.TryGetProperty("cname", out var cnameProp)
            ? cnameProp.GetString() ?? "lz4"
            : "lz4";

        // clevel — compression level
        var clevel = cfg.TryGetProperty("clevel", out var clevelProp)
            ? clevelProp.GetInt32()
            : 5;

        // v3 uses names. The v2 adapter and some older datasets use numeric modes.
        var shuffle = shuffleProp.ValueKind switch
        {
            JsonValueKind.String => ParseShuffleString(shuffleProp.GetString()),
            JsonValueKind.Number when shuffleProp.TryGetInt32(out int mode) && mode is >= 0 and <= 2
                => (BloscShuffle)mode,
            _ => throw new InvalidDataException("Invalid Blosc shuffle mode.")
        };

        if (!cfg.TryGetProperty("typesize", out var typesizeProp) ||
            typesizeProp.ValueKind != JsonValueKind.Number ||
            !typesizeProp.TryGetInt32(out int typesize) || typesize is < 1 or > 255)
        {
            if (shuffle != BloscShuffle.None)
                throw new InvalidDataException("Blosc shuffling requires a typesize from 1 to 255.");
            typesize = 1;
        }

        // blocksize — 0 means auto
        var blocksize = cfg.TryGetProperty("blocksize", out var blocksizeProp)
            ? blocksizeProp.GetInt32()
            : 0;

        return new BloscCodec(cname, clevel, shuffle, typesize, blocksize);
    }

    // -------------------------------------------------------------------------
    // Sharding config building
    // -------------------------------------------------------------------------

    private static ShardingConfig BuildShardingConfig(
        CodecInfo          shardingCodecInfo,
        ZarrArrayMetadata  metadata)
    {
        var cfg = shardingCodecInfo.Configuration
            ?? throw new InvalidOperationException(
                "sharding_indexed codec has no configuration.");

        // Inner chunk shape
        var innerChunkShape = cfg.TryGetProperty("chunk_shape", out var chunkShapeProp)
            ? System.Text.Json.JsonSerializer.Deserialize<int[]>(chunkShapeProp.GetRawText())
              ?? throw new InvalidOperationException("sharding_indexed: chunk_shape is null.")
            : throw new InvalidOperationException("sharding_indexed: missing chunk_shape.");

        // Inner codecs — the pipeline applied to each sub-chunk
        var innerCodecInfos = cfg.TryGetProperty("codecs", out var codecsProp)
            ? ParseCodecInfoArray(codecsProp)
            : Array.Empty<CodecInfo>();

        var innerCodecs = innerCodecInfos.Select(info => BuildCodec(info, metadata, innerChunkShape)).ToList();
        var innerPipeline = new CodecPipeline(innerCodecs, metadata.DataType.ByteOrderElementSize);

        // Index codecs — the pipeline applied to the binary shard index
        var indexCodecInfos = cfg.TryGetProperty("index_codecs", out var indexCodecsProp)
            ? ParseCodecInfoArray(indexCodecsProp)
            : Array.Empty<CodecInfo>();

        var indexCodecs = indexCodecInfos.Select(info => BuildCodec(info, metadata, innerChunkShape)).ToList();
        // Index entries are uint64 pairs — element size is 8 bytes
        var indexPipeline = new CodecPipeline(indexCodecs, byteOrderElementSize: 8);

        // Index location
        var indexLocationStr = cfg.TryGetProperty("index_location", out var locProp)
            ? locProp.GetString() ?? "end"
            : "end";
        var indexLocation = indexLocationStr.Equals("start", StringComparison.OrdinalIgnoreCase)
            ? ShardIndexLocation.Start
            : ShardIndexLocation.End;

        // Compute inner chunks per shard
        var shardShape = metadata.ChunkShape;
        var innerChunksPerShard = new int[shardShape.Length];
        var totalInnerChunks = 1;

        for (int d = 0; d < shardShape.Length; d++)
        {
            innerChunksPerShard[d] = (shardShape[d] + innerChunkShape[d] - 1) / innerChunkShape[d];
            totalInnerChunks *= innerChunksPerShard[d];
        }

        // Compute the encoded index size: raw data + overhead from index codecs.
        // Each entry is 2 × uint64 = 16 bytes. Codecs like crc32c add 4 bytes.
        var rawIndexSize = totalInnerChunks * 16;
        var indexCodecOverhead = indexCodecInfos
            .Where(c => c.Name == "crc32c")
            .Sum(_ => 4);
        var indexEncodedSize = rawIndexSize + indexCodecOverhead;

        return new ShardingConfig
        {
            InnerChunkShape     = innerChunkShape,
            InnerPipeline       = innerPipeline,
            IndexPipeline       = indexPipeline,
            IndexLocation       = indexLocation,
            InnerChunksPerShard = innerChunksPerShard,
            TotalInnerChunks    = totalInnerChunks,
            IndexEncodedSize    = indexEncodedSize
        };
    }

    private static CodecInfo[] ParseCodecInfoArray(System.Text.Json.JsonElement codecsElement)
    {
        if (codecsElement.ValueKind != System.Text.Json.JsonValueKind.Array)
            return Array.Empty<CodecInfo>();

        return codecsElement.EnumerateArray()
            .Select(el =>
            {
                var name = el.TryGetProperty("name", out var nameProp)
                    ? nameProp.GetString() ?? ""
                    : "";
                var config = el.TryGetProperty("configuration", out var cfgProp)
                    ? (System.Text.Json.JsonElement?)cfgProp
                    : null;
                return new CodecInfo(name, config);
            })
            .ToArray();
    }

    // -------------------------------------------------------------------------
    // v2 codec building — from ZarrV2CompressorDocument in .zarray
    // -------------------------------------------------------------------------

    /// <summary>
    /// Builds a v3-style CodecInfo array from a v2 compressor descriptor.
    /// v2 always has an implicit bytes codec first, then an optional compression codec.
    /// </summary>
    internal static CodecInfo[] BuildV2CodecPipeline(
        ZarrV2CompressorDocument?           compressor,
        ByteOrder  byteOrder,
        int        elementSize)
    {
        var bytesCodec = new CodecInfo(
            "bytes",
            System.Text.Json.JsonSerializer.SerializeToElement(
                new { endian = byteOrder == ByteOrder.BigEndian
                    ? "big"
                    : "little" }));

        if (compressor is null)
            return new[] { bytesCodec };

        var compressionCodec = compressor.Id switch
        {
            "gzip"  => new CodecInfo(
                           "gzip",
                           System.Text.Json.JsonSerializer.SerializeToElement(
                               new { level = compressor.Level ?? 6 })),

            "zstd"  => new CodecInfo(
                           "zstd",
                           System.Text.Json.JsonSerializer.SerializeToElement(
                               new { level = compressor.Level ?? 3 })),

            "blosc" => BuildBloscCodecInfoFromV2(compressor, elementSize),

            _       => throw new NotSupportedException(
                           $"Unknown or unsupported v2 compressor: '{compressor.Id}'")
        };

        return new[] { bytesCodec, compressionCodec };
    }

    private static CodecInfo BuildBloscCodecInfoFromV2(ZarrV2CompressorDocument compressor, int elementSize)
    {
        // numcodecs AUTOSHUFFLE (-1) is specific to v2 and depends on the dtype.
        var shuffle = compressor.Shuffle ?? 1;
        if (shuffle == -1)
            shuffle = elementSize == 1 ? (int)BloscShuffle.BitShuffle : (int)BloscShuffle.ByteShuffle;

        var config = new
        {
            cname     = compressor.Cname     ?? "lz4",
            clevel    = compressor.Clevel    ?? 5,
            shuffle,
            typesize  = elementSize,
            blocksize = compressor.Blocksize ?? 0
        };

        return new CodecInfo(
            "blosc",
            System.Text.Json.JsonSerializer.SerializeToElement(config));
    }

    // -------------------------------------------------------------------------
    // Helpers
    // -------------------------------------------------------------------------

    private static BloscShuffle ParseShuffleString(string? value)
    {
        return value?.ToLowerInvariant() switch
        {
            "noshuffle"    => BloscShuffle.None,
            "shuffle" or "byteshuffle" => BloscShuffle.ByteShuffle,
            "bitshuffle"   => BloscShuffle.BitShuffle,
            _ => throw new InvalidDataException($"Unknown Blosc shuffle mode '{value}'.")
        };
    }
}
