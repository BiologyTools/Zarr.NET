using System.Buffers.Binary;
using System.Text;
using ZarrNET.Core.Zarr;
using ZarrNET.Core.Zarr.Store;
using Xunit;

namespace ZarrNET.Tests;

public sealed class ChunkReadErrorTests
{
    [Theory]
    [InlineData(2, ".", "volume/0.0", "volume/0.1")]
    [InlineData(2, "/", "volume/0/0", "volume/0/1")]
    [InlineData(3, "/", "volume/c/0/0", "volume/c/0/1")]
    public async Task ReadRegionAsync_IdentifiesTruncatedCompressedChunk(int version, string separator, string damagedKey, string intactKey)
    {
        using var workspace = new TestWorkspace();
        await using var store = new LocalFileSystemStore(workspace.Path);
        if (version == 2)
        {
            await WriteJsonAsync(store, ".zgroup", """{"zarr_format":2}""");
            await WriteJsonAsync(store, "volume/.zarray", $$$"""
                {"zarr_format":2,"shape":[2,4],"chunks":[2,2],"dtype":"|u1","order":"C","fill_value":0,
                 "dimension_separator":"{{{separator}}}","filters":null,
                 "compressor":{"id":"blosc","cname":"lz4","clevel":5,"shuffle":0}}
                """);
        }
        else
        {
            await WriteJsonAsync(store, "zarr.json", """{"zarr_format":3,"node_type":"group"}""");
            await WriteJsonAsync(store, "volume/zarr.json", """
                {"zarr_format":3,"node_type":"array","shape":[2,4],"data_type":"uint8","fill_value":0,
                 "chunk_grid":{"name":"regular","configuration":{"chunk_shape":[2,2]}},
                 "chunk_key_encoding":{"name":"default","configuration":{"separator":"/"}},
                 "codecs":[{"name":"bytes","configuration":{"endian":"little"}},
                           {"name":"blosc","configuration":{"cname":"lz4","shuffle":"noshuffle","typesize":1}}]}
                """);
        }
        var codec = new BloscCodec(shuffle: BloscShuffle.None);
        byte[] intact = [1, 2, 3, 4];
        byte[] encoded = await codec.EncodeAsync(intact);
        await store.WriteAsync(damagedKey, encoded[..^1]);
        await store.WriteAsync(intactKey, encoded);

        var root = await ZarrGroup.OpenRootAsync(store);
        var array = await root.OpenArrayAsync("volume");
        var error = await Assert.ThrowsAsync<InvalidDataException>(() => array.ReadRegionAsync([0, 0], [2, 2]));
        Assert.Contains(damagedKey, error.Message);
        Assert.Contains("Truncated Blosc frame", Assert.IsType<InvalidDataException>(error.InnerException).Message);
        Assert.Equal(intact, await array.ReadRegionAsync([0, 2], [2, 4]));
    }

    [Fact]
    public async Task ReadRegionAsync_AcceptsCompactBoundaryAndIdentifiesShortRawChunk()
    {
        using var workspace = new TestWorkspace();
        await using var store = new LocalFileSystemStore(workspace.Path);
        await WriteJsonAsync(store, ".zgroup", """{"zarr_format":2}""");
        await WriteJsonAsync(store, "volume/.zarray", """
            {"zarr_format":2,"shape":[3,3],"chunks":[2,2],"dtype":"|u1","order":"C","fill_value":42,
             "dimension_separator":".","filters":null,"compressor":null}
            """);
        await store.WriteAsync("volume/0.0", new byte[] { 1 });
        await store.WriteAsync("volume/0.1", new byte[] { 7, 8 });

        var root = await ZarrGroup.OpenRootAsync(store);
        var array = await root.OpenArrayAsync("volume");
        var edge = new byte[4];
        await array.ReadChunkDecodedAsync([0, 1], edge, allowBorrowedBuffer: true);
        Assert.Equal(new byte[] { 7, 42, 8, 42 }, edge);
        Assert.Equal(new byte[] { 42, 42 }, await array.ReadRegionAsync([2, 0], [3, 2]));
        await array.ReadChunkDecodedAsync([1, 0], edge, allowBorrowedBuffer: true);
        Assert.Equal(new byte[] { 42, 42, 42, 42 }, edge);
        var error = await Assert.ThrowsAsync<InvalidDataException>(() => array.ReadRegionAsync([0, 0], [2, 2]));
        Assert.Contains("volume/0.0", error.Message);
        var borrowed = await Assert.ThrowsAsync<InvalidDataException>(
            () => array.ReadChunkDecodedAsync([0, 0], new byte[4], allowBorrowedBuffer: true));
        Assert.Contains("volume/0.0", borrowed.Message);
    }

    [Theory]
    [InlineData("inner", false)]
    [InlineData("inner", true)]
    [InlineData("crc32c", false)]
    [InlineData("index", false)]
    [InlineData("bounds", false)]
    [InlineData("bounds", true)]
    public async Task ReadRegionAsync_IdentifiesShardAndInnerChunk(string damage, bool indexAtStart)
    {
        using var workspace = new TestWorkspace();
        await using var store = new LocalFileSystemStore(workspace.Path);
        await WriteJsonAsync(store, "zarr.json", """{"zarr_format":3,"node_type":"group"}""");
        string location = indexAtStart ? "start" : "end";
        await WriteJsonAsync(store, "volume/zarr.json", $$$"""
            {"zarr_format":3,"node_type":"array","shape":[4,8],"data_type":"uint8","fill_value":42,
             "chunk_grid":{"name":"regular","configuration":{"chunk_shape":[4,4]}},
             "chunk_key_encoding":{"name":"default","configuration":{"separator":"/"}},
             "codecs":[{"name":"sharding_indexed","configuration":{
                 "chunk_shape":[2,2],
                 "codecs":[{"name":"bytes","configuration":{"endian":"little"}},
                           {"name":"blosc","configuration":{"cname":"lz4","shuffle":"noshuffle","typesize":1}}],
                 "index_codecs":[{"name":"bytes","configuration":{"endian":"little"}},{"name":"crc32c"}],
                 "index_location":"{{{location}}}"
             }}]}
            """);
        var codec = new BloscCodec(shuffle: BloscShuffle.None);
        byte[] intact = [8, 7, 6, 5];
        byte[] encoded = await codec.EncodeAsync(intact);
        byte[] lastChunk = damage == "inner" ? encoded[..^1] : encoded;
        var index = new byte[4 * 16];
        Array.Fill(index, byte.MaxValue);
        // Keep a healthy first inner chunk in the same shard as the damaged fourth chunk.
        int payloadStart = indexAtStart ? index.Length + 4 : 0;
        int lastOffset = damage == "bounds" && indexAtStart ? 0 : payloadStart + encoded.Length;
        int lastLength = lastChunk.Length + (damage == "bounds" && !indexAtStart ? 1 : 0);
        BinaryPrimitives.WriteUInt64LittleEndian(index, (ulong)payloadStart);
        BinaryPrimitives.WriteUInt64LittleEndian(index.AsSpan(8), (ulong)encoded.Length);
        BinaryPrimitives.WriteUInt64LittleEndian(index.AsSpan(48), (ulong)lastOffset);
        BinaryPrimitives.WriteUInt64LittleEndian(index.AsSpan(56), (ulong)lastLength);
        byte[] encodedIndex = await new Crc32cCodec().EncodeAsync(index);
        if (damage == "crc32c")
            encodedIndex[^1] ^= 1;
        const string shardKey = "volume/c/0/1";
        byte[] shard = damage == "index" ? encodedIndex[..^1]
            : indexAtStart ? [.. encodedIndex, .. encoded, .. lastChunk]
            : [.. encoded, .. lastChunk, .. encodedIndex];
        await store.WriteAsync(shardKey, shard);

        var root = await ZarrGroup.OpenRootAsync(store);
        var array = await root.OpenArrayAsync("volume");
        var error = await Assert.ThrowsAsync<InvalidDataException>(() => array.ReadRegionAsync([2, 6], [4, 8]));
        Assert.Contains(shardKey, error.Message);
        Assert.Contains("[1, 3]", error.Message);
        Assert.Contains(damage switch
        {
            "inner" => "Truncated Blosc frame",
            "crc32c" => "crc32c checksum mismatch",
            "index" => "shard index is truncated",
            _ => "outside the shard payload"
        }, error.Message);
        if (damage is "inner" or "bounds")
        {
            Assert.Equal(intact, await array.ReadRegionAsync([0, 4], [2, 6]));
            Assert.Equal(new byte[] { 42, 42, 42, 42 }, await array.ReadRegionAsync([0, 6], [2, 8]));
            Assert.Equal(new byte[] { 42, 42, 42, 42 }, await array.ReadRegionAsync([0, 0], [2, 2]));
        }
    }

    private static Task WriteJsonAsync(IZarrStore store, string key, string json) =>
        store.WriteAsync(key, Encoding.UTF8.GetBytes(json));
}
