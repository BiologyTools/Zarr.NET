using System.Text;
using ZarrNET;
using ZarrNET.Core;
using ZarrNET.Core.Zarr.Store;
using Xunit;

namespace ZarrNET.Tests;

public sealed class ZarrJsonDocumentTests
{
    [Fact]
    public async Task OpenRootAsync_ParsesV3Group()
    {
        using var workspace = new TestWorkspace();
        await using var store = new LocalFileSystemStore(workspace.Path);
        await store.WriteAsync("zarr.json", Encoding.UTF8.GetBytes("""
            {"zarr_format":3,"node_type":"group","attributes":{"ome":{"version":"0.6"}}}
            """));

        await using var reader = await OmeZarrReader.OpenAsync(store);

        Assert.Equal("0.6", reader.NgffVersion);
        Assert.NotNull(reader.RootGroup.Metadata.RawAttributes);
    }

    [Fact]
    public void Parse_BothOverloads_PreserveOptionsAndNestedMetadata()
    {
        const string json = """
            {
              // Preserve comment and case-insensitive parsing.
              "ZARR_FORMAT": 3,
              "NODE_TYPE": "array",
              "shape": [2, 3],
              "chunk_grid": {"name": "regular", "configuration": {"chunk_shape": [1, 3]}},
              "chunk_key_encoding": {"name": "default", "configuration": {"separator": "/"}},
              "codecs": [{"name": "bytes", "configuration": {"endian": "little"}}],
              "attributes": {"ome": {"version": "0.6"}},
              "fill_value": 7,
            }
            """;

        foreach (var document in new[]
        {
            ZarrJsonDocument.Parse(json),
            ZarrJsonDocument.Parse(Encoding.UTF8.GetBytes(json))
        })
        {
            Assert.Equal(3, document.ZarrFormat);
            Assert.Equal("array", document.NodeType);
            Assert.Equal([2L, 3L], Assert.IsType<long[]>(document.Shape));
            Assert.Equal([1, 3], Assert.IsType<int[]>(document.ChunkGrid?.Configuration?.ChunkShape));
            Assert.Equal("/", document.ChunkKeyEncoding?.Configuration?.Separator);
            Assert.Equal("little", document.Codecs?[0].Configuration?.GetProperty("endian").GetString());
            Assert.Equal("0.6", document.Attributes?.GetProperty("ome").GetProperty("version").GetString());
            Assert.Equal(7, document.FillValue?.GetInt32());
        }
    }
}
