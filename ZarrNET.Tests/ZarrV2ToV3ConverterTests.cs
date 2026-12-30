using System.Runtime.InteropServices;
using System.Text;
using System.Text.Json;
using ZarrNET.Core.Zarr;
using ZarrNET.Core.Zarr.Store;
using Xunit;

namespace ZarrNET.Tests;

public sealed class ZarrV2ToV3ConverterTests
{
    [Fact]
    public async Task ConvertHierarchyAsync_PreservesNestedGroupsArraysAndAttributes()
    {
        using var sourceWorkspace = new TestWorkspace();
        using var destinationWorkspace = new TestWorkspace();
        await using var sourceStore = new LocalFileSystemStore(sourceWorkspace.Path);
        await using var destinationStore = new LocalFileSystemStore(destinationWorkspace.Path);
        await sourceStore.WriteAsync(".zgroup", Encoding.UTF8.GetBytes("""{"zarr_format":2}"""));
        await sourceStore.WriteAsync(".zattrs", Encoding.UTF8.GetBytes("""{"project":{"id":7}}"""));
        await sourceStore.WriteAsync("sample/.zgroup", Encoding.UTF8.GetBytes("""{"zarr_format":2}"""));
        await sourceStore.WriteAsync("sample/.zattrs", Encoding.UTF8.GetBytes("""{"labels":["nuclei"]}"""));
        await sourceStore.WriteAsync("sample/deep/.zgroup", Encoding.UTF8.GetBytes("""{"zarr_format":2}"""));
        await sourceStore.WriteAsync("sample/deep/.zattrs", Encoding.UTF8.GetBytes("""{"note":"kept"}"""));
        await sourceStore.WriteAsync("sample/deep/pixels/.zarray", Encoding.UTF8.GetBytes("""
            {"zarr_format":2,"shape":[4],"chunks":[2],"dtype":"|u1","order":"C",
             "fill_value":9,"dimension_separator":".","filters":null,"compressor":null}
            """));
        await sourceStore.WriteAsync("sample/deep/pixels/.zattrs", Encoding.UTF8.GetBytes("""{"units":"counts"}"""));
        await sourceStore.WriteAsync("sample/deep/pixels/0", [1, 2]);

        await ZarrV2ToV3Converter.ConvertHierarchyAsync(sourceStore, destinationStore);

        var root = await ZarrGroup.OpenRootAsync(destinationStore);
        var sample = await root.OpenGroupAsync("sample");
        var deep = await root.OpenGroupAsync("sample/deep");
        var pixels = await root.OpenArrayAsync("sample/deep/pixels");
        Assert.Equal(7, root.Metadata.RawAttributes!.Value.GetProperty("project").GetProperty("id").GetInt32());
        Assert.Equal("nuclei", sample.Metadata.RawAttributes!.Value.GetProperty("labels")[0].GetString());
        Assert.Equal("kept", deep.Metadata.RawAttributes!.Value.GetProperty("note").GetString());
        Assert.Equal("counts", pixels.Metadata.RawAttributes!.Value.GetProperty("units").GetString());
        byte[] decoded = await pixels.ReadRegionAsync([0], [4]);
        Assert.Equal<byte>([1, 2, 9, 9], decoded);
        Assert.Equal(["sample/deep/pixels/c/0"], await destinationStore.ListAsync("sample/deep/pixels/c"));
        Assert.Equal(["sample"], await root.ListChildNamesAsync());
    }

    [Fact]
    public async Task ConvertHierarchyAsync_RejectsMissingParentBeforePublishingRoot()
    {
        using var sourceWorkspace = new TestWorkspace();
        using var destinationWorkspace = new TestWorkspace();
        await using var sourceStore = new LocalFileSystemStore(sourceWorkspace.Path);
        await using var destinationStore = new LocalFileSystemStore(destinationWorkspace.Path);
        await sourceStore.WriteAsync(".zgroup", Encoding.UTF8.GetBytes("""{"zarr_format":2}"""));
        await sourceStore.WriteAsync("missing/child/.zgroup", Encoding.UTF8.GetBytes("""{"zarr_format":2}"""));

        await Assert.ThrowsAsync<InvalidDataException>(() =>
            ZarrV2ToV3Converter.ConvertHierarchyAsync(sourceStore, destinationStore));
        Assert.False(await destinationStore.ExistsAsync("zarr.json"));
    }

    [Fact]
    public async Task ConvertArrayAsync_CopiesDecodedV2ChunksIntoV3()
    {
        using var sourceWorkspace = new TestWorkspace();
        using var destinationWorkspace = new TestWorkspace();
        await using var sourceStore = new LocalFileSystemStore(sourceWorkspace.Path);
        await using var destinationStore = new LocalFileSystemStore(destinationWorkspace.Path);
        await sourceStore.WriteAsync(".zgroup", Encoding.UTF8.GetBytes("{\"zarr_format\":2}"));
        await sourceStore.WriteAsync("0/.zarray", Encoding.UTF8.GetBytes("""
            { "zarr_format": 2, "shape": [2, 3], "chunks": [2, 3],
              "dtype": "|u1", "compressor": null, "fill_value": 0,
              "order": "C", "filters": null, "dimension_separator": "." }
            """));
        await sourceStore.WriteAsync("0/0.0", new byte[] { 0, 1, 2, 3, 4, 5 });

        await ZarrV2ToV3Converter.ConvertArrayAsync(sourceStore, "0", destinationStore, "converted");

        var root = await ZarrGroup.OpenRootAsync(destinationStore);
        var converted = await root.OpenArrayAsync("converted");
        var result = await converted.ReadRegionAsync(regionStart: [0, 0], regionEnd: [2, 3]);

        Assert.Equal(3, converted.Metadata.ZarrVersion);
        Assert.Equal(new byte[] { 0, 1, 2, 3, 4, 5 }, result);
    }

    [Theory]
    [InlineData("|u1", "73", "73")]
    [InlineData("|b1", "1", "true")]
    [InlineData("<f4", "\"NaN\"", "\"NaN\"")]
    [InlineData("<c8", "0", "[0,0]")]
    [InlineData("<c8", "[2,-3]", "[2,-3]")]
    [InlineData("<c16", "null", "[0,0]")]
    public async Task ConvertArrayAsync_RecordsCompatibleFillValue(string dtype, string sourceFill, string expectedFill)
    {
        using var sourceWorkspace = new TestWorkspace();
        using var destinationWorkspace = new TestWorkspace();
        await using var sourceStore = new LocalFileSystemStore(sourceWorkspace.Path);
        await using var destinationStore = new LocalFileSystemStore(destinationWorkspace.Path);
        await sourceStore.WriteAsync(".zgroup", Encoding.UTF8.GetBytes("""{"zarr_format":2}"""));
        await sourceStore.WriteAsync("0/.zarray", Encoding.UTF8.GetBytes($$$"""
            {"zarr_format":2,"shape":[2],"chunks":[2],"dtype":"{{{dtype}}}","order":"C",
             "fill_value":{{{sourceFill}}},"dimension_separator":".","filters":null,"compressor":null}
            """));

        var source = await (await ZarrGroup.OpenRootAsync(sourceStore)).OpenArrayAsync("0");
        byte[] sourcePixels = await source.ReadRegionAsync([0], [2]);
        await ZarrV2ToV3Converter.ConvertArrayAsync(sourceStore, "0", destinationStore, "converted");
        var converted = await (await ZarrGroup.OpenRootAsync(destinationStore)).OpenArrayAsync("converted");

        using var expected = JsonDocument.Parse(expectedFill);
        Assert.True(JsonElement.DeepEquals(expected.RootElement, converted.Metadata.FillValue!.Value));
        Assert.Empty(await destinationStore.ListAsync("converted/c"));
        Assert.Equal(sourcePixels, await converted.ReadRegionAsync([0], [2]));
    }

    [Fact]
    public async Task ConvertArrayAsync_PreservesMissingAndCompactEdgeChunks()
    {
        using var sourceWorkspace = new TestWorkspace();
        using var destinationWorkspace = new TestWorkspace();
        await using var sourceStore = new LocalFileSystemStore(sourceWorkspace.Path);
        await using var destinationStore = new LocalFileSystemStore(destinationWorkspace.Path);
        await sourceStore.WriteAsync(".zgroup", Encoding.UTF8.GetBytes("""{"zarr_format":2}"""));
        await sourceStore.WriteAsync("0/.zarray", Encoding.UTF8.GetBytes("""
            {"zarr_format":2,"shape":[2,5],"chunks":[2,2],"dtype":">u2","order":"C","fill_value":4660,
             "dimension_separator":"/","filters":null,"compressor":null}
            """));
        await sourceStore.WriteAsync("0/0/0", new byte[] { 0, 1, 0, 2, 0, 3, 0, 4 });
        await sourceStore.WriteAsync("0/0/2", new byte[] { 0, 5, 0, 6 });

        await ZarrV2ToV3Converter.ConvertArrayAsync(sourceStore, "0", destinationStore, "converted");

        Assert.Equal(new[] { "converted/c/0/0", "converted/c/0/2" }, await destinationStore.ListAsync("converted/c"));
        byte[] edge = Assert.IsType<byte[]>(await destinationStore.ReadAsync("converted/c/0/2"));
        Assert.Equal<byte>([5, 0, 0x34, 0x12, 6, 0, 0x34, 0x12], edge);
        var converted = await (await ZarrGroup.OpenRootAsync(destinationStore)).OpenArrayAsync("converted");
        byte[] pixels = await converted.ReadRegionAsync([0, 0], [2, 5]);
        Assert.Equal<ushort>([1, 2, 4660, 4660, 5, 3, 4, 4660, 4660, 6], MemoryMarshal.Cast<byte, ushort>(pixels).ToArray());
    }

    [Fact]
    public async Task ConvertArrayAsync_ReplacesStoredChunksAndRemovesKeysThatBecameMissing()
    {
        using var sourceWorkspace = new TestWorkspace();
        using var destinationWorkspace = new TestWorkspace();
        await using var sourceStore = new LocalFileSystemStore(sourceWorkspace.Path);
        await using var destinationStore = new LocalFileSystemStore(destinationWorkspace.Path);
        await sourceStore.WriteAsync(".zgroup", Encoding.UTF8.GetBytes("""{"zarr_format":2}"""));
        await sourceStore.WriteAsync("0/.zarray", Encoding.UTF8.GetBytes("""
            {"zarr_format":2,"shape":[4],"chunks":[2],"dtype":"|u1","order":"C","fill_value":73,
             "dimension_separator":".","filters":null,"compressor":null}
            """));
        await sourceStore.WriteAsync("0/0", new byte[] { 1, 2 });
        await sourceStore.WriteAsync("0/1", new byte[] { 3, 4 });
        await ZarrV2ToV3Converter.ConvertArrayAsync(sourceStore, "0", destinationStore, "converted");
        await destinationStore.WriteAsync("other/c/0", new byte[] { 8, 9 });

        await sourceStore.WriteAsync("0/0", new byte[] { 73, 73 });
        await sourceStore.DeleteAsync("0/1");
        await ZarrV2ToV3Converter.ConvertArrayAsync(sourceStore, "0", destinationStore, "converted/");

        byte[] storedFill = Assert.IsType<byte[]>(await destinationStore.ReadAsync("converted/c/0"));
        Assert.Equal<byte>([73, 73], storedFill);
        Assert.False(await destinationStore.ExistsAsync("converted/c/1"));
        byte[] sibling = Assert.IsType<byte[]>(await destinationStore.ReadAsync("other/c/0"));
        Assert.Equal<byte>([8, 9], sibling);
        var converted = await (await ZarrGroup.OpenRootAsync(destinationStore)).OpenArrayAsync("converted");
        byte[] pixels = await converted.ReadRegionAsync([0], [4]);
        Assert.Equal<byte>([73, 73, 73, 73], pixels);
    }
}
