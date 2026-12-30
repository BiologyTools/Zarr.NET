using System.Runtime.InteropServices;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using ZarrNET.Core;
using ZarrNET.Core.Zarr;
using ZarrNET.Core.Zarr.Store;
using Xunit;

namespace ZarrNET.Tests;

public sealed class OmeImageConversionTests
{
    private const string FieldLog = "bioimager/mosaic-fields.jsonl";
    private const string FieldRecord = """{"row":0,"column":1,"stageXMicrometers":200.25}""";

    [Fact]
    public async Task ConvertOmeImageAsync_PreservesCameraCalibrationChannelsAndSparsePyramid()
    {
        using var sourceWorkspace = new TestWorkspace();
        using var destinationWorkspace = new TestWorkspace();
        await using var source = new LocalFileSystemStore(sourceWorkspace.Path);
        await using var destination = new LocalFileSystemStore(destinationWorkspace.Path);
        await SeedImageAsync(source);
        await WriteTextAsync(source, FieldLog, FieldRecord);

        await ZarrV2ToV3Converter.ConvertOmeImageAsync(source, destination, [FieldLog]);

        await using var reader = await OmeZarrReader.OpenAsync(destinationWorkspace.Path);
        Assert.Equal("0.5", reader.NgffVersion);
        var levels = await reader.AsMultiscaleImage().OpenAllResolutionLevelsAsync();
        Assert.Equal(2, levels.Count);
        Assert.All(levels.SelectMany(level => level.EffectiveAxes.Skip(2)),
            axis => Assert.Equal("micrometer", axis.Unit));
        Assert.Equal(new double[] { 1.5, 1, 2, 0.5, 0.25 }, levels[0].Dataset.CoordinateTransformations[0].Scale);
        Assert.Equal(new double[] { 1.5, 1, 2, 1, 0.5 }, levels[1].Dataset.CoordinateTransformations[0].Scale);
        Assert.Equal(new double[] { 0, 0, 50, 100, 200 }, levels[1].Dataset.CoordinateTransformations[1].Translation);

        var full = await levels[0].ReadTileAsync(0, 0, 4, 2, t: 1, c: 2, z: 1);
        var reduced = await levels[1].ReadTileAsync(0, 0, 2, 1, t: 1, c: 2, z: 1);
        Assert.Equal<ushort>([257, 258, 400, 400, 259, 260, 400, 400],
            MemoryMarshal.Cast<byte, ushort>(full!.Data).ToArray());
        Assert.Equal<ushort>([258, 400], MemoryMarshal.Cast<byte, ushort>(reduced!.Data).ToArray());
        Assert.False(await destination.ExistsAsync("0/c/1/2/1/0/1"));

        string[] axes = ["t", "c", "z", "y", "x"];
        var root = await ZarrGroup.OpenRootAsync(destination);
        Assert.Equal(axes, (await root.OpenArrayAsync("0")).Metadata.DimensionNames);
        var group = await root.OpenGroupAsync("pyramid");
        Assert.Equal("scales", group.Metadata.RawAttributes!.Value.GetProperty("description").GetString());
        var coarse = await group.OpenArrayAsync("1");
        Assert.Equal(axes, coarse.Metadata.DimensionNames);
        Assert.Equal("nearest", coarse.Metadata.RawAttributes!.Value.GetProperty("downsample").GetString());
        JsonElement attributes = root.Metadata.RawAttributes!.Value;
        Assert.False(attributes.TryGetProperty("multiscales", out _));
        var ome = attributes.GetProperty("ome");
        Assert.False(ome.GetProperty("multiscales")[0].TryGetProperty("version", out _));
        var channels = ome.GetProperty("omero").GetProperty("channels");
        Assert.Equal("Blue", channels[2].GetProperty("label").GetString());
        Assert.Equal("0000FF", channels[2].GetProperty("color").GetString());
        Assert.Equal(65535, channels[2].GetProperty("window").GetProperty("end").GetInt32());
        Assert.Equal(17.5, attributes.GetProperty("bioimager").GetProperty("requestedExposureMilliseconds").GetDouble());
        var copiedLog = await destination.ReadAsync(FieldLog);
        Assert.Equal(FieldRecord, Encoding.UTF8.GetString(copiedLog!));
    }

    [Fact]
    public async Task ConvertOmeImageAsync_RetriesWithoutPublishingIncompleteImageOrKeepingStaleChunks()
    {
        using var sourceWorkspace = new TestWorkspace();
        using var destinationWorkspace = new TestWorkspace();
        await using var source = new LocalFileSystemStore(sourceWorkspace.Path);
        await using var destination = new LocalFileSystemStore(destinationWorkspace.Path);
        await SeedImageAsync(source);

        await Assert.ThrowsAsync<FileNotFoundException>(() =>
            ZarrV2ToV3Converter.ConvertOmeImageAsync(source, destination, [FieldLog]));

        Assert.False(await destination.ExistsAsync("zarr.json"));
        Assert.True(await destination.ExistsAsync("0/c/1/2/1/0/0"));
        await source.DeleteAsync("0/1.2.1.0.0");
        await WriteTextAsync(source, FieldLog, FieldRecord);
        await ZarrV2ToV3Converter.ConvertOmeImageAsync(source, destination, [FieldLog]);

        Assert.True(await destination.ExistsAsync("zarr.json"));
        Assert.False(await destination.ExistsAsync("0/c/1/2/1/0/0"));
        await Assert.ThrowsAsync<ArgumentException>(() =>
            ZarrV2ToV3Converter.ConvertOmeImageAsync(source, destination, [FieldLog]));
    }

    [Theory]
    [InlineData("F", "null")]
    [InlineData("C", """[{"id":"delta","dtype":">u2"}]""")]
    public async Task ConvertOmeImageAsync_RejectsUnsupportedPixelLayoutBeforeWriting(string order, string filters)
    {
        using var sourceWorkspace = new TestWorkspace();
        using var destinationWorkspace = new TestWorkspace();
        await using var source = new LocalFileSystemStore(sourceWorkspace.Path);
        await using var destination = new LocalFileSystemStore(destinationWorkspace.Path);
        await SeedImageAsync(source);
        var array = JsonNode.Parse((await source.ReadAsync("pyramid/1/.zarray"))!)!;
        array["order"] = order;
        array["filters"] = JsonNode.Parse(filters);
        await WriteTextAsync(source, "pyramid/1/.zarray", array.ToJsonString());

        await Assert.ThrowsAsync<NotSupportedException>(() =>
            ZarrV2ToV3Converter.ConvertOmeImageAsync(source, destination));

        Assert.Empty(await destination.ListAsync());
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task EstimateOmeImageBytesAsync_MatchesSparseOutputAndReportsEachLevel(bool hasReducedChunk)
    {
        using var sourceWorkspace = new TestWorkspace();
        using var destinationWorkspace = new TestWorkspace();
        await using var source = new LocalFileSystemStore(sourceWorkspace.Path);
        await using var destination = new LocalFileSystemStore(destinationWorkspace.Path);
        await SeedImageAsync(source);
        await WriteTextAsync(source, FieldLog, FieldRecord);
        // This edge tile has one pixel per row. The v3 writer pads it to a full chunk.
        await source.WriteAsync("0/1.2.1.0.2", new byte[] { 1, 5, 1, 6 });
        // Extra keys outside the declared array grid do not become output chunks.
        await source.WriteAsync("0/1.2.1.0.3", new byte[] { 9, 9 });
        if (!hasReducedChunk)
            await source.DeleteAsync("pyramid/1/1/2/1/0/0");

        decimal? estimate = await ZarrV2ToV3Converter.EstimateOmeImageBytesAsync(source, [FieldLog]);
        var progress = new ChunkProgress();
        await ZarrV2ToV3Converter.ConvertOmeImageAsync(source, destination, [FieldLog], progress, CancellationToken.None);

        long actual = Directory.EnumerateFiles(destinationWorkspace.Path, "*", SearchOption.AllDirectories)
            .Sum(path => new FileInfo(path).Length);
        Assert.Equal((decimal?)actual, estimate);
        Assert.Equal(8, (await destination.ReadAsync("0/c/1/2/1/0/2"))!.Length);
        Assert.False(await destination.ExistsAsync("0/c/1/2/1/0/3"));

        List<(int Level, int Levels, long CopiedChunks, long? TotalChunks)> expected =
            [(1, 2, 0, 2), (1, 2, 1, 2), (1, 2, 2, 2), (2, 2, 0, hasReducedChunk ? 1 : 0)];
        if (hasReducedChunk)
            expected.Add((2, 2, 1, 1));
        Assert.Equal(expected, progress.Updates);
    }

    [Fact]
    public async Task ConvertOmeImageAsync_BloscLz4ReducesStoredBytesAndPreservesSparsePixels()
    {
        using var sourceWorkspace = new TestWorkspace();
        using var plainWorkspace = new TestWorkspace();
        using var compressedWorkspace = new TestWorkspace();
        await using var source = new LocalFileSystemStore(sourceWorkspace.Path);
        await using var plain = new LocalFileSystemStore(plainWorkspace.Path);
        await using var compressed = new LocalFileSystemStore(compressedWorkspace.Path);
        await SeedImageAsync(source);
        await WriteTextAsync(source, FieldLog, FieldRecord);
        await WriteTextAsync(source, "0/.zarray", """
            {"zarr_format":2,"shape":[2,3,2,64,128],"chunks":[1,1,1,64,64],"dtype":">u2","order":"C",
             "fill_value":400,"dimension_separator":".","compressor":null,"filters":null}
            """);
        var tile = new byte[64 * 64 * sizeof(ushort)];
        for (int i = 0; i < tile.Length; i += sizeof(ushort))
        {
            tile[i] = 4;
            tile[i + 1] = (byte)((i / (64 * sizeof(ushort))) % 4);
        }
        await source.WriteAsync("0/1.2.1.0.0", tile);

        await ZarrV2ToV3Converter.ConvertOmeImageAsync(source, plain, [FieldLog]);
        var progress = new ChunkProgress();
        await ZarrV2ToV3Converter.ConvertOmeImageAsync(source, compressed, [FieldLog], ZarrCompression.BloscLz4,
            progress, CancellationToken.None);

        Assert.Equal(new (int, int, long, long?)[] { (1, 2, 0, 1), (1, 2, 1, 1), (2, 2, 0, 1), (2, 2, 1, 1) },
            progress.Updates.ToArray());
        byte[] stored = (await compressed.ReadAsync("0/c/1/2/1/0/0"))!;
        Assert.True(stored.Length < tile.Length);
        Assert.False(await compressed.ExistsAsync("0/c/1/2/1/0/1"));
        Assert.Equal(FieldRecord, Encoding.UTF8.GetString((await compressed.ReadAsync(FieldLog))!));

        await using var plainReader = await OmeZarrReader.OpenAsync(plainWorkspace.Path);
        await using var compressedReader = await OmeZarrReader.OpenAsync(compressedWorkspace.Path);
        var plainLevels = await plainReader.AsMultiscaleImage().OpenAllResolutionLevelsAsync();
        var compressedLevels = await compressedReader.AsMultiscaleImage().OpenAllResolutionLevelsAsync();
        for (int i = 0; i < plainLevels.Count; i++)
        {
            int width = (int)plainLevels[i].Shape[4], height = (int)plainLevels[i].Shape[3];
            var expected = await plainLevels[i].ReadTileAsync(0, 0, width, height, t: 1, c: 2, z: 1);
            var actual = await compressedLevels[i].ReadTileAsync(0, 0, width, height, t: 1, c: 2, z: 1);
            Assert.Equal(expected!.Data, actual!.Data);
            Assert.Equal("micrometer", compressedLevels[i].EffectiveAxes[4].Unit);
            Assert.Equal(plainLevels[i].Dataset.CoordinateTransformations[0].Scale,
                compressedLevels[i].Dataset.CoordinateTransformations[0].Scale);
        }

        var root = await ZarrGroup.OpenRootAsync(compressed);
        var main = await root.OpenArrayAsync("0");
        var reduced = await root.OpenArrayAsync("pyramid/1");
        foreach (var array in new[] { main, reduced })
        {
            Assert.Equal(new[] { "bytes", "blosc" }, array.Metadata.Codecs.Select(codec => codec.Name));
            Assert.Equal("shuffle", array.Metadata.Codecs[1].Configuration!.Value.GetProperty("shuffle").GetString());
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task RewriteOmeImageAsync_ReencodesLegacyBloscLevelsAndCopiesMetadataAndSidecar(bool legacySpelling)
    {
        using var v2Workspace = new TestWorkspace();
        using var sourceWorkspace = new TestWorkspace();
        using var destinationWorkspace = new TestWorkspace();
        await using var v2 = new LocalFileSystemStore(v2Workspace.Path);
        await using var source = new LocalFileSystemStore(sourceWorkspace.Path);
        await using var destination = new LocalFileSystemStore(destinationWorkspace.Path);
        await SeedImageAsync(v2);
        await WriteTextAsync(v2, FieldLog, FieldRecord);
        await ZarrV2ToV3Converter.ConvertOmeImageAsync(v2, source, [FieldLog], ZarrCompression.BloscLz4,
            progress: null, CancellationToken.None);

        const string tile = "0/c/1/2/1/0/0";
        byte[] legacy =
        [
            1, 1, 0x31, 2, // An older writer set the no-split flag on two streams.
            8, 0, 0, 0, 8, 0, 0, 0, 36, 0, 0, 0,
            20, 0, 0, 0,
            4, 0, 0, 0, 1, 2, 3, 4,
            4, 0, 0, 0, 1, 1, 1, 1
        ];
        await source.WriteAsync(tile, legacy);
        var originalLevel = JsonNode.Parse((await source.ReadAsync("0/zarr.json"))!)!;
        originalLevel["codecs"]![1]!["configuration"]!["shuffle"] = legacySpelling ? "byteshuffle" : "shuffle";
        await WriteTextAsync(source, "0/zarr.json", originalLevel.ToJsonString());
        var rootBefore = JsonNode.Parse((await source.ReadAsync("zarr.json"))!)!;

        Assert.True(await ZarrV2ToV3Converter.CanRewriteOmeImageAsync(source));
        Assert.True(await ZarrV2ToV3Converter.EstimateOmeImageRewriteBytesAsync(source, [FieldLog]) > 0);
        var progress = new ChunkProgress();
        await ZarrV2ToV3Converter.RewriteOmeImageAsync(source, destination, [FieldLog], ZarrCompression.BloscLz4, progress);

        byte[] originalBytes = (await source.ReadAsync(tile))!;
        Assert.Equal(legacy, originalBytes);
        var rootAfter = JsonNode.Parse((await destination.ReadAsync("zarr.json"))!)!;
        Assert.True(JsonNode.DeepEquals(rootBefore, rootAfter));
        var levelAfter = JsonNode.Parse((await destination.ReadAsync("0/zarr.json"))!)!;
        Assert.Equal("shuffle", (string?)levelAfter["codecs"]![1]!["configuration"]!["shuffle"]);
        Assert.False(await destination.ExistsAsync("0/c/1/2/1/0/1"));
        Assert.Equal(FieldRecord, Encoding.UTF8.GetString((await destination.ReadAsync(FieldLog))!));
        Assert.Equal(new (int, int, long, long?)[] { (1, 2, 0, 1), (1, 2, 1, 1), (2, 2, 0, 1), (2, 2, 1, 1) },
            progress.Updates.ToArray());

        await using var reader = await OmeZarrReader.OpenAsync(destinationWorkspace.Path);
        var levels = await reader.AsMultiscaleImage().OpenAllResolutionLevelsAsync();
        var full = await levels[0].ReadTileAsync(0, 0, 4, 2, t: 1, c: 2, z: 1);
        var reduced = await levels[1].ReadTileAsync(0, 0, 2, 1, t: 1, c: 2, z: 1);
        Assert.Equal<ushort>([257, 258, 400, 400, 259, 260, 400, 400], MemoryMarshal.Cast<byte, ushort>(full!.Data).ToArray());
        Assert.Equal<ushort>([258, 400], MemoryMarshal.Cast<byte, ushort>(reduced!.Data).ToArray());
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task RewriteOmeImageAsync_RejectsMissingLabelAndUnsupportedChunkKeysBeforeWriting(bool labels)
    {
        using var v2Workspace = new TestWorkspace();
        using var sourceWorkspace = new TestWorkspace();
        using var destinationWorkspace = new TestWorkspace();
        await using var v2 = new LocalFileSystemStore(v2Workspace.Path);
        await using var source = new LocalFileSystemStore(sourceWorkspace.Path);
        await using var destination = new LocalFileSystemStore(destinationWorkspace.Path);
        await SeedImageAsync(v2);
        await ZarrV2ToV3Converter.ConvertOmeImageAsync(v2, source, null, ZarrCompression.BloscLz4, null, CancellationToken.None);
        if (labels)
            await WriteTextAsync(source, "labels/zarr.json", """{"zarr_format":3,"node_type":"group","attributes":{"ome":{"version":"0.5","labels":["missing"]}}}""");
        else
        {
            var level = JsonNode.Parse((await source.ReadAsync("pyramid/1/zarr.json"))!)!;
            level["chunk_key_encoding"]!["name"] = "v2";
            await WriteTextAsync(source, "pyramid/1/zarr.json", level.ToJsonString());
        }

        Assert.False(await ZarrV2ToV3Converter.CanRewriteOmeImageAsync(source));
        Task Copy() => ZarrV2ToV3Converter.RewriteOmeImageAsync(source, destination, null, ZarrCompression.None, progress: null);
        if (labels)
            await Assert.ThrowsAsync<FileNotFoundException>(Copy);
        else
            await Assert.ThrowsAsync<NotSupportedException>(Copy);
        Assert.Empty(await destination.ListAsync());
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    public async Task CopyOmeImageAsync_PreservesNestedLabelPyramidAndCatalogue(bool rewrite, bool legacyWithoutCatalogue)
    {
        using var v2Workspace = new TestWorkspace();
        using var v3Workspace = new TestWorkspace();
        using var destinationWorkspace = new TestWorkspace();
        await using var v2 = new LocalFileSystemStore(v2Workspace.Path);
        await using var v3 = new LocalFileSystemStore(v3Workspace.Path);
        await using var destination = new LocalFileSystemStore(destinationWorkspace.Path);
        await SeedImageAsync(v2);
        if (rewrite)
            await ZarrV2ToV3Converter.ConvertOmeImageAsync(v2, v3);

        IZarrStore source = rewrite ? v3 : v2;
        const string labelPath = "labels/review/regions";
        const string v2Group = """{"zarr_format":2}""";
        if (!legacyWithoutCatalogue)
        {
            await WriteTextAsync(source, "labels/.zgroup", v2Group);
            await WriteTextAsync(source, "labels/.zattrs", """{"labels":["review/regions"],"description":"manual masks"}""");
        }
        await WriteTextAsync(source, $"{labelPath}/.zgroup", v2Group);
        await WriteTextAsync(source, $"{labelPath}/.zattrs", """
            {
              "multiscales":[{"name":"Regions","version":"0.4","axes":[
                {"name":"y","type":"space","unit":"micrometer"},{"name":"x","type":"space","unit":"micrometer"}
              ],"datasets":[
                {"path":"0","coordinateTransformations":[{"type":"scale","scale":[0.5,0.25]},
                  {"type":"translation","translation":[100,200]}]},
                {"path":"1","coordinateTransformations":[{"type":"scale","scale":[1,0.5]},
                  {"type":"translation","translation":[100,200]}]}
              ]}],
              "image-label":{"version":"0.4","source":{"image":"../../../"},
                "colors":[{"label-value":417,"rgba":[20,40,60,200]}],
                "properties":[{"label-value":417,"name":"Region A"}]},
              "analysis":{"operator":"test"}
            }
            """);
        await WriteTextAsync(source, $"{labelPath}/0/.zarray", """
            {"zarr_format":2,"shape":[2,5],"chunks":[2,2],"dtype":"<u2","order":"C",
             "fill_value":0,"dimension_separator":"/","compressor":null}
            """);
        await WriteTextAsync(source, $"{labelPath}/1/.zarray", """
            {"zarr_format":2,"shape":[1,3],"chunks":[1,1],"dtype":"<u2","order":"C",
             "fill_value":0,"dimension_separator":"/","compressor":null}
            """);
        await source.WriteAsync($"{labelPath}/0/0/0", new byte[] { 161, 1, 0, 0, 0, 0, 161, 1 });
        await source.WriteAsync($"{labelPath}/1/0/0", new byte[] { 161, 1 });

        decimal? estimate = rewrite
            ? await ZarrV2ToV3Converter.EstimateOmeImageRewriteBytesAsync(source)
            : await ZarrV2ToV3Converter.EstimateOmeImageBytesAsync(source);
        var progress = new ChunkProgress();
        if (rewrite)
            await ZarrV2ToV3Converter.RewriteOmeImageAsync(source, destination, null, ZarrCompression.None, progress);
        else
            await ZarrV2ToV3Converter.ConvertOmeImageAsync(source, destination, null, progress, CancellationToken.None);

        Assert.All(progress.Updates, update => Assert.Equal(4, update.Levels));
        Assert.Equal((4, 4, 1L, (long?)1), progress.Updates[^1]);
        Assert.Equal((decimal?)Directory.EnumerateFiles(destinationWorkspace.Path, "*", SearchOption.AllDirectories)
            .Sum(path => new FileInfo(path).Length), estimate);
        Assert.True(await destination.ExistsAsync("labels/review/zarr.json"));
        Assert.False(await destination.ExistsAsync($"{labelPath}/0/c/0/1"));

        await using var reader = await OmeZarrReader.OpenAsync(destinationWorkspace.Path);
        var catalogue = await reader.AsMultiscaleImage().OpenLabelsAsync();
        Assert.Equal(new[] { "review/regions" }, catalogue.LabelNames);
        var label = await catalogue.OpenLabelAsync("review/regions");
        Assert.Equal(new[] { 20, 40, 60, 200 }, Assert.Single(label.ImageLabelMetadata.Colors).Rgba);
        var full = await label.OpenResolutionLevelAsync();
        var coarse = await label.OpenResolutionLevelAsync(datasetIndex: 1);
        Assert.Equal("micrometer", full.EffectiveAxes[1].Unit);
        Assert.Equal(new[] { 100d, 200d }, coarse.Dataset.CoordinateTransformations[1].Translation);
        var tile = await full.ReadTileAsync(0, 0, 2, 2);
        Assert.Equal<ushort>([417, 0, 0, 417], MemoryMarshal.Cast<byte, ushort>(tile!.Data).ToArray());

        var node = JsonNode.Parse((await destination.ReadAsync($"{labelPath}/zarr.json"))!)!;
        var labelAttributes = node["attributes"]!;
        Assert.Equal("test", (string?)labelAttributes["analysis"]!["operator"]);
        var display = labelAttributes["ome"]!["image-label"]!;
        Assert.Equal("../../../", (string?)display["source"]!["image"]);
        Assert.Equal("0.5", (string?)display["version"]);
        Assert.Equal("Region A", (string?)display["properties"]![0]!["name"]);
    }

    private sealed class ChunkProgress : IProgress<(int Level, int Levels, long CopiedChunks, long? TotalChunks)>
    {
        public List<(int Level, int Levels, long CopiedChunks, long? TotalChunks)> Updates { get; } = [];

        public void Report((int Level, int Levels, long CopiedChunks, long? TotalChunks) value) => Updates.Add(value);
    }

    private static async Task SeedImageAsync(IZarrStore store)
    {
        const string group = """{"zarr_format":2}""";
        await WriteTextAsync(store, ".zgroup", group);
        await WriteTextAsync(store, "pyramid/.zgroup", group);
        await WriteTextAsync(store, "pyramid/.zattrs", """{"description":"scales"}""");
        await WriteTextAsync(store, "pyramid/1/.zattrs", """{"downsample":"nearest"}""");
        await WriteTextAsync(store, ".zattrs", """
            {
              "multiscales":[{"name":"Camera RGB","version":"0.4","type":"nearest","axes":[
                {"name":"t","type":"time","unit":"second"},{"name":"c","type":"channel"},
                {"name":"z","type":"space","unit":"micrometer"},{"name":"y","type":"space","unit":"micrometer"},
                {"name":"x","type":"space","unit":"micrometer"}
              ],"datasets":[
                {"path":"0","coordinateTransformations":[{"type":"scale","scale":[1.5,1,2,0.5,0.25]},
                  {"type":"translation","translation":[0,0,50,100,200]}]},
                {"path":"pyramid/1","coordinateTransformations":[{"type":"scale","scale":[1.5,1,2,1,0.5]},
                  {"type":"translation","translation":[0,0,50,100,200]}]}
              ]}],
              "omero":{"channels":[
                {"label":"Red", "color":"FF0000","window":{"min":0,"max":65535,"start":0,"end":65535}},
                {"label":"Green","color":"00FF00","window":{"min":0,"max":65535,"start":0,"end":65535}},
                {"label":"Blue","color":"0000FF","window":{"min":0,"max":65535,"start":0,"end":65535}}
              ]},
              "bioimager":{"requestedExposureMilliseconds":17.5,"mosaicFields":{"path":"bioimager/mosaic-fields.jsonl","count":1}}
            }
            """);
        await WriteTextAsync(store, "0/.zarray", """
            {"zarr_format":2,"shape":[2,3,2,2,5],"chunks":[1,1,1,2,2],"dtype":">u2","order":"C",
             "fill_value":400,"dimension_separator":".","compressor":null,"filters":null}
            """);
        await WriteTextAsync(store, "pyramid/1/.zarray", """
            {"zarr_format":2,"shape":[2,3,2,1,2],"chunks":[1,1,1,1,1],"dtype":">u2","order":"C",
             "fill_value":400,"dimension_separator":"/","compressor":null,"filters":null}
            """);
        await store.WriteAsync("0/1.2.1.0.0", new byte[] { 1, 1, 1, 2, 1, 3, 1, 4 });
        await store.WriteAsync("pyramid/1/1/2/1/0/0", new byte[] { 1, 2 });
    }

    private static Task WriteTextAsync(IZarrStore store, string key, string json) =>
        store.WriteAsync(key, Encoding.UTF8.GetBytes(json));
}
