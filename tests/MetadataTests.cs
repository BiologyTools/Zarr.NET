using System.Text.Json;
using Xunit;
using ZarrNET;
using ZarrNET.Core;
using ZarrNET.Core.OmeZarr.Coordinates;
using ZarrNET.Core.OmeZarr.Metadata;

public class MetadataTests : IDisposable
{
    private readonly DirectoryInfo _root = Directory.CreateTempSubdirectory("zarrnet-");

    public void Dispose() => _root.Delete(recursive: true);

    private ZarrJsonDocument Read(string path) =>
        ZarrJsonDocument.Parse(File.ReadAllBytes(Path.Combine(_root.FullName, path, "zarr.json")));

    [Fact]
    public async Task WritesCanonicalBloscMetadataAtEveryLevel()
    {
        var image = new BioImageDescriptor(64, 64, new ZCT(4, 1, 1))
            { ChunkX = 64, ChunkY = 64, ChunkZ = 4 };
        await using var writer = await OmeZarrWriter.CreateAsync(_root.FullName, image,
            [new(64, 64, 1), new(32, 32, 2)]);

        foreach (var level in new[] { "0", "1" })
        {
            var doc = Read(level);
            Assert.Equal(new[] { "t", "c", "z", "y", "x" }, doc.DimensionNames);
            Assert.Equal(new[] { "bytes", "blosc" }, doc.Codecs.Select(c => c.Name));
            Assert.Equal("little", doc.Codecs[0].Configuration.Value.GetProperty("endian").GetString());
            var cfg = doc.Codecs[1].Configuration.Value;
            Assert.Equal("shuffle", cfg.GetProperty("shuffle").GetString());
            Assert.Equal(2, cfg.GetProperty("typesize").GetInt32());
            Assert.Equal("lz4", cfg.GetProperty("cname").GetString());
        }
    }

    [Fact]
    public async Task PhysicalSpacingIsAppliedOncePerLevel()
    {
        var image = new BioImageDescriptor(64, 64, new ZCT(4, 1, 1))
            { PhysicalSizeZ = 3, PhysicalSizeY = 0.5, PhysicalSizeX = 0.25 };
        await using var writer = await OmeZarrWriter.CreateAsync(_root.FullName, image,
            [new(64, 64, 1), new(32, 32, 2)]);
        var ms = Assert.Single(OmeAttributesParser.ParseMultiscales(Read("").Attributes.Value));
        var service = new CoordinateTransformService();
        Assert.Equal(new[] { 1, 1, 3, 0.5, 0.25 }, service.GetPixelSize(ms.Datasets[0], ms));
        Assert.Equal(new[] { 1, 1, 3, 1, 0.5 }, service.GetPixelSize(ms.Datasets[1], ms));
    }

    [Theory]
    [InlineData("bool", "false")]
    [InlineData("complex64", "[0,0]")]
    [InlineData("complex128", "[0,0]")]
    [InlineData("float32", "0")]
    public async Task ZeroFillMatchesDtype(string dtype, string expected)
    {
        var image = new BioImageDescriptor(2, 3, new ZCT(1, 1, 1))
            { DataType = dtype, Compression = ZarrCompression.None };
        await using var writer = await OmeZarrWriter.CreateAsync(_root.FullName, image);
        var doc = Read("0");
        Assert.Equal("bytes", Assert.Single(doc.Codecs).Name);
        Assert.Equal(expected, JsonSerializer.Serialize(doc.FillValue.Value));
    }

    private static CodecPipeline V3(string settings)
    {
        var doc = ZarrJsonDocument.Parse($$$"""
            {"zarr_format":3,"node_type":"array","shape":[1024],"data_type":"uint16",
             "chunk_grid":{"name":"regular","configuration":{"chunk_shape":[1024]}},
             "chunk_key_encoding":{"name":"default","configuration":{"separator":"/"}},
             "fill_value":0,"codecs":[{"name":"bytes","configuration":{"endian":"little"}},
             {"name":"blosc","configuration":{"cname":"lz4","clevel":5,"blocksize":0,{{{settings}}}}}]}
            """);
        return CodecFactory.BuildPipeline(ZarrArrayMetadata.FromDocument(doc));
    }

    [Theory]
    [InlineData("\"shuffle\":\"shuffle\",\"typesize\":2", 1)]
    [InlineData("\"shuffle\":\"byteshuffle\",\"typesize\":2", 1)]
    [InlineData("\"shuffle\":1,\"typesize\":2", 1)]
    [InlineData("\"shuffle\":\"noshuffle\"", 0)]
    public async Task ReadsShuffleModes(string settings, int flag)
    {
        var pipeline = V3(settings);
        var data = new byte[2048];
        var frame = await pipeline.EncodeAsync(data);
        Assert.Equal(flag, frame[2] & 1);
        Assert.Equal(data, await pipeline.DecodeAsync(frame));
    }

    [Theory]
    [InlineData("\"shuffle\":\"unknown\",\"typesize\":2")]
    [InlineData("\"shuffle\":null,\"typesize\":2")]
    [InlineData("\"shuffle\":-1,\"typesize\":2")]
    [InlineData("\"shuffle\":3,\"typesize\":2")]
    [InlineData("\"typesize\":2")]
    [InlineData("\"shuffle\":\"shuffle\"")]
    [InlineData("\"shuffle\":\"shuffle\",\"typesize\":0")]
    [InlineData("\"shuffle\":\"bitshuffle\",\"typesize\":256")]
    public void RejectsInvalidV3ShuffleConfiguration(string settings) =>
        Assert.Throws<InvalidDataException>(() => V3(settings));

    [Theory]
    [InlineData(-1)]
    [InlineData(2)]
    public async Task SingleByteV2BitshuffleDoesNotSilentlyUseByteShuffle(int mode)
    {
        var doc = new ZarrV2ArrayDocument
        {
            ZarrFormat = 2, Dtype = "|u1", Shape = [1024], Chunks = [1024],
            Compressor = new ZarrV2CompressorDocument { Id = "blosc", Cname = "lz4", Shuffle = mode }
        };
        var metadata = ZarrArrayMetadata.FromV2Document(doc, null);
        Assert.Equal(2, metadata.Codecs[1].Configuration.Value.GetProperty("shuffle").GetInt32());
        var pipeline = CodecFactory.BuildPipeline(metadata);
        await Assert.ThrowsAsync<NotSupportedException>(() => pipeline.EncodeAsync(new byte[1024]));
    }

    [Theory]
    [InlineData(0, 0)]
    [InlineData(1, 1)]
    [InlineData(-1, 1)]
    public async Task V2UsesNumericModesAndDtypeWidth(int mode, int flag)
    {
        var doc = ZarrV2ArrayDocument.Parse($$"""
            {"zarr_format":2,"shape":[1024],"chunks":[1024],"dtype":">u2","order":"C",
             "filters":null,"fill_value":0,
             "compressor":{"id":"blosc","cname":"lz4","shuffle":{{mode}},"clevel":5}
            }
            """);
        var pipeline = CodecFactory.BuildPipeline(ZarrArrayMetadata.FromV2Document(doc, null));
        byte[] raw = Enumerable.Range(0, 1024).SelectMany(i => BitConverter.GetBytes((ushort)(i / 8))).ToArray();
        var frame = await pipeline.EncodeAsync(raw);
        Assert.Equal(2, frame[3]);
        Assert.Equal(flag, frame[2] & 1);
        Assert.Equal(raw, await pipeline.DecodeAsync(frame));
    }
}
