using System.Net;
using System.Text;
using ZarrNET.Core.Zarr;
using ZarrNET.Core.Zarr.Store;
using Xunit;

namespace ZarrNET.Tests;

public sealed class HttpConsolidatedMetadataTests
{
    [Fact]
    public async Task ListAsync_ListsV2ConsolidatedMetadataUnderPrefix()
    {
        using var client = new HttpClient(new StaticResponseHandler(new Dictionary<string, string>
        {
            [".zmetadata"] = """
                { "zarr_consolidated_format": 1, "metadata": {
                  "zarr.json": {}, "images/0/.zarray": {}, "images/0/.zattrs": {},
                  "images/1/.zarray": {}, "plate/.zgroup": {} } }
                """
        }));
        await using var store = new HttpZarrStore("https://example.test/v2.zarr", client);

        var keys = await store.ListAsync("images");

        Assert.Equal(new[] { "images/0/.zarray", "images/0/.zattrs", "images/1/.zarray" }, keys);
    }

    [Fact]
    public async Task ListAsync_UsesV3InlineConsolidatedMetadataWhenV2IndexIsAbsent()
    {
        using var client = new HttpClient(new StaticResponseHandler(new Dictionary<string, string>
        {
            ["zarr.json"] = """
                { "zarr_format": 3, "node_type": "group",
                  "consolidated_metadata": { "kind": "inline", "must_understand": false,
                    "metadata": { "labels/zarr.json": {}, "labels/nuclei/zarr.json": {} } } }
                """
        }));
        await using var store = new HttpZarrStore("https://example.test/v3.zarr", client);

        var keys = await store.ListAsync("labels");

        Assert.Equal(new[] { "labels/nuclei/zarr.json", "labels/zarr.json" }, keys);
    }

    [Fact]
    public async Task ConvertArrayAsync_UsesChunkReadsWhenHttpListingOnlyContainsMetadata()
    {
        using var client = new HttpClient(new StaticResponseHandler(new Dictionary<string, string>
        {
            [".zmetadata"] = """{"zarr_consolidated_format":1,"metadata":{"0/.zarray":{}}}""",
            [".zgroup"] = """{"zarr_format":2}""",
            ["0/.zarray"] = """
                {"zarr_format":2,"shape":[4],"chunks":[2],"dtype":"|u1","order":"C","fill_value":42,
                 "dimension_separator":".","filters":null,"compressor":null}
                """,
            ["0/0"] = "AB"
        }));
        await using var source = new HttpZarrStore("https://example.test/convert-sparse.zarr", client);
        using var workspace = new TestWorkspace();
        await using var destination = new LocalFileSystemStore(workspace.Path);

        Assert.Equal(new[] { "0/.zarray" }, await source.ListAsync("0"));
        await ZarrV2ToV3Converter.ConvertArrayAsync(source, "0", destination, "converted");

        Assert.False(await destination.ExistsAsync("converted/c/1"));
        var root = await ZarrGroup.OpenRootAsync(destination);
        var converted = await root.OpenArrayAsync("converted");
        byte[] pixels = await converted.ReadRegionAsync([0], [4]);
        Assert.Equal<byte>([65, 66, 42, 42], pixels);
    }

    [Fact]
    public async Task EstimateOmeImageBytesAsync_ReturnsUnknownWhenHttpCanOnlyListMetadata()
    {
        using var client = new HttpClient(new StaticResponseHandler(new Dictionary<string, string>
        {
            [".zmetadata"] = """{"zarr_consolidated_format":1,"metadata":{"0/.zarray":{}}}""",
            [".zgroup"] = """{"zarr_format":2}""",
            [".zattrs"] = """
                {"multiscales":[{"version":"0.4","axes":[{"name":"y","type":"space"},{"name":"x","type":"space"}],
                 "datasets":[{"path":"0","coordinateTransformations":[{"type":"scale","scale":[1,1]}]}]}]}
                """,
            ["0/.zarray"] = """
                {"zarr_format":2,"shape":[1,4],"chunks":[1,2],"dtype":"|u1","order":"C","fill_value":42,
                 "dimension_separator":".","filters":null,"compressor":null}
                """,
            ["0/0.0"] = "AB"
        }));
        await using var source = new HttpZarrStore("https://example.test/estimate-sparse.zarr", client);
        using var workspace = new TestWorkspace();
        await using var destination = new LocalFileSystemStore(workspace.Path);

        Assert.Null(await ZarrV2ToV3Converter.EstimateOmeImageBytesAsync(source));
        await ZarrV2ToV3Converter.ConvertOmeImageAsync(source, destination);
        Assert.True(await destination.ExistsAsync("0/c/0/0"));
        Assert.False(await destination.ExistsAsync("0/c/0/1"));
    }

    private sealed class StaticResponseHandler : HttpMessageHandler
    {
        private readonly IReadOnlyDictionary<string, string> _responses;

        public StaticResponseHandler(IReadOnlyDictionary<string, string> responses) => _responses = responses;

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            var uri = request.RequestUri ?? throw new InvalidOperationException("The test request has no URL.");
            var key = string.Concat(uri.Segments.Skip(2));
            var response = !_responses.TryGetValue(key, out string? payload)
                ? new HttpResponseMessage(HttpStatusCode.NotFound)
                : new HttpResponseMessage(HttpStatusCode.OK)
                {
                    Content = new StringContent(payload, Encoding.UTF8, "application/json")
                };
            return Task.FromResult(response);
        }
    }
}
