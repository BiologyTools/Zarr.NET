using System.Buffers.Binary;
using System.Net;
using System.Text;
using ZarrNET.Core.Zarr;
using ZarrNET.Core.Zarr.Store;
using Xunit;

namespace ZarrNET.Tests;

public sealed class HttpConsolidatedMetadataTests
{
    [Fact]
    public async Task ReadAsync_RetriesServiceUnavailableWithoutDisposingCallerClient()
    {
        var handler = new TransientResponseHandler();
        using var client = new HttpClient(handler);
        await using var store = new HttpZarrStore($"https://example.test/retry-{Guid.NewGuid():N}", client);

        byte[]? data = await store.ReadAsync("c/0");

        Assert.Equal<byte>([1, 2, 3], Assert.IsType<byte[]>(data));
        Assert.Equal(2, handler.RequestCount);
        using var response = await client.GetAsync("https://example.test/still-usable");
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
    }

    [Fact]
    public async Task ReadWithProgressAsync_ReportsLargeDownloadIncrementally()
    {
        byte[] payload = Enumerable.Range(0, 150_000).Select(i => (byte)i).ToArray();
        using var client = new HttpClient(new BinaryResponseHandler(payload));
        await using var store = new HttpZarrStore($"https://example.test/progress-{Guid.NewGuid():N}", client);
        var progress = new ProgressCollector();

        byte[]? result = await store.ReadWithProgressAsync("c/0", progress);

        Assert.Equal(payload, result);
        Assert.True(progress.Updates.Count >= 3);
        Assert.Equal(payload.Length, progress.Updates[^1].BytesReceived);
        Assert.Equal(payload.Length, progress.Updates[^1].TotalBytes);
    }

    [Fact]
    public async Task ReadRangeAsync_ReturnsOnlyRequestedObjectBytes()
    {
        using var client = new HttpClient(new RangeResponseHandler());
        await using var store = new HttpZarrStore($"https://example.test/range-{Guid.NewGuid():N}", client);

        byte[]? data = await store.ReadRangeAsync("c/0", offset: 3, length: 4);

        Assert.Equal<byte>([3, 4, 5, 6], Assert.IsType<byte[]>(data));
    }

    [Fact]
    public async Task RangeReads_HandleServersThatIgnoreRangeHeaders()
    {
        using var client = new HttpClient(new BinaryResponseHandler([0, 1, 2, 3, 4, 5]));
        await using var store = new HttpZarrStore($"https://example.test/no-range-{Guid.NewGuid():N}", client);

        byte[]? range = await store.ReadRangeAsync("c/0", 2, 2);
        Assert.Equal<byte>([2, 3], Assert.IsType<byte[]>(range));
        var suffix = await store.ReadSuffixAsync("c/0", 3);
        Assert.NotNull(suffix);
        Assert.Equal(6, suffix.Value.TotalLength);
        Assert.Equal<byte>([3, 4, 5], suffix.Value.Bytes);
    }

    [Fact]
    public async Task PrefetchAsync_WarmsChunkCache()
    {
        var handler = new BinaryResponseHandler([7, 8]);
        using var client = new HttpClient(handler);
        await using var store = new HttpZarrStore($"https://example.test/prefetch-{Guid.NewGuid():N}", client);

        await store.PrefetchAsync(["c/0", "c/1", "c/0"]);
        Assert.Equal(2, handler.RequestCount);
        byte[]? cached = await store.ReadAsync("c/0");
        Assert.Equal<byte>([7, 8], Assert.IsType<byte[]>(cached));
        Assert.Equal(2, handler.RequestCount);
    }

    [Fact]
    public async Task DiskCache_ReloadsEvictedChunkWithoutAnotherRequest()
    {
        using var workspace = new TestWorkspace();
        byte[] payload = new byte[9 * 1024 * 1024];
        payload[0] = 42;
        var handler = new BinaryResponseHandler(payload);
        using var client = new HttpClient(handler);
        var options = new HttpZarrStoreOptions { DiskCacheDirectory = workspace.Path };
        await using var store = new HttpZarrStore($"https://example.test/disk-{Guid.NewGuid():N}", client, options);

        await store.ReadAsync("c/0");
        await store.ReadAsync("c/1");
        Assert.Equal(2, handler.RequestCount);
        byte[]? restored = await store.ReadAsync("c/0");

        Assert.Equal(2, handler.RequestCount);
        Assert.Equal(42, Assert.IsType<byte[]>(restored)[0]);
    }

    [Fact]
    public async Task InvalidateKey_FetchesChangedChunkAgain()
    {
        using var workspace = new TestWorkspace();
        var handler = new MutableResponseHandler();
        using var client = new HttpClient(handler);
        var options = new HttpZarrStoreOptions { DiskCacheDirectory = workspace.Path };
        await using var store = new HttpZarrStore($"https://example.test/live-{Guid.NewGuid():N}", client, options);

        byte[]? first = await store.ReadAsync("c/0");
        handler.Value = 12;
        store.InvalidateKey("c/0");
        byte[]? second = await store.ReadAsync("c/0");

        Assert.Equal(1, Assert.IsType<byte[]>(first)[0]);
        Assert.Equal(12, Assert.IsType<byte[]>(second)[0]);
        Assert.Equal(2, handler.RequestCount);
    }

    [Fact]
    public async Task ShardedArray_UsesSuffixAndInnerChunkRanges()
    {
        var index = new byte[32];
        BinaryPrimitives.WriteUInt64LittleEndian(index.AsSpan(0), 0);
        BinaryPrimitives.WriteUInt64LittleEndian(index.AsSpan(8), 1000);
        BinaryPrimitives.WriteUInt64LittleEndian(index.AsSpan(16), 1000);
        BinaryPrimitives.WriteUInt64LittleEndian(index.AsSpan(24), 1000);
        byte[] shard = [.. Enumerable.Repeat((byte)1, 1000), .. Enumerable.Repeat((byte)2, 1000), .. index];
        var handler = new ShardedResponseHandler(shard);
        using var client = new HttpClient(handler);
        await using var store = new HttpZarrStore($"https://example.test/sharded-{Guid.NewGuid():N}", client);
        var root = await ZarrGroup.OpenRootAsync(store);
        var array = await root.OpenArrayAsync("volume");

        byte[] data = await array.ReadRegionAsync([0], [1000]);

        Assert.All(data, value => Assert.Equal(1, value));
        Assert.Equal(1032, handler.ShardBytesServed);
    }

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

    private sealed class TransientResponseHandler : HttpMessageHandler
    {
        public int RequestCount { get; private set; }

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            RequestCount++;
            return Task.FromResult(RequestCount == 1
                ? new HttpResponseMessage(HttpStatusCode.ServiceUnavailable)
                : new HttpResponseMessage(HttpStatusCode.OK)
                {
                    Content = new ByteArrayContent([1, 2, 3])
                });
        }
    }

    private sealed class BinaryResponseHandler(byte[] payload) : HttpMessageHandler
    {
        private int _requestCount;
        public int RequestCount => Volatile.Read(ref _requestCount);
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref _requestCount);
            return Task.FromResult(new HttpResponseMessage(HttpStatusCode.OK)
            {
                Content = new ByteArrayContent(payload)
            });
        }
    }

    private sealed class ProgressCollector : IProgress<HttpDownloadProgress>
    {
        public List<HttpDownloadProgress> Updates { get; } = [];
        public void Report(HttpDownloadProgress value) => Updates.Add(value);
    }

    private sealed class MutableResponseHandler : HttpMessageHandler
    {
        public byte Value { get; set; } = 1;
        public int RequestCount { get; private set; }
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            RequestCount++;
            return Task.FromResult(new HttpResponseMessage(HttpStatusCode.OK)
            {
                Content = new ByteArrayContent([Value])
            });
        }
    }

    private sealed class RangeResponseHandler : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            Assert.Equal(3, request.Headers.Range?.Ranges.Single().From);
            Assert.Equal(6, request.Headers.Range?.Ranges.Single().To);
            var content = new ByteArrayContent([3, 4, 5, 6]);
            content.Headers.ContentRange = new System.Net.Http.Headers.ContentRangeHeaderValue(3, 6, 10);
            return Task.FromResult(new HttpResponseMessage(HttpStatusCode.PartialContent) { Content = content });
        }
    }

    private sealed class ShardedResponseHandler(byte[] shard) : HttpMessageHandler
    {
        private int _shardBytesServed;
        public int ShardBytesServed => Volatile.Read(ref _shardBytesServed);

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            string key = string.Concat(request.RequestUri!.Segments.Skip(2));
            if (request.Method == HttpMethod.Head)
                return Task.FromResult(new HttpResponseMessage(key is "zarr.json" or "volume/zarr.json"
                    ? HttpStatusCode.OK : HttpStatusCode.NotFound));
            string? json = key switch
            {
                "zarr.json" => """{"zarr_format":3,"node_type":"group"}""",
                "volume/zarr.json" => """
                    {"zarr_format":3,"node_type":"array","shape":[2000],"data_type":"uint8","fill_value":0,
                     "chunk_grid":{"name":"regular","configuration":{"chunk_shape":[2000]}},
                     "chunk_key_encoding":{"name":"default","configuration":{"separator":"/"}},
                     "codecs":[{"name":"sharding_indexed","configuration":{"chunk_shape":[1000],
                       "codecs":[{"name":"bytes","configuration":{"endian":"little"}}],
                       "index_codecs":[{"name":"bytes","configuration":{"endian":"little"}}],
                       "index_location":"end"}}]}
                    """,
                _ => null
            };
            if (json is not null)
                return Task.FromResult(new HttpResponseMessage(HttpStatusCode.OK)
                {
                    Content = new StringContent(json, Encoding.UTF8, "application/json")
                });
            if (key != "volume/c/0")
                return Task.FromResult(new HttpResponseMessage(HttpStatusCode.NotFound));
            var range = Assert.Single(request.Headers.Range!.Ranges);
            long start = range.From ?? shard.Length - range.To!.Value;
            long end = range.From is null ? shard.Length - 1 : range.To!.Value;
            byte[] data = shard.AsSpan((int)start, checked((int)(end - start + 1))).ToArray();
            Interlocked.Add(ref _shardBytesServed, data.Length);
            var content = new ByteArrayContent(data);
            content.Headers.ContentRange = new System.Net.Http.Headers.ContentRangeHeaderValue(start, end, shard.Length);
            return Task.FromResult(new HttpResponseMessage(HttpStatusCode.PartialContent) { Content = content });
        }
    }
}
