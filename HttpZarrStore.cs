using System.Collections.Concurrent;
using System.Net;
using System.Net.WebSockets;
using System.Runtime.CompilerServices;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;

namespace ZarrNET.Core.Zarr.Store;

/// <summary>Progress of a raw HTTP object download, including transfer-encoded bytes after decompression.</summary>
public readonly record struct HttpDownloadProgress(string Key, long BytesReceived, long? TotalBytes);

/// <summary>Optional HTTP transfer and cache settings. Defaults preserve existing behavior.</summary>
public sealed class HttpZarrStoreOptions
{
    /// <summary>Directory for a persistent cache of raw chunk objects. Metadata stays in the in-memory cache.</summary>
    public string? DiskCacheDirectory { get; init; }
    /// <summary>Prefer HTTP/2 connections when the origin or CDN supports them.</summary>
    public bool PreferHttp2 { get; init; }
    /// <summary>Request gzip, deflate, or Brotli transfer encoding with the default HttpClient.</summary>
    public bool EnableTransferCompression { get; init; }
}

/// <summary>
/// IZarrStore implementation for reading Zarr datasets over HTTP/HTTPS.
/// Supports public S3 buckets, Azure Blob Storage, Google Cloud Storage,
/// and any HTTP server serving Zarr files.
///
/// Caching strategy:
///   - Metadata files (.zarray, .zattrs, .zgroup, zarr.json) are cached in a
///     static ConcurrentDictionary keyed by full URL, shared across all store
///     instances targeting the same base URL. This eliminates redundant HEAD
///     and GET requests when callers create short-lived store instances per
///     tile (e.g. BioImage.OpenURL reopening the dataset on each pan).
///   - Chunk data is cached in a static ChunkLruCache (per base URL) with a
///     16 MB LRU budget, so panning back over previously-visible tiles hits
///     RAM instead of the network.
///   - Existence probes (HEAD results) are cached statically so that the
///     v3-then-v2 probing in ZarrGroup.OpenArrayAsync/OpenRootAsync does
///     not repeat on every open.
///
/// Note: Listing is limited - requires consolidated metadata (.zmetadata)
/// or works only with explicit path navigation.
/// </summary>
public sealed class HttpZarrStore : IZarrStore, IRangeReadableZarrStore
{
    private HttpClient _httpClient;
    private readonly string _baseUrl;
    private readonly bool _ownsHttpClient;
    private readonly string? _diskCacheDirectory;
    private Task<IReadOnlyList<string>?>? _consolidatedKeysTask;
    private bool _disposed;

    /// <summary>
    /// Default maximum concurrent connections per server. Higher values
    /// allow Parallel.ForEachAsync in ZarrArray to actually achieve
    /// parallel HTTP fetches rather than queuing behind 2 connections.
    /// </summary>
    public const int DefaultMaxConnectionsPerServer = 48;

    // =====================================================================
    // Static shared caches — keyed by normalised base URL
    // =====================================================================
    //
    // When an external library (e.g. BioLib's BioImage.OpenURL) creates a
    // new OmeZarrReader → HttpZarrStore per tile request, instance-level
    // caches are useless because they die with each store instance. Static
    // caches keyed by base URL let every store that points at the same
    // dataset share a single pool of already-fetched metadata and chunks.

    /// <summary>
    /// Metadata cache shared across all HttpZarrStore instances.
    /// Key = "baseUrl | storeRelativeKey", value = file bytes (null for 404).
    /// Metadata files are small and rarely change, so they live here forever
    /// (bounded only by the number of distinct arrays opened).
    /// </summary>
    private static readonly ConcurrentDictionary<string, byte[]?> s_metadataCache = new();

    /// <summary>
    /// Chunk data caches, one per base URL. Each is a 16 MB LRU cache.
    /// Using ConcurrentDictionary to lazily create one cache per dataset.
    /// </summary>
    private static readonly ConcurrentDictionary<string, ChunkLruCache> s_chunkCaches = new();

    /// <summary>
    /// Existence-probe cache shared across all instances.
    /// Key = "baseUrl | storeRelativeKey", value = true (exists) / false (404).
    /// Only metadata keys are cached here so we do not accumulate one entry
    /// per chunk path while panning across large datasets.
    /// </summary>
    private static readonly ConcurrentDictionary<string, bool> s_existsCache = new();

    public string BaseUrl => _baseUrl;

    // =====================================================================
    // Construction
    // =====================================================================

    /// <summary>
    /// Creates an HTTP Zarr store with a new HttpClient configured for
    /// high-throughput parallel chunk fetching.
    /// The HttpClient will be disposed when the store is disposed.
    /// </summary>
    public HttpZarrStore(string baseUrl)
        : this(baseUrl, new HttpZarrStoreOptions())
    {
    }

    /// <summary>Creates a store with opt-in disk caching, HTTP/2, or transfer compression.</summary>
    public HttpZarrStore(string baseUrl, HttpZarrStoreOptions options)
        : this(baseUrl, CreateDefaultHttpClient(options), options, ownsHttpClient: true, defaultClient: true)
    {
    }

    /// <summary>
    /// Creates an HTTP Zarr store with a provided HttpClient.
    /// The caller is responsible for disposing the HttpClient.
    ///
    /// For best performance with parallel chunk reads, configure the
    /// underlying SocketsHttpHandler with MaxConnectionsPerServer >= 32.
    /// </summary>
    public HttpZarrStore(string baseUrl, HttpClient httpClient, bool ownsHttpClient = false)
        : this(baseUrl, httpClient, new HttpZarrStoreOptions(), ownsHttpClient)
    {
    }

    /// <summary>Creates a store with a caller-provided HttpClient and optional cache settings.</summary>
    public HttpZarrStore(string baseUrl, HttpClient httpClient, HttpZarrStoreOptions options, bool ownsHttpClient = false)
        : this(baseUrl, httpClient, options, ownsHttpClient, defaultClient: false)
    {
    }

    private HttpZarrStore(string baseUrl, HttpClient httpClient, HttpZarrStoreOptions options,
        bool ownsHttpClient, bool defaultClient)
    {
        ArgumentNullException.ThrowIfNull(httpClient);
        ArgumentNullException.ThrowIfNull(options);
        if (options.EnableTransferCompression && !defaultClient)
            throw new ArgumentException("Configure automatic decompression on the supplied HttpClient handler.", nameof(options));
        _baseUrl = baseUrl.TrimEnd('/');
        _httpClient = httpClient;
        _ownsHttpClient = ownsHttpClient;
        _diskCacheDirectory = options.DiskCacheDirectory is null
            ? null : Path.GetFullPath(options.DiskCacheDirectory);
        if (_diskCacheDirectory is not null) Directory.CreateDirectory(_diskCacheDirectory);
        if (options.PreferHttp2)
        {
            _httpClient.DefaultRequestVersion = HttpVersion.Version20;
            _httpClient.DefaultVersionPolicy = HttpVersionPolicy.RequestVersionOrLower;
        }

        // Set reasonable defaults if not already configured
        if (_httpClient.Timeout == TimeSpan.FromSeconds(100))  // Default HttpClient timeout
            _httpClient.Timeout = TimeSpan.FromSeconds(300);  // 5 minutes for large chunks
    }

    /// <summary>
    /// Creates an HttpClient with a SocketsHttpHandler configured for
    /// high-throughput parallel chunk fetching from object stores.
    /// </summary>
    private static HttpClient CreateDefaultHttpClient(HttpZarrStoreOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        var handler = new SocketsHttpHandler
        {
            MaxConnectionsPerServer = DefaultMaxConnectionsPerServer,
            PooledConnectionLifetime = TimeSpan.FromMinutes(10),
            EnableMultipleHttp2Connections = true,
            AutomaticDecompression = options.EnableTransferCompression
                ? DecompressionMethods.GZip | DecompressionMethods.Deflate | DecompressionMethods.Brotli
                : DecompressionMethods.None,
        };

        return new HttpClient(handler);
    }

    // =====================================================================
    // IZarrStore — ReadAsync
    // =====================================================================

    /// <summary>Maximum number of retry attempts for transient HTTP errors.</summary>
    private const int MaxRetries = 3;

    private static bool IsTransient(HttpStatusCode status) =>
        status is HttpStatusCode.RequestTimeout or HttpStatusCode.TooManyRequests or
            HttpStatusCode.InternalServerError or HttpStatusCode.BadGateway or
            HttpStatusCode.ServiceUnavailable or HttpStatusCode.GatewayTimeout;

    private static Task BackoffAsync(int attempt, CancellationToken ct) =>
        Task.Delay(TimeSpan.FromMilliseconds(200 * (1 << attempt)), ct);

    public async Task<Stream?> OpenReadAsync(string key, CancellationToken ct = default)
    {
        ThrowIfDisposed();
        IZarrStore.ValidateReadKey(key);
        for (int attempt = 0; ; attempt++)
        {
            try
            {
                return await _httpClient.GetStreamAsync(BuildUrl(key), ct).ConfigureAwait(false);
            }
            catch (HttpRequestException ex) when (ex.StatusCode == HttpStatusCode.NotFound)
            {
                return null;
            }
            catch (HttpRequestException ex) when (attempt < MaxRetries - 1 &&
                (ex.StatusCode is null || IsTransient(ex.StatusCode.Value))) { }
            catch (TaskCanceledException) when (!ct.IsCancellationRequested && attempt < MaxRetries - 1) { }
            await BackoffAsync(attempt, ct).ConfigureAwait(false);
        }
    }

    public Task<byte[]?> ReadAsync(string key, CancellationToken ct = default)
        => ReadCoreAsync(key, progress: null, ct);

    /// <summary>Reads an object and reports incremental download progress. Cached objects report one completed update.</summary>
    public Task<byte[]?> ReadWithProgressAsync(
        string key, IProgress<HttpDownloadProgress> progress, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(progress);
        return ReadCoreAsync(key, progress, ct);
    }

    private async Task<byte[]?> ReadCoreAsync(
        string key, IProgress<HttpDownloadProgress>? progress, CancellationToken ct)
    {
        ThrowIfDisposed();
        IZarrStore.ValidateReadKey(key);

        var cacheKey = BuildCacheKey(key);
        bool metadata = IsMetadataKey(key);

        // Fast path — metadata cache (small files, kept forever)
        if (metadata && s_metadataCache.TryGetValue(cacheKey, out var cachedMeta))
        {
            if (cachedMeta is not null) progress?.Report(new(key, cachedMeta.Length, cachedMeta.Length));
            return cachedMeta;
        }

        // Fast path — chunk cache (large files, LRU-evicted)
        if (!metadata)
        {
            var cachedChunk = GetChunkCache().TryGet(key);
            if (cachedChunk is not null)
            {
                progress?.Report(new(key, cachedChunk.Length, cachedChunk.Length));
                return cachedChunk;
            }
            var diskChunk = await TryReadDiskCacheAsync(key, ct).ConfigureAwait(false);
            if (diskChunk is not null)
            {
                GetChunkCache().Set(key, diskChunk);
                progress?.Report(new(key, diskChunk.Length, diskChunk.Length));
                return diskChunk;
            }
        }

        var url = BuildUrl(key);

        for (int attempt = 0; attempt < MaxRetries; attempt++)
        {
            try
            {
                using var response = await _httpClient.GetAsync(url, HttpCompletionOption.ResponseHeadersRead, ct)
                    .ConfigureAwait(false);
                if (IsTransient(response.StatusCode) && attempt < MaxRetries - 1)
                {
                    await BackoffAsync(attempt, ct).ConfigureAwait(false);
                    continue;
                }
                if (response.StatusCode == HttpStatusCode.NotFound)
                {
                    if (metadata)
                    {
                        s_metadataCache[cacheKey] = null;
                        s_existsCache[cacheKey] = false;
                    }
                    return null;
                }

                response.EnsureSuccessStatusCode();
                await using var stream = await response.Content.ReadAsStreamAsync(ct).ConfigureAwait(false);
                long? total = response.Content.Headers.ContentLength;
                using var buffer = total is > 0 and <= int.MaxValue
                    ? new MemoryStream((int)total.Value) : new MemoryStream();
                var block = new byte[64 * 1024];
                int count;
                while ((count = await stream.ReadAsync(block, ct).ConfigureAwait(false)) != 0)
                {
                    await buffer.WriteAsync(block.AsMemory(0, count), ct).ConfigureAwait(false);
                    progress?.Report(new(key, buffer.Length, total));
                }
                var data = buffer.ToArray();
                if (data.Length == 0) progress?.Report(new(key, 0, total));
                if (metadata)
                {
                    s_existsCache[cacheKey] = true;
                    s_metadataCache[cacheKey] = data;
                }
                else
                {
                    GetChunkCache().Set(key, data);
                    await StoreDiskCacheAsync(key, data, ct).ConfigureAwait(false);
                }
                return data;
            }
            catch (HttpRequestException ex) when (attempt < MaxRetries - 1 &&
                (ex.StatusCode is null || IsTransient(ex.StatusCode.Value))) { }
            catch (TaskCanceledException) when (!ct.IsCancellationRequested && attempt < MaxRetries - 1) { }
            catch (IOException) when (attempt < MaxRetries - 1 && !ct.IsCancellationRequested) { }
            await BackoffAsync(attempt, ct).ConfigureAwait(false);
        }
        throw new InvalidOperationException("HTTP retry loop exited unexpectedly.");
    }

    /// <summary>
    /// Reads an exact byte range from a raw store object. A server that ignores
    /// Range is supported by slicing its full response. Compressed Zarr chunks
    /// still require a complete frame before codec decoding.
    /// </summary>
    public async Task<byte[]?> ReadRangeAsync(string key, long offset, int length, CancellationToken ct = default)
    {
        ThrowIfDisposed();
        IZarrStore.ValidateReadKey(key);
        if (offset < 0) throw new ArgumentOutOfRangeException(nameof(offset));
        if (length <= 0) throw new ArgumentOutOfRangeException(nameof(length));
        long last = checked(offset + length - 1L);
        var cached = IsMetadataKey(key)
            ? (s_metadataCache.TryGetValue(BuildCacheKey(key), out var metadata) ? metadata : null)
            : GetChunkCache().TryGet(key);
        if (cached is not null)
        {
            if (last >= cached.Length) throw new EndOfStreamException("The requested HTTP range exceeds the object length.");
            return cached.AsSpan(checked((int)offset), length).ToArray();
        }

        for (int attempt = 0; attempt < MaxRetries; attempt++)
        {
            using var request = new HttpRequestMessage(HttpMethod.Get, BuildUrl(key));
            request.Headers.Range = new System.Net.Http.Headers.RangeHeaderValue(offset, last);
            request.Headers.AcceptEncoding.ParseAdd("identity");
            try
            {
                using var response = await _httpClient.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, ct)
                    .ConfigureAwait(false);
                if (IsTransient(response.StatusCode) && attempt < MaxRetries - 1)
                {
                    await BackoffAsync(attempt, ct).ConfigureAwait(false);
                    continue;
                }
                if (response.StatusCode == HttpStatusCode.NotFound) return null;
                if (response.StatusCode == HttpStatusCode.RequestedRangeNotSatisfiable)
                    throw new EndOfStreamException("The requested HTTP range exceeds the object length.");
                response.EnsureSuccessStatusCode();
                byte[] data = await response.Content.ReadAsByteArrayAsync(ct).ConfigureAwait(false);
                if (response.StatusCode == HttpStatusCode.PartialContent)
                {
                    var range = response.Content.Headers.ContentRange;
                    if (range?.From != offset || range.To != last || data.Length != length)
                        throw new InvalidDataException("The HTTP server returned an unexpected byte range.");
                    return data;
                }
                if (last >= data.Length)
                    throw new EndOfStreamException("The requested HTTP range exceeds the object length.");
                return data.AsSpan(checked((int)offset), length).ToArray();
            }
            catch (HttpRequestException ex) when (attempt < MaxRetries - 1 &&
                (ex.StatusCode is null || IsTransient(ex.StatusCode.Value))) { }
            catch (TaskCanceledException) when (!ct.IsCancellationRequested && attempt < MaxRetries - 1) { }
            await BackoffAsync(attempt, ct).ConfigureAwait(false);
        }
        throw new InvalidOperationException("HTTP retry loop exited unexpectedly.");
    }

    /// <summary>Reads bytes from the end of a raw object, including its total length.</summary>
    public async Task<ZarrStoreSuffix?> ReadSuffixAsync(string key, int length, CancellationToken ct = default)
    {
        ThrowIfDisposed();
        IZarrStore.ValidateReadKey(key);
        if (length <= 0) throw new ArgumentOutOfRangeException(nameof(length));
        for (int attempt = 0; attempt < MaxRetries; attempt++)
        {
            using var request = new HttpRequestMessage(HttpMethod.Get, BuildUrl(key));
            request.Headers.Range = new System.Net.Http.Headers.RangeHeaderValue(null, length);
            request.Headers.AcceptEncoding.ParseAdd("identity");
            try
            {
                using var response = await _httpClient.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, ct)
                    .ConfigureAwait(false);
                if (IsTransient(response.StatusCode) && attempt < MaxRetries - 1)
                {
                    await BackoffAsync(attempt, ct).ConfigureAwait(false);
                    continue;
                }
                if (response.StatusCode == HttpStatusCode.NotFound) return null;
                response.EnsureSuccessStatusCode();
                byte[] data = await response.Content.ReadAsByteArrayAsync(ct).ConfigureAwait(false);
                if (response.StatusCode == HttpStatusCode.PartialContent)
                {
                    var range = response.Content.Headers.ContentRange;
                    if (range?.Length is not { } total || total < length ||
                        range.From != total - length || range.To != total - 1 || data.Length != length)
                        throw new InvalidDataException("The HTTP server returned an unexpected suffix range.");
                    return new ZarrStoreSuffix(data, total);
                }
                if (data.Length < length)
                    throw new InvalidDataException("The HTTP object is shorter than the requested suffix.");
                return new ZarrStoreSuffix(data[^length..], data.Length);
            }
            catch (HttpRequestException ex) when (attempt < MaxRetries - 1 &&
                (ex.StatusCode is null || IsTransient(ex.StatusCode.Value))) { }
            catch (TaskCanceledException) when (!ct.IsCancellationRequested && attempt < MaxRetries - 1) { }
            await BackoffAsync(attempt, ct).ConfigureAwait(false);
        }
        throw new InvalidOperationException("HTTP retry loop exited unexpectedly.");
    }

    /// <summary>Fetches known upcoming keys into the memory and optional disk cache.</summary>
    public async Task PrefetchAsync(IEnumerable<string> keys, int maxParallelRequests = 4,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(keys);
        if (maxParallelRequests < 1) throw new ArgumentOutOfRangeException(nameof(maxParallelRequests));
        var options = new ParallelOptions { MaxDegreeOfParallelism = maxParallelRequests, CancellationToken = ct };
        await Parallel.ForEachAsync(keys.Distinct(StringComparer.Ordinal), options, async (key, token) =>
        {
            await ReadAsync(key, token).ConfigureAwait(false);
        }).ConfigureAwait(false);
    }

    /// <summary>Invalidates a changed key so the next read fetches fresh bytes.</summary>
    public void InvalidateKey(string key)
    {
        IZarrStore.ValidateReadKey(key);
        if (key is ".zmetadata" or "zarr.json") _consolidatedKeysTask = null;
        string cacheKey = BuildCacheKey(key);
        s_metadataCache.TryRemove(cacheKey, out _);
        s_existsCache.TryRemove(cacheKey, out _);
        if (s_chunkCaches.TryGetValue(_baseUrl, out var chunks)) chunks.Remove(key);
        string? path = DiskCachePath(key);
        if (path is not null && File.Exists(path)) File.Delete(path);
    }

    /// <summary>
    /// Watches a WebSocket notification stream whose text messages are JSON
    /// objects of the form {"key":"relative/store/key"}. Each message invalidates
    /// that key; callers can then re-read it over HTTP. The endpoint and any
    /// authentication headers are supplied by the caller.
    /// </summary>
    public async IAsyncEnumerable<string> WatchChangesAsync(
        Uri endpoint,
        Action<ClientWebSocketOptions>? configure = null,
        [EnumeratorCancellation] CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(endpoint);
        if (endpoint.Scheme is not ("ws" or "wss"))
            throw new ArgumentException("Use a ws:// or wss:// endpoint.", nameof(endpoint));
        using var socket = new ClientWebSocket();
        configure?.Invoke(socket.Options);
        await socket.ConnectAsync(endpoint, ct).ConfigureAwait(false);
        var block = new byte[4096];
        using var message = new MemoryStream();
        while (true)
        {
            ct.ThrowIfCancellationRequested();
            var received = await socket.ReceiveAsync(block.AsMemory(), ct).ConfigureAwait(false);
            if (received.MessageType == WebSocketMessageType.Close) yield break;
            if (received.MessageType != WebSocketMessageType.Text)
                throw new InvalidDataException("WebSocket Zarr change notifications must be text JSON.");
            message.Write(block, 0, received.Count);
            if (message.Length > 64 * 1024)
                throw new InvalidDataException("WebSocket Zarr change notification is too large.");
            if (!received.EndOfMessage) continue;
            using var json = JsonDocument.Parse(message.ToArray());
            if (!json.RootElement.TryGetProperty("key", out var keyElement) ||
                keyElement.ValueKind != JsonValueKind.String || keyElement.GetString() is not { } key)
                throw new InvalidDataException("WebSocket Zarr change notification is missing 'key'.");
            InvalidateKey(key);
            message.SetLength(0);
            yield return key;
        }
    }

    // =====================================================================
    // IZarrStore — ExistsAsync
    // =====================================================================

    public async Task<bool> ExistsAsync(string key, CancellationToken ct = default)
    {
        ThrowIfDisposed();

        var cacheKey = BuildCacheKey(key);

        // Check the shared existence cache first, but only for metadata keys.
        if (IsMetadataKey(key) && s_existsCache.TryGetValue(cacheKey, out var exists))
            return exists;

        // A previous ReadAsync may have populated the metadata cache without
        // an explicit ExistsAsync call. Derive existence from that.
        if (IsMetadataKey(key) && s_metadataCache.TryGetValue(cacheKey, out var cachedMeta))
        {
            var result = cachedMeta is not null;
            s_existsCache[cacheKey] = result;
            return result;
        }

        // A previous ReadAsync may have cached chunk data
        if (!IsMetadataKey(key) && GetChunkCache().TryGet(key) is not null)
        {
            return true;
        }

        var url = BuildUrl(key);

        try
        {
            // Try HEAD first — fast and lightweight
            using var headRequest = new HttpRequestMessage(HttpMethod.Head, url);
            using var headResponse = await _httpClient.SendAsync(headRequest, ct).ConfigureAwait(false);

            if (headResponse.IsSuccessStatusCode)
            {
                if (IsMetadataKey(key))
                    s_existsCache[cacheKey] = true;
                return true;
            }

            if (headResponse.StatusCode == HttpStatusCode.NotFound)
            {
                if (IsMetadataKey(key))
                    s_existsCache[cacheKey] = false;
                return false;
            }

            // HEAD returned a non-success, non-404 status (e.g. 403, 405).
            // Some S3/Ceph implementations return 403 Forbidden for HEAD on
            // objects that are publicly readable via GET. Fall back to a GET
            // with a minimal range to confirm existence without downloading
            // the whole object.
            if (IsMetadataKey(key))
            {
                // For small metadata files, just try a full GET and cache the result.
                // This avoids an extra round-trip when ReadAsync is called next.
                var data = await ReadAsync(key, ct).ConfigureAwait(false);
                return data is not null;
            }

            // For non-metadata keys, try a range GET to avoid large downloads.
            using var rangeRequest = new HttpRequestMessage(HttpMethod.Get, url);
            rangeRequest.Headers.Range = new System.Net.Http.Headers.RangeHeaderValue(0, 0);
            using var rangeResponse = await _httpClient.SendAsync(rangeRequest, ct).ConfigureAwait(false);

            var rangeExists = rangeResponse.IsSuccessStatusCode
                || rangeResponse.StatusCode == HttpStatusCode.PartialContent;

            if (IsMetadataKey(key))
                s_existsCache[cacheKey] = rangeExists;
            return rangeExists;
        }
        catch (HttpRequestException ex) when (ex.StatusCode == HttpStatusCode.NotFound)
        {
            if (IsMetadataKey(key))
                s_existsCache[cacheKey] = false;
            return false;
        }
        catch (TaskCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (TaskCanceledException ex)
        {
            throw new TimeoutException(
                $"HTTP request timed out while checking existence of '{key}' at {_baseUrl}", ex);
        }
    }

    // =====================================================================
    // IZarrStore — Write / List / Delete (unchanged)
    // =====================================================================

    public async Task WriteAsync(string key, byte[] data, CancellationToken ct = default)
    {
        await WriteAsync(key, data.AsMemory(), ct).ConfigureAwait(false);
    }

    public Task WriteAsync(string key, ReadOnlyMemory<byte> data, CancellationToken ct = default)
    {
        ThrowIfDisposed();

        throw new NotSupportedException(
            "Writing to HTTP Zarr stores is not supported. " +
            "HTTP stores are read-only. Use LocalFileSystemStore for write operations.");
    }

    public async Task<IReadOnlyList<string>> ListAsync(string prefix = "", CancellationToken ct = default)
    {
        ThrowIfDisposed();
        var keys = await GetConsolidatedKeysAsync(ct).ConfigureAwait(false);
        if (keys is null)
            throw new NotSupportedException(
                "Listing keys in HTTP Zarr stores requires consolidated metadata. " +
                "Neither '.zmetadata' nor inline 'consolidated_metadata' was found.");

        var normalizedPrefix = prefix.Trim('/');
        if (!string.IsNullOrEmpty(normalizedPrefix)) normalizedPrefix += "/";
        return keys.Where(key => key.StartsWith(normalizedPrefix, StringComparison.Ordinal))
            .OrderBy(key => key, StringComparer.Ordinal)
            .ToArray();
    }

    private Task<IReadOnlyList<string>?> GetConsolidatedKeysAsync(CancellationToken ct)
    {
        // A consolidated index describes immutable metadata for the lifetime of
        // a reader. Share the single fetch across repeated directory listings.
        _consolidatedKeysTask ??= LoadConsolidatedKeysAsync(CancellationToken.None);
        return _consolidatedKeysTask.WaitAsync(ct);
    }

    private async Task<IReadOnlyList<string>?> LoadConsolidatedKeysAsync(CancellationToken ct)
    {
        // Zarr v2's standard consolidated metadata lives at the root.
        var v2Metadata = await ReadAsync(".zmetadata", ct).ConfigureAwait(false);
        var v2Keys = ParseConsolidatedKeys(v2Metadata, "metadata");
        if (v2Keys is not null) return v2Keys;

        // Zarr v3 permits inline metadata in the root group zarr.json.
        var rootMetadata = await ReadAsync("zarr.json", ct).ConfigureAwait(false);
        return ParseConsolidatedKeys(rootMetadata, "consolidated_metadata", "metadata");
    }

    private static IReadOnlyList<string>? ParseConsolidatedKeys(byte[]? document, params string[] path)
    {
        if (document is null) return null;
        try
        {
            using var json = JsonDocument.Parse(document);
            var element = json.RootElement;
            foreach (var segment in path)
            {
                if (element.ValueKind != JsonValueKind.Object || !element.TryGetProperty(segment, out element))
                    return null;
            }
            if (element.ValueKind != JsonValueKind.Object) return null;

            return element.EnumerateObject()
                .Select(property => property.Name.TrimStart('/'))
                .Where(IsMetadataKey)
                .Distinct(StringComparer.Ordinal)
                .ToArray();
        }
        catch (JsonException)
        {
            return null;
        }
    }

    public Task DeleteAsync(string key, CancellationToken ct = default)
    {
        ThrowIfDisposed();

        throw new NotSupportedException(
            "Deleting from HTTP Zarr stores is not supported. " +
            "HTTP stores are read-only.");
    }

    // =====================================================================
    // Cache key helpers
    // =====================================================================

    /// <summary>
    /// Builds a globally-unique cache key by combining the base URL with the
    /// store-relative key. This ensures stores pointing at different datasets
    /// don't collide in the shared static caches.
    /// </summary>
    private string BuildCacheKey(string storeRelativeKey)
        => string.Concat(_baseUrl, " | ", storeRelativeKey);

    /// <summary>
    /// Returns the shared chunk LRU cache for this store's base URL.
    /// Creates one on first access (one 16 MB budget per distinct dataset).
    /// </summary>
    private ChunkLruCache GetChunkCache()
        => s_chunkCaches.GetOrAdd(_baseUrl, _ => new ChunkLruCache());

    private string? DiskCachePath(string key)
    {
        if (_diskCacheDirectory is null) return null;
        byte[] hash = SHA256.HashData(Encoding.UTF8.GetBytes(BuildCacheKey(key)));
        return Path.Combine(_diskCacheDirectory, Convert.ToHexString(hash) + ".bin");
    }

    private async Task<byte[]?> TryReadDiskCacheAsync(string key, CancellationToken ct)
    {
        string? path = DiskCachePath(key);
        if (path is null || !File.Exists(path)) return null;
        try { return await File.ReadAllBytesAsync(path, ct).ConfigureAwait(false); }
        catch (FileNotFoundException) { return null; }
    }

    private async Task StoreDiskCacheAsync(string key, byte[] data, CancellationToken ct)
    {
        string? path = DiskCachePath(key);
        if (path is null || File.Exists(path)) return;
        string temporary = path + "." + Guid.NewGuid().ToString("N") + ".tmp";
        try
        {
            await File.WriteAllBytesAsync(temporary, data, ct).ConfigureAwait(false);
            File.Move(temporary, path, overwrite: true);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            // An optional cache cannot turn a successful network read into a failure.
        }
        finally
        {
            try { if (File.Exists(temporary)) File.Delete(temporary); }
            catch (IOException) { }
        }
    }

    // =====================================================================
    // URL / key helpers
    // =====================================================================

    private string BuildUrl(string key)
    {
        // URL-encode the key components to handle special characters
        var parts = key.Split('/');
        var encodedParts = parts.Select(Uri.EscapeDataString);
        var encodedKey = string.Join("/", encodedParts);

        return $"{_baseUrl}/{encodedKey}";
    }

    private static bool IsMetadataKey(string key)
    {
        return key.EndsWith("zarr.json", StringComparison.OrdinalIgnoreCase)
            || key.EndsWith(".zarray", StringComparison.OrdinalIgnoreCase)
            || key.EndsWith(".zgroup", StringComparison.OrdinalIgnoreCase)
            || key.EndsWith(".zattrs", StringComparison.OrdinalIgnoreCase)
            || key.EndsWith(".zmetadata", StringComparison.OrdinalIgnoreCase);
    }

    // =====================================================================
    // Disposal
    // =====================================================================

    public ValueTask DisposeAsync()
    {
        if (_disposed)
            return ValueTask.CompletedTask;

        _disposed = true;

        if (_ownsHttpClient)
            _httpClient?.Dispose();

        // Static caches are intentionally NOT cleared on dispose — they
        // outlive individual store instances so the next store that opens
        // the same URL benefits from already-fetched data.

        return ValueTask.CompletedTask;
    }

    private void ThrowIfDisposed()
    {
        if (_disposed)
            throw new ObjectDisposedException(nameof(HttpZarrStore));
    }
}
