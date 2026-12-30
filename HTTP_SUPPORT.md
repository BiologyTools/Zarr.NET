# HTTP/Remote Storage Support - Implementation Summary

## What Was Added

HTTP/HTTPS remote storage support for reading OME-Zarr datasets from cloud storage and web servers.

### New Files

1. **HttpZarrStore.cs** - IZarrStore implementation for HTTP/HTTPS access
   - Uses standard HttpClient for GET requests
   - Metadata caching to reduce network requests
   - Configurable timeouts and authentication
   - 404 handling (returns null for missing keys)

### Modified Files

1. **OmeZarrReader.cs** - Auto-detects URLs and creates appropriate store
   - `OpenAsync(pathOrUrl)` now accepts both file paths and URLs
   - `OpenAsync(IZarrStore)` overload for custom stores

2. **ZarrGroup.cs** - Uses consolidated metadata for HTTP child discovery
   - Without consolidated metadata, callers use explicit path navigation

3. **README.md** - Updated documentation
   - Added remote access examples
   - Updated features, limitations, and roadmap

### Usage

```csharp
// Automatic detection - works with URLs or file paths
await using var reader = await OmeZarrReader.OpenAsync("https://example.com/data.zarr");

// Custom HttpClient configuration
var httpClient = new HttpClient();
httpClient.DefaultRequestHeaders.Add("Authorization", "Bearer TOKEN");
var store = new HttpZarrStore("https://example.com/data.zarr", httpClient);
await using var reader = await OmeZarrReader.OpenAsync(store);

// Everything else works identically to local files
var image = reader.AsMultiscaleImage();
var plane = await level.ReadPlaneAsync(t: 0, c: 0, z: 0);
```

## Supported Remote Storage

✅ **HTTP/HTTPS** - Any web server serving Zarr files  
✅ **Amazon S3** - Native SDK credentials, public buckets, or presigned URLs
✅ **Azure Blob Storage** - Public containers or SAS URLs  
✅ **Google Cloud Storage** - Public buckets  
✅ **IDR** - Image Data Resource (https://idr.openmicroscopy.org/)  

## How It Works

### Store Detection
`OmeZarrReader.OpenAsync()` checks if the path is a URL:
- `http://` or `https://` → creates HttpZarrStore
- `file://` → creates LocalFileSystemStore
- Everything else → assumes local path, creates LocalFileSystemStore

### HTTP Requests
- **Read** - GET request, returns null on 404
- **Exists** - HEAD request for efficiency
- **List** - Available when the store provides v2 `.zmetadata` or v3 inline consolidated metadata
  - HTTP itself has no standard directory listing, so stores without consolidated metadata still throw `NotSupportedException`
- **Write/Delete** - Not supported (read-only)

### Metadata Caching
HttpZarrStore caches metadata files (.zarray, .zattrs, zarr.json) to avoid repeated requests:
- First access fetches and caches
- Subsequent accesses use cache
- Reduces network overhead significantly

### Performance Considerations

**Good:**
- Low-resolution levels load quickly
- Small ROIs are efficient
- Metadata cached after first access

**Less Efficient:**
- Large full-resolution reads over network
- Non-chunk-aligned ROIs (multiple HTTP requests)
- Parallel chunk downloads are bounded by `ZarrArray.MaxParallelChunks` (default 2)

**Best Practices:**
1. Use lower resolution levels for preview/navigation
2. Read chunk-aligned regions when possible
3. Cache frequently accessed data locally
4. Use custom HttpClient with appropriate timeouts

## Examples Provided

**HttpExamples.cs** contains 12 real-world scenarios:

1. Read from public HTTP URL
2. Read from S3 public bucket
3. Read from Azure Blob Storage
4. Read from Google Cloud Storage
5. Custom HttpClient configuration (auth, timeouts)
6. IDR public datasets
7. Progressive loading (low res → high res)
8. Download and cache locally
9. Compare local vs remote performance
10. Handle network errors gracefully
11. Mixed local and remote
12. Real-world: Find brightest region in IDR dataset

## Testing

Test with real public datasets:

```csharp
// IDR dataset (always available)
var url = "https://uk1s3.embassy.ebi.ac.uk/idr/zarr/v0.4/idr0062A/6001240.zarr";
await using var reader = await OmeZarrReader.OpenAsync(url);

var image = reader.AsMultiscaleImage();
Console.WriteLine($"Loaded remote image: {image.Multiscales[0].Name}");
```

## Limitations

1. **Listing requires consolidated metadata** - `ListChildNamesAsync()` discovers
   children from v2 `.zmetadata` or v3 inline consolidated metadata
   - Without either index, use `HasChildAsync("childName")` and explicit paths

2. **Read-only** - No write support for HTTP stores
   - Write operations throw NotSupportedException
   - Use LocalFileSystemStore for writing

3. **Parallel downloads** - `ZarrArray.ReadRegionAsync` fetches chunks concurrently
   - Pass `maxParallelChunks` to tune request fan-out for a specific read

4. **Range requests** - `ReadRangeAsync` reads raw object byte ranges
   - End-indexed v3 shards fetch the index suffix and requested inner chunk payload
   - Start-indexed shards and standalone compressed chunks still require full-object reads

5. **Authentication** - Requires custom HttpClient setup
   - No built-in OAuth/AWS credentials handling
   - Users must configure HttpClient.DefaultRequestHeaders

## Future Enhancements

### Planned
- [x] Consolidated metadata (`.zmetadata` and v3 inline) support for listing
- [x] Parallel chunk downloading through `ZarrArray.ReadRegionAsync`
- [x] HTTP range requests for end-indexed sharded chunks and raw object ranges
- [x] AWS SDK integration through `S3ZarrStore` (credentials and listing)
- [x] Retry transient HTTP reads with exponential backoff
- [x] Incremental progress reporting with `ReadWithProgressAsync`

### Possible
- [x] Optional disk cache for raw chunk objects
- [x] Prefetch known keys with `PrefetchAsync`
- [x] Optional gzip, deflate, and Brotli transfer decoding with the default client
- [x] Generic CDN transport settings (HTTP/2 preference, connection pooling, prefetch)
- [x] Opt-in WebSocket change notifications and HTTP refresh for live datasets

`HttpZarrStoreOptions` enables the optional disk cache, HTTP/2 preference, and
transfer compression. The disk cache has no automatic expiry; use
`InvalidateKey` when a source object changes. `WatchChangesAsync` accepts a
caller-supplied `ws://` or `wss://` endpoint that sends JSON text messages such
as `{"key":"0/c/0/0"}`. It invalidates that key and yields its name so the caller
can re-read the new bytes over HTTP. This notification format is a library
convention; it requires a server that emits those messages.

```csharp
var options = new HttpZarrStoreOptions
{
    DiskCacheDirectory = @"C:\zarr-cache",
    PreferHttp2 = true,
    EnableTransferCompression = true
};
await using var store = new HttpZarrStore("https://example.com/data.zarr", options);
await store.PrefetchAsync(["0/c/0/0", "0/c/0/1"]);
var progress = new Progress<HttpDownloadProgress>(item =>
    Console.WriteLine($"{item.Key}: {item.BytesReceived} bytes"));
byte[]? chunk = await store.ReadWithProgressAsync("0/c/0/2", progress);
```

## Architecture Notes

The implementation maintains clean separation:

```
OmeZarrReader
    ↓ (detects URL vs path)
HttpZarrStore / S3ZarrStore / LocalFileSystemStore
    ↓ (both implement IZarrStore)
ZarrGroup, ZarrArray
    ↓ (no knowledge of HTTP vs local)
OME-Zarr Nodes
```

`HttpZarrStore` implements the same store API as local and S3 stores. It also
implements the optional `IRangeReadableZarrStore` interface, which lets
`ZarrArray` fetch end-indexed shard payloads without depending on HTTP details.

## Dependencies

No new dependencies required:
- Uses built-in `HttpClient` (.NET runtime)
- No AWS, Azure, or GCP SDKs needed for basic functionality
- Optional: Users can bring their own HttpClient with SDK authentication

## Breaking Changes

None. Fully backward compatible:
- Existing code using file paths works unchanged
- New URL support is opt-in
- LocalFileSystemStore unchanged
