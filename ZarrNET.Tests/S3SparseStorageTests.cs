using System.Net;
using Amazon;
using Amazon.Runtime;
using Amazon.S3;
using Amazon.S3.Model;
using ZarrNET.Core.Zarr.Store;
using Xunit;

namespace ZarrNET.Tests;

public sealed class S3SparseStorageTests
{
    [Fact]
    public async Task TryListStoredKeysAsync_ListsAllPagesAndReturnsNullWhenListingIsDenied()
    {
        using var client = new StorageClient();
        await using var store = new S3ZarrStore("s3://sparse-test/dataset", client);

        Assert.Equal(new[] { "array/c/0", "array/c/1" }, await store.TryListStoredKeysAsync("array/c"));
        Assert.Equal(new string?[] { null, "next" }, client.ContinuationTokens);
        client.Empty = true;
        Assert.Empty((await store.TryListStoredKeysAsync("array/c"))!);
        client.DenyListing = true;
        Assert.Null(await store.TryListStoredKeysAsync("array/c"));
    }

    [Fact]
    public async Task DeleteAsync_EvictsCachedChunk()
    {
        using var client = new StorageClient();
        await using var store = new S3ZarrStore($"s3://sparse-test/{Guid.NewGuid():N}", client);
        const string key = "array/c/0";

        byte[]? firstRead = await store.ReadAsync(key);
        byte[]? cachedRead = await store.ReadAsync(key);
        Assert.Equal<byte>([1, 2], firstRead!);
        Assert.Equal<byte>([1, 2], cachedRead!);
        Assert.Equal(1, client.ReadCount);

        await store.DeleteAsync(key);

        Assert.Null(await store.ReadAsync(key));
        Assert.Equal(2, client.ReadCount);
    }

    private sealed class StorageClient() :
        AmazonS3Client(new AnonymousAWSCredentials(), new AmazonS3Config { RegionEndpoint = RegionEndpoint.USEast1 })
    {
        public List<string?> ContinuationTokens { get; } = [];
        public bool Empty { get; set; }
        public bool DenyListing { get; set; }
        public int ReadCount { get; private set; }
        private bool _deleted;

        public override Task<ListObjectsV2Response> ListObjectsV2Async(
            ListObjectsV2Request request, CancellationToken cancellationToken = default)
        {
            Assert.Equal("dataset/array/c/", request.Prefix);
            if (DenyListing)
                throw new AmazonS3Exception("Listing denied") { StatusCode = HttpStatusCode.Forbidden };
            if (Empty)
                return Task.FromResult(new ListObjectsV2Response());

            ContinuationTokens.Add(request.ContinuationToken);
            bool first = request.ContinuationToken == null;
            return Task.FromResult(new ListObjectsV2Response
            {
                IsTruncated = first,
                NextContinuationToken = first ? "next" : null,
                S3Objects = [new S3Object { Key = request.Prefix + (first ? "0" : "1") }]
            });
        }

        public override Task<GetObjectResponse> GetObjectAsync(
            GetObjectRequest request, CancellationToken cancellationToken = default)
        {
            ReadCount++;
            if (_deleted)
                throw new AmazonS3Exception("Chunk missing") { StatusCode = HttpStatusCode.NotFound };
            return Task.FromResult(new GetObjectResponse { ResponseStream = new MemoryStream([1, 2]) });
        }

        public override Task<DeleteObjectResponse> DeleteObjectAsync(
            DeleteObjectRequest request, CancellationToken cancellationToken = default)
        {
            _deleted = true;
            return Task.FromResult(new DeleteObjectResponse());
        }
    }
}
