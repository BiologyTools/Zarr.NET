using System.Text;
using ZarrNET.Core.Zarr.Store;
using Xunit;

namespace ZarrNET.Tests;

public sealed class SparseConversionListingTests
{
    [Theory]
    [InlineData(".")]
    [InlineData("/")]
    public async Task ConvertArrayAsync_ListsStoredKeysInABillionChunkGrid(string separator)
    {
        await using var source = new ListingStore();
        await using var destination = new ListingStore();
        ConfigureSource(source, separator);
        string first = $"plate/0/0{separator}0";
        string last = $"plate/0/0{separator}999999999";
        source.Objects[first] = [1, 2];
        source.Objects[last] = [3, 4];
        source.Objects[$"plate/0/0{separator}00"] = [5, 6]; // Noncanonical.
        source.Objects[$"plate/0/0{separator}1000000000"] = [7, 8]; // Outside the array.
        source.Objects[$"plate/other/0{separator}1"] = [9, 10];

        await ZarrV2ToV3Converter.ConvertArrayAsync(source, "plate/0", destination, "converted");

        Assert.Equal(new[] { "plate/0" }, source.Lists);
        Assert.Equal(new[] { first, last }, source.Reads.Where(key => key.StartsWith("plate/0/0", StringComparison.Ordinal)).ToArray());
        Assert.Empty(destination.Lists);
        Assert.Equal<byte>([1, 2], destination.Objects["converted/c/0/0"]);
        Assert.Equal<byte>([3, 4], destination.Objects["converted/c/0/999999999"]);
        Assert.Equal(2, destination.Objects.Keys.Count(key => key.StartsWith("converted/c/", StringComparison.Ordinal)));

        source.Objects.Remove(first);
        source.Reads.Clear();
        source.Lists.Clear();
        destination.Objects["converted/c/0/1"] = [11, 12];
        destination.Objects["other/c/0/0"] = [13, 14];
        await ZarrV2ToV3Converter.ConvertArrayAsync(source, "plate/0", destination, "converted");

        Assert.Equal(new[] { "plate/0" }, source.Lists);
        Assert.Equal(new[] { last }, source.Reads.Where(key => key.StartsWith("plate/0/0", StringComparison.Ordinal)).ToArray());
        Assert.Equal(new[] { "converted/c" }, destination.Lists);
        Assert.Equal(new[] { "converted/c/0/0", "converted/c/0/1" }, destination.Deletes.Order().ToArray());
        Assert.Equal<byte>([3, 4], destination.Objects["converted/c/0/999999999"]);
        Assert.Equal<byte>([13, 14], destination.Objects["other/c/0/0"]);
    }

    [Fact]
    public async Task ConvertArrayAsync_ReportsListedSourceChunkThatVanishes()
    {
        await using var source = new ListingStore();
        await using var destination = new ListingStore();
        ConfigureSource(source, ".");
        source.Objects["plate/0/0.0"] = [1, 2];
        await ZarrV2ToV3Converter.ConvertArrayAsync(source, "plate/0", destination, "converted");

        source.Objects.Remove("plate/0/0.0");
        source.ListedMissingKey = "plate/0/0.0";
        var error = await Assert.ThrowsAsync<IOException>(() =>
            ZarrV2ToV3Converter.ConvertArrayAsync(source, "plate/0", destination, "converted"));

        Assert.Contains("plate/0/0.0", error.Message);
        Assert.Equal<byte>([1, 2], destination.Objects["converted/c/0/0"]);
        Assert.Empty(destination.Deletes);
    }

    [Fact]
    public async Task ConvertArrayAsync_ListsLegacySlashChunksWithoutChunkZero()
    {
        await using var source = new ListingStore();
        await using var destination = new ListingStore { SupportsListing = false };
        ConfigureSource(source, separator: null, width: 4);
        source.Objects["plate/0/0/1"] = [3, 4];
        await ZarrV2ToV3Converter.ConvertArrayAsync(source, "plate/0", destination, "converted");
        destination.Objects["converted/c/0/0"] = [1, 2];

        await ZarrV2ToV3Converter.ConvertArrayAsync(source, "plate/0", destination, "converted");

        Assert.Equal<byte>([3, 4], destination.Objects["converted/c/0/1"]);
        Assert.False(destination.Objects.ContainsKey("converted/c/0/0"));
        Assert.Equal(new[] { "converted/c/0/0" }, destination.Deletes);
    }

    private static void ConfigureSource(ListingStore store, string? separator, int width = 2000000000)
    {
        store.Objects[".zgroup"] = Encoding.UTF8.GetBytes("""{"zarr_format":2}""");
        string separatorField = separator == null ? "" : $"\"dimension_separator\":\"{separator}\",";
        store.Objects["plate/0/.zarray"] = Encoding.UTF8.GetBytes($$$"""
            {"zarr_format":2,"shape":[1,{{{width}}}],"chunks":[1,2],"dtype":"|u1","order":"C",
             "fill_value":42,{{{separatorField}}}"filters":null,"compressor":null}
            """);
    }

    private sealed class ListingStore : IZarrStore
    {
        public Dictionary<string, byte[]> Objects { get; } = new(StringComparer.Ordinal);
        public List<string> Reads { get; } = [];
        public List<string> Lists { get; } = [];
        public List<string> Deletes { get; } = [];
        public string? ListedMissingKey { get; set; }
        public bool SupportsListing { get; init; } = true;

        public Task<byte[]?> ReadAsync(string key, CancellationToken ct = default)
        {
            ct.ThrowIfCancellationRequested();
            Reads.Add(key);
            // Bound this test even if conversion regresses to walking the billion-entry grid.
            Assert.True(Reads.Count <= 12, "Conversion read beyond the listed chunks.");
            return Task.FromResult(Objects.GetValueOrDefault(key));
        }

        public Task<bool> ExistsAsync(string key, CancellationToken ct = default) =>
            Task.FromResult(Objects.ContainsKey(key));

        public Task WriteAsync(string key, byte[] data, CancellationToken ct = default)
        {
            Objects[key] = data;
            return Task.CompletedTask;
        }

        public Task DeleteAsync(string key, CancellationToken ct = default)
        {
            Deletes.Add(key);
            Objects.Remove(key);
            return Task.CompletedTask;
        }

        public Task<IReadOnlyList<string>> ListAsync(string prefix = "", CancellationToken ct = default) =>
            throw new InvalidOperationException("Use the complete storage-key listing for sparse conversion.");

        public Task<IReadOnlyList<string>?> TryListStoredKeysAsync(string prefix, CancellationToken ct = default)
        {
            ct.ThrowIfCancellationRequested();
            Lists.Add(prefix);
            if (!SupportsListing)
                return Task.FromResult<IReadOnlyList<string>?>(null);
            var keys = Objects.Keys.Where(key => key.StartsWith(prefix, StringComparison.Ordinal)).ToList();
            if (ListedMissingKey is { } missing && missing.StartsWith(prefix, StringComparison.Ordinal))
                keys.Add(missing);
            return Task.FromResult<IReadOnlyList<string>?>(keys);
        }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
}
