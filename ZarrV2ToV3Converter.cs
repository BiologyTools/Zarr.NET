using System.Text.Json;
using System.Text.Json.Nodes;
using ZarrNET.Core;
using ZarrNET.Core.Zarr;
using ZarrNET.Core.Zarr.Store;

namespace ZarrNET;

/// <summary>
/// Converts Zarr v2 arrays and copies OME-Zarr images into Zarr v3. Chunks are
/// decoded through the source codec pipeline and encoded using the destination
/// codecs, so conversion does not depend on compressor compatibility.
/// </summary>
public static class ZarrV2ToV3Converter
{
    /// <summary>
    /// Converts a complete Zarr v2 group hierarchy to v3 in a fresh destination.
    /// Group and array attributes are copied without changing their JSON values;
    /// stored chunks are decoded and written with the portable v3 bytes pipeline.
    /// The source store must provide a complete key listing. The root metadata is
    /// published after all descendants have been copied.
    /// </summary>
    public static async Task ConvertHierarchyAsync(
        IZarrStore sourceStore,
        IZarrStore destinationStore,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(sourceStore);
        ArgumentNullException.ThrowIfNull(destinationStore);
        if (await destinationStore.ExistsAsync("zarr.json", ct).ConfigureAwait(false) ||
            await destinationStore.ExistsAsync(".zgroup", ct).ConfigureAwait(false))
            throw new ArgumentException("Use a destination without an existing Zarr root.", nameof(destinationStore));

        var rootBytes = await sourceStore.ReadAsync(".zgroup", ct).ConfigureAwait(false)
            ?? throw new ArgumentException("The source must be a Zarr v2 group.", nameof(sourceStore));
        if (ZarrV2GroupDocument.Parse(rootBytes).ZarrFormat != 2)
            throw new InvalidDataException("The source root is not a Zarr v2 group.");

        // List once so an unlistable store cannot silently produce an empty tree.
        var keys = await sourceStore.ListAsync("", ct).ConfigureAwait(false);
        if (!keys.Contains(".zgroup", StringComparer.Ordinal))
            throw new NotSupportedException("A complete source key listing is required for hierarchy conversion.");
        var groups = new HashSet<string>(StringComparer.Ordinal) { "" };
        var arrays = new HashSet<string>(StringComparer.Ordinal);
        foreach (var key in keys)
        {
            ct.ThrowIfCancellationRequested();
            if (key == ".zgroup") continue;
            if (key == ".zarray" || key == "zarr.json" || key.EndsWith("/zarr.json", StringComparison.Ordinal))
                throw new NotSupportedException("The source must contain only Zarr v2 nodes.");
            bool group = key.EndsWith("/.zgroup", StringComparison.Ordinal);
            bool array = key.EndsWith("/.zarray", StringComparison.Ordinal);
            if (!group && !array) continue;
            string path = key[..^8];
            ValidateNodePath(path);
            if (group ? !groups.Add(path) : !arrays.Add(path))
                throw new InvalidDataException($"Duplicate Zarr node '{path}'.");
        }

        foreach (string path in groups.Where(path => path.Length != 0).Concat(arrays))
        {
            if (groups.Contains(path) && arrays.Contains(path))
                throw new InvalidDataException($"Zarr node '{path}' is both a group and an array.");
            int slash = path.LastIndexOf('/');
            string parent = slash < 0 ? "" : path[..slash];
            if (!groups.Contains(parent))
                throw new InvalidDataException($"Zarr node '{path}' has no parent group '{parent}'.");
        }

        var sourceRoot = await ZarrGroup.OpenRootAsync(sourceStore, ct).ConfigureAwait(false);
        var groupMetadata = new List<(string Path, byte[] Metadata)>();
        foreach (string path in groups.Where(path => path.Length != 0).OrderBy(path => path.Count(c => c == '/')).ThenBy(path => path, StringComparer.Ordinal))
        {
            byte[] bytes = await sourceStore.ReadAsync($"{path}/.zgroup", ct).ConfigureAwait(false)
                ?? throw new FileNotFoundException($"Missing Zarr group '{path}'.");
            if (ZarrV2GroupDocument.Parse(bytes).ZarrFormat != 2)
                throw new InvalidDataException($"Group '{path}' is not Zarr v2.");
            var group = await sourceRoot.OpenGroupAsync(path, ct).ConfigureAwait(false);
            groupMetadata.Add((path, SerializeGroup(group.Metadata.RawAttributes)));
        }

        var arrayMetadata = new List<(string Path, ZarrArray Array, byte[] Metadata)>();
        foreach (string path in arrays.OrderBy(path => path, StringComparer.Ordinal))
        {
            var array = await sourceRoot.OpenArrayAsync(path, ct).ConfigureAwait(false);
            ValidateSourceArray(array, path);
            arrayMetadata.Add((path, array,
                SerializeArray(array.Metadata, array.Metadata.DimensionNames, array.Metadata.RawAttributes)));
        }

        foreach (var (path, metadata) in groupMetadata)
            await destinationStore.WriteAsync($"{path}/zarr.json", metadata, ct).ConfigureAwait(false);
        foreach (var (path, array, metadata) in arrayMetadata)
            await CopyArrayAsync(array, destinationStore, path, metadata, report: null, ct).ConfigureAwait(false);
        ct.ThrowIfCancellationRequested();
        await destinationStore.WriteAsync("zarr.json", SerializeGroup(sourceRoot.Metadata.RawAttributes), ct)
            .ConfigureAwait(false);
    }

    private static void ValidateNodePath(string path)
    {
        IZarrStore.ValidateReadKey(path);
        if (path.Split('/').Any(segment => segment is "zarr.json" or ".zgroup" or ".zarray" or ".zattrs" or ".zmetadata"))
            throw new InvalidDataException($"Zarr node path '{path}' conflicts with a metadata key.");
    }

    /// <summary>
    /// Copies a v2 array into a v3 array at <paramref name="destinationArrayPath"/>.
    /// The destination must be an empty store or an existing v3 root group.
    /// Output chunks use little-endian bytes with the source logical shape and
    /// chunk shape. Absent chunks remain implicit and use the declared fill value.
    /// Converting again removes destination chunks whose source keys are now absent.
    /// Group hierarchy and arbitrary attributes are intentionally
    /// outside this array-level utility's scope.
    /// </summary>
    public static async Task ConvertArrayAsync(
        IZarrStore sourceStore,
        string sourceArrayPath,
        IZarrStore destinationStore,
        string destinationArrayPath,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(sourceStore);
        ArgumentNullException.ThrowIfNull(destinationStore);
        if (string.IsNullOrWhiteSpace(sourceArrayPath))
            throw new ArgumentException("A non-root source array path is required.", nameof(sourceArrayPath));
        string? destinationPath = destinationArrayPath?.Trim('/');
        if (string.IsNullOrWhiteSpace(destinationPath))
            throw new ArgumentException("A non-root destination array path is required.", nameof(destinationArrayPath));

        var sourceRoot = await ZarrGroup.OpenRootAsync(sourceStore, ct).ConfigureAwait(false);
        var source = await sourceRoot.OpenArrayAsync(sourceArrayPath, ct).ConfigureAwait(false);
        ValidateSourceArray(source, sourceArrayPath);

        await EnsureV3RootGroupAsync(destinationStore, ct).ConfigureAwait(false);
        await ZarrGroup.OpenRootAsync(destinationStore, ct).ConfigureAwait(false);
        byte[] metadata = SerializeArray(source.Metadata, source.Metadata.DimensionNames, attributes: null);
        await CopyArrayAsync(source, destinationStore, destinationPath, metadata, report: null, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Converts an NGFF 0.4 image at the store root, including every declared resolution level,
    /// to NGFF 0.5. Spatial transforms, channel display settings, and custom attributes are
    /// preserved. Optional companion keys, such as a camera mosaic field log, are copied verbatim.
    /// Use a dedicated destination store without a published root. A failed conversion can be
    /// retried in that destination with the same source and companion keys.
    /// </summary>
    public static Task ConvertOmeImageAsync(
        IZarrStore sourceStore,
        IZarrStore destinationStore,
        IEnumerable<string>? companionKeys = null,
        CancellationToken ct = default)
        => ConvertOmeImageAsync(sourceStore, destinationStore, companionKeys, progress: null, ct);

    /// <summary>
    /// Converts the image and reports each one-based resolution level before copying its chunks,
    /// then reports the number of successfully written chunks. A null chunk count means the
    /// source store cannot list its stored chunks.
    /// </summary>
    public static Task ConvertOmeImageAsync(
        IZarrStore sourceStore,
        IZarrStore destinationStore,
        IEnumerable<string>? companionKeys,
        IProgress<(int Level, int Levels, long CopiedChunks, long? TotalChunks)>? progress,
        CancellationToken ct)
        => ConvertOmeImageAsync(sourceStore, destinationStore, companionKeys, ZarrCompression.None, progress, ct);

    /// <summary>
    /// Converts the image using the selected lossless destination compression for every level.
    /// Missing chunks remain implicit and companion objects are copied verbatim.
    /// </summary>
    public static Task ConvertOmeImageAsync(
        IZarrStore sourceStore,
        IZarrStore destinationStore,
        IEnumerable<string>? companionKeys,
        ZarrCompression compression,
        IProgress<(int Level, int Levels, long CopiedChunks, long? TotalChunks)>? progress,
        CancellationToken ct)
        => CopyOmeImageAsync(sourceStore, destinationStore, companionKeys, compression, rewriteV3: false, progress, ct);

    /// <summary>
    /// Writes a portable copy of an NGFF 0.5 image by decoding and re-encoding its
    /// resolution levels. This also repairs images written by legacy Blosc encoders.
    /// Supports regular, non-sharded arrays with default slash-separated chunk keys.
    /// </summary>
    public static Task RewriteOmeImageAsync(
        IZarrStore sourceStore,
        IZarrStore destinationStore,
        IEnumerable<string>? companionKeys,
        ZarrCompression compression,
        IProgress<(int Level, int Levels, long CopiedChunks, long? TotalChunks)>? progress,
        CancellationToken ct = default)
        => CopyOmeImageAsync(sourceStore, destinationStore, companionKeys, compression, rewriteV3: true, progress, ct);

    /// <summary>
    /// Checks the metadata for a supported NGFF 0.5 image with Blosc-encoded levels.
    /// This does not read pixel chunks.
    /// </summary>
    public static async Task<bool> CanRewriteOmeImageAsync(IZarrStore sourceStore, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(sourceStore);
        try
        {
            var image = await ReadOmeImageAsync(sourceStore, companionKeys: null, ZarrCompression.None, rewriteV3: true, ct)
                .ConfigureAwait(false);
            return image.Levels.Any(level => level.Array.Metadata.Codecs.Any(codec => codec.Name == "blosc"));
        }
        catch (Exception ex) when (ex is IOException or InvalidDataException or ArgumentException or
            InvalidOperationException or NotSupportedException or JsonException or UnauthorizedAccessException or OverflowException)
        {
            return false;
        }
    }

    private static async Task CopyOmeImageAsync(
        IZarrStore sourceStore, IZarrStore destinationStore, IEnumerable<string>? companionKeys,
        ZarrCompression compression, bool rewriteV3,
        IProgress<(int Level, int Levels, long CopiedChunks, long? TotalChunks)>? progress, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(sourceStore);
        ArgumentNullException.ThrowIfNull(destinationStore);
        if (await destinationStore.ExistsAsync("zarr.json", ct).ConfigureAwait(false) ||
            await destinationStore.ExistsAsync(".zgroup", ct).ConfigureAwait(false))
            throw new ArgumentException("Use a destination without an existing Zarr root.", nameof(destinationStore));

        var image = await ReadOmeImageAsync(sourceStore, companionKeys, compression, rewriteV3, ct).ConfigureAwait(false);
        foreach (var (path, metadata) in image.Groups)
            await destinationStore.WriteAsync($"{path}/zarr.json", metadata, ct).ConfigureAwait(false);

        for (int i = 0; i < image.Levels.Count; i++)
        {
            var (path, array, metadata) = image.Levels[i];
            int level = i + 1;
            Action<long, long?>? report = progress == null ? null
                : (copied, total) => progress.Report((level, image.Levels.Count, copied, total));
            await CopyArrayAsync(array, destinationStore, path, metadata, report, ct).ConfigureAwait(false);
        }

        foreach (string key in image.CompanionKeys)
        {
            var content = await sourceStore.ReadAsync(key, ct).ConfigureAwait(false)
                ?? throw new FileNotFoundException($"The OME-Zarr companion object '{key}' is missing.", key);
            await destinationStore.WriteAsync(key, content, ct).ConfigureAwait(false);
        }

        // Publish the OME root only once every level and companion object has been written.
        ct.ThrowIfCancellationRequested();
        await destinationStore.WriteAsync("zarr.json", image.RootMetadata, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Estimates decoded bytes on a fresh destination, including metadata, padded chunks
    /// and companion objects. Filesystem overhead is excluded. Returns null when a
    /// source store cannot list its stored chunks or report a companion length.
    /// </summary>
    public static Task<decimal?> EstimateOmeImageBytesAsync(
        IZarrStore sourceStore,
        IEnumerable<string>? companionKeys = null,
        CancellationToken ct = default)
        => EstimateOmeImageBytesAsync(sourceStore, companionKeys, rewriteV3: false, ct);

    /// <summary>
    /// Estimates the bytes of an uncompressed rewrite, excluding filesystem overhead.
    /// Returns null when the source cannot list data keys or report a companion length.
    /// </summary>
    public static Task<decimal?> EstimateOmeImageRewriteBytesAsync(
        IZarrStore sourceStore, IEnumerable<string>? companionKeys = null, CancellationToken ct = default)
        => EstimateOmeImageBytesAsync(sourceStore, companionKeys, rewriteV3: true, ct);

    private static async Task<decimal?> EstimateOmeImageBytesAsync(
        IZarrStore sourceStore, IEnumerable<string>? companionKeys, bool rewriteV3, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(sourceStore);
        var image = await ReadOmeImageAsync(sourceStore, companionKeys, ZarrCompression.None, rewriteV3, ct).ConfigureAwait(false);
        decimal bytes = image.RootMetadata.Length + image.Groups.Values.Sum(metadata => (decimal)metadata.Length);
        foreach (var (_, array, metadata) in image.Levels)
        {
            var chunks = await array.TryListStoredChunksAsync(ct).ConfigureAwait(false);
            if (chunks == null)
                return null;
            bytes += (decimal)chunks.Count * array.DecodedChunkByteCount + metadata.Length;
        }

        foreach (string key in image.CompanionKeys)
        {
            await using var stream = await sourceStore.OpenReadAsync(key, ct).ConfigureAwait(false)
                ?? throw new FileNotFoundException($"The OME-Zarr companion object '{key}' is missing.", key);
            if (!stream.CanSeek)
                return null;
            bytes += stream.Length;
        }
        return bytes;
    }

    private sealed record OmeImage(
        List<(string Path, ZarrArray Array, byte[] Metadata)> Levels,
        Dictionary<string, byte[]> Groups,
        byte[] RootMetadata,
        string[] CompanionKeys);

    private static async Task<OmeImage> ReadOmeImageAsync(
        IZarrStore sourceStore, IEnumerable<string>? companionKeys, ZarrCompression compression, bool rewriteV3,
        CancellationToken ct)
    {
        if (await sourceStore.ExistsAsync("zarr.json", ct).ConfigureAwait(false) != rewriteV3)
            throw new ArgumentException(rewriteV3 ? "The source must be a Zarr v3 image." : "The source must be a Zarr v2 image.",
                nameof(sourceStore));

        var sourceRoot = await ZarrGroup.OpenRootAsync(sourceStore, ct).ConfigureAwait(false);
        if (sourceRoot.Metadata.RawAttributes is not { ValueKind: JsonValueKind.Object } sourceAttributes)
            throw new InvalidDataException("The source image is missing OME-Zarr attributes.");

        var attributes = JsonNode.Parse(sourceAttributes.GetRawText())!.AsObject();
        JsonObject ome;
        if (rewriteV3)
        {
            if (attributes["ome"] is not JsonObject omeAttributes || (string?)omeAttributes["version"] != "0.5")
                throw new NotSupportedException("Rewriting requires an NGFF 0.5 image.");
            ome = omeAttributes;
        }
        else
        {
            if (attributes.ContainsKey("ome"))
                throw new NotSupportedException("Conversion requires an NGFF 0.4 image.");
            ome = attributes;
        }

        if (ome.ContainsKey("plate") || ome.ContainsKey("well") || ome.ContainsKey("bioformats2raw.layout") ||
            ome.ContainsKey("image-label"))
            throw new NotSupportedException("Copying requires a single image root.");
        if (ome["multiscales"] is not JsonArray { Count: > 0 } multiscales)
            throw new InvalidDataException("The source image contains no OME-Zarr multiscales.");

        var groups = new Dictionary<string, byte[]>(StringComparer.Ordinal);
        var levels = new List<(string Path, ZarrArray Array, byte[] Metadata)>();
        var arrayPaths = new HashSet<string>(StringComparer.Ordinal);
        await AddLevelsAsync("", ReadLevelAxes(multiscales, rewriteV3)).ConfigureAwait(false);
        ome.Remove("labels", out var imageLabelPaths);
        await AddLabelsAsync(imageLabelPaths).ConfigureAwait(false);

        string[] companions = companionKeys?.Distinct(StringComparer.Ordinal).ToArray() ?? [];
        foreach (string key in companions)
        {
            ValidateImageKey(key);
            if (groups.Keys.Any(path => path == key || path.StartsWith(key + "/", StringComparison.Ordinal)) ||
                arrayPaths.Any(path =>
                path == key || path.StartsWith(key + "/", StringComparison.Ordinal) || key.StartsWith(path + "/", StringComparison.Ordinal)))
                throw new ArgumentException($"Companion '{key}' conflicts with the image hierarchy.", nameof(companionKeys));
        }

        if (!rewriteV3)
        {
            attributes.Remove("multiscales");
            var convertedOme = new JsonObject { ["version"] = "0.5", ["multiscales"] = multiscales };
            if (attributes.Remove("omero", out var omero))
                convertedOme["omero"] = omero;
            attributes["ome"] = convertedOme;
        }

        return new OmeImage(levels, groups, SerializeGroup(attributes), companions);

        async Task AddLevelsAsync(string imagePath, Dictionary<string, string[]> levelAxes)
        {
            bool isLabel = imagePath.Length != 0;
            foreach (var (relativePath, axes) in levelAxes)
            {
                string path = isLabel ? $"{imagePath}/{relativePath}" : relativePath;
                if (!arrayPaths.Add(path) || groups.ContainsKey(path))
                    throw new InvalidDataException($"OME-Zarr level '{path}' conflicts with another node.");

                var array = await sourceRoot.OpenArrayAsync(path, ct).ConfigureAwait(false);
                // BioGTK stores both encodings under some v2 image roots. The
                // group reader opens one array per path, preferring its v3 metadata.
                if (isLabel ? array.Metadata.ZarrVersion == 3 : rewriteV3)
                    ValidateRewriteArray(array, path);
                else
                    ValidateSourceArray(array, path);
                if (array.Metadata.Rank != axes.Length)
                    throw new InvalidDataException($"OME-Zarr level '{path}' does not match the number of declared axes.");
                if (isLabel && (!array.Metadata.DataType.IsInteger || array.Metadata.DataType.TypeString == "bool"))
                    throw new InvalidDataException($"OME-Zarr label level '{path}' requires integer pixels.");

                levels.Add((path, array, SerializeArray(array.Metadata, axes, array.Metadata.RawAttributes, compression)));
                await AddParentGroupsAsync(path, allowImplicitGroups: isLabel).ConfigureAwait(false);
            }
        }

        async Task AddParentGroupsAsync(string path, bool allowImplicitGroups)
        {
            int separator = path.LastIndexOf('/');
            while (separator >= 0)
            {
                path = path[..separator];
                if (arrayPaths.Contains(path))
                    throw new InvalidDataException($"OME-Zarr array '{path}' cannot contain another node.");
                if (groups.ContainsKey(path))
                    break;

                bool hasGroup = !allowImplicitGroups || await sourceRoot.HasChildAsync(path, ct).ConfigureAwait(false);
                var group = hasGroup ? await sourceRoot.OpenGroupAsync(path, ct).ConfigureAwait(false) : null;
                groups.Add(path, SerializeGroup(group?.Metadata.RawAttributes));
                separator = path.LastIndexOf('/');
            }
        }

        async Task AddLabelsAsync(JsonNode? imagePaths)
        {
            const string cataloguePath = "labels";
            bool hasCatalogue = await sourceRoot.HasChildAsync(cataloguePath, ct).ConfigureAwait(false);
            if (!hasCatalogue && imagePaths == null && !await sourceStore.ExistsAsync(cataloguePath, ct).ConfigureAwait(false))
                return;
            if (arrayPaths.Contains(cataloguePath) || groups.ContainsKey(cataloguePath))
                throw new InvalidDataException("The labels catalogue conflicts with an image resolution level.");

            var catalogue = hasCatalogue ? await sourceRoot.OpenGroupAsync(cataloguePath, ct).ConfigureAwait(false) : null;
            var catalogueAttributes = ParseGroupAttributes(catalogue);
            var catalogueOme = NormalizeLabelAttributes(catalogueAttributes, "labels");
            JsonNode? listedPaths = catalogueOme["labels"] ?? imagePaths;
            string[] labelPaths = listedPaths == null
                ? await DiscoverLabelPathsAsync(sourceStore, sourceRoot, ct).ConfigureAwait(false)
                : ParseLabelPaths(listedPaths);
            catalogueOme["labels"] = new JsonArray(labelPaths.Select(path => (JsonNode?)JsonValue.Create(path)).ToArray());
            groups.Add(cataloguePath, SerializeGroup(catalogueAttributes));

            foreach (string relativePath in labelPaths)
            {
                string labelPath = $"{cataloguePath}/{relativePath}";
                var label = await sourceRoot.OpenGroupAsync(labelPath, ct).ConfigureAwait(false);
                var labelAttributes = ParseGroupAttributes(label);
                bool hasV3Metadata = labelAttributes.ContainsKey("ome") ||
                    await sourceStore.ExistsAsync($"{labelPath}/zarr.json", ct).ConfigureAwait(false);
                var labelOme = NormalizeLabelAttributes(labelAttributes, "multiscales", "image-label", "omero");
                if (labelOme["multiscales"] is not JsonArray { Count: > 0 } labelScales)
                    throw new InvalidDataException($"OME-Zarr label '{labelPath}' contains no multiscales.");
                labelOme["image-label"] ??= new JsonObject();
                if (labelOme["image-label"] is not JsonObject display)
                    throw new InvalidDataException($"OME-Zarr label '{labelPath}' has invalid display metadata.");
                display["version"] = "0.5";

                var labelAxes = ReadLevelAxes(labelScales, hasV3Metadata);
                if (arrayPaths.Contains(labelPath) || !groups.TryAdd(labelPath, SerializeGroup(labelAttributes)))
                    throw new InvalidDataException($"OME-Zarr label '{labelPath}' conflicts with another node.");

                await AddParentGroupsAsync(labelPath, allowImplicitGroups: true).ConfigureAwait(false);
                await AddLevelsAsync(labelPath, labelAxes).ConfigureAwait(false);
            }
        }
    }

    private static JsonObject ParseGroupAttributes(ZarrGroup? group) =>
        group?.Metadata.RawAttributes is { ValueKind: JsonValueKind.Object } attributes
            ? JsonNode.Parse(attributes.GetRawText())!.AsObject() : new JsonObject();

    private static JsonObject NormalizeLabelAttributes(JsonObject attributes, params string[] omeKeys)
    {
        if (attributes["ome"] is not JsonObject ome)
        {
            if (attributes["ome"] != null)
                throw new InvalidDataException("OME-Zarr label attributes must contain an OME metadata object.");
            ome = new JsonObject();
            foreach (string key in omeKeys)
            {
                if (attributes.Remove(key, out var value))
                    ome[key] = value;
            }
            attributes["ome"] = ome;
        }
        if ((string?)ome["version"] is not (null or "0.4" or "0.5"))
            throw new NotSupportedException("The label group must use NGFF 0.4 or 0.5 metadata.");
        ome["version"] = "0.5";
        return ome;
    }

    private static string[] ParseLabelPaths(JsonNode catalogue)
    {
        if (catalogue is not JsonArray entries)
            throw new InvalidDataException("The OME-Zarr label catalogue must be an array of relative group paths.");
        var paths = new List<string>();
        foreach (var entry in entries)
        {
            if (entry is not JsonValue value || !value.TryGetValue<string>(out string? path) || string.IsNullOrEmpty(path))
                throw new InvalidDataException("An OME-Zarr label is missing its group path.");
            ValidateImageKey(path);
            paths.Add(path);
        }
        return paths.Distinct(StringComparer.Ordinal).ToArray();
    }

    private static async Task<string[]> DiscoverLabelPathsAsync(IZarrStore store, ZarrGroup sourceRoot, CancellationToken ct)
    {
        const string prefix = "labels/";
        var keys = await store.TryListStoredKeysAsync("labels", ct).ConfigureAwait(false)
            ?? throw new NotSupportedException("This store requires an OME-Zarr catalogue to discover label images.");
        var groupPaths = new HashSet<string>(StringComparer.Ordinal);
        foreach (string key in keys)
        {
            ct.ThrowIfCancellationRequested();
            if (!key.StartsWith(prefix, StringComparison.Ordinal))
                continue;
            if (key.EndsWith("/.zgroup", StringComparison.Ordinal))
                groupPaths.Add(key[..key.LastIndexOf('/')]);
            else if (key.EndsWith("/zarr.json", StringComparison.Ordinal))
            {
                var bytes = await store.ReadAsync(key, ct).ConfigureAwait(false);
                if (bytes != null && ZarrJsonDocument.Parse(bytes).NodeType == "group")
                    groupPaths.Add(key[..key.LastIndexOf('/')]);
            }
        }

        var labelPaths = new List<string>();
        foreach (string path in groupPaths.Order(StringComparer.Ordinal))
        {
            ct.ThrowIfCancellationRequested();
            // The catalogue is itself a group; only inspect its descendants.
            if (!path.StartsWith(prefix, StringComparison.Ordinal))
                continue;
            ValidateImageKey(path);
            var group = await sourceRoot.OpenGroupAsync(path, ct).ConfigureAwait(false);
            var attributes = ParseGroupAttributes(group);
            var ome = attributes["ome"] as JsonObject ?? attributes;
            if (ome.ContainsKey("image-label") || ome.ContainsKey("multiscales"))
                labelPaths.Add(path[prefix.Length..]);
        }
        return labelPaths.ToArray();
    }

    private static Dictionary<string, string[]> ReadLevelAxes(JsonArray multiscales, bool rewriteV3)
    {
        var levels = new Dictionary<string, string[]>(StringComparer.Ordinal);
        foreach (var entry in multiscales)
        {
            if (entry is not JsonObject multiscale || multiscale["axes"] is not JsonArray { Count: >= 2 and <= 5 } axes ||
                multiscale["datasets"] is not JsonArray { Count: > 0 } datasets)
                throw new InvalidDataException("Each OME-Zarr multiscale must declare axes and resolution levels.");
            if (!rewriteV3 && (string?)multiscale["version"] is not (null or "0.4"))
                throw new NotSupportedException("Only NGFF 0.4 multiscales can be converted.");

            string[] names = axes.Select(axis =>
                axis is JsonObject && (string?)axis["name"] is { Length: > 0 } name
                    ? name : throw new InvalidDataException("OME-Zarr axes must have names.")).ToArray();
            if (names.Distinct(StringComparer.Ordinal).Count() != names.Length)
                throw new InvalidDataException("OME-Zarr axis names must be distinct.");
            if (!rewriteV3)
                multiscale.Remove("version");

            foreach (var dataset in datasets)
            {
                if (dataset is not JsonObject || (string?)dataset["path"] is not { Length: > 0 } path)
                    throw new InvalidDataException("An OME-Zarr level is missing its array path.");
                ValidateImageKey(path);
                if (!levels.TryAdd(path, names) && !levels[path].SequenceEqual(names))
                    throw new InvalidDataException($"OME-Zarr level '{path}' is declared with conflicting axes.");
            }
        }
        return levels;
    }

    private static void ValidateImageKey(string path)
    {
        IZarrStore.ValidateReadKey(path);
        if (path.Split('/').Any(segment => segment is "zarr.json" or ".zgroup" or ".zarray" or ".zattrs" or ".zmetadata"))
            throw new InvalidDataException($"OME-Zarr image path '{path}' conflicts with a metadata key.");
    }

    private static void ValidateSourceArray(ZarrArray array, string path)
    {
        if (array.Metadata.ZarrVersion != 2)
            throw new ArgumentException($"Source array '{path}' must use Zarr v2 metadata.");
        if (array.Metadata.HasUnsupportedV2Layout)
            throw new NotSupportedException($"Zarr v2 array '{path}' uses Fortran order or array filters.");
    }

    private static void ValidateRewriteArray(ZarrArray array, string path)
    {
        var metadata = array.Metadata;
        if (metadata.ZarrVersion != 3 || !metadata.HasDefaultV3ChunkKeys || metadata.Sharding != null)
            throw new NotSupportedException($"Zarr level '{path}' must use an unsharded v3 array with default slash-separated chunk keys.");
    }

    private static async Task CopyArrayAsync(
        ZarrArray source, IZarrStore destinationStore, string destinationPath,
        byte[] metadata, Action<long, long?>? report, CancellationToken ct)
    {
        string metadataKey = $"{destinationPath}/zarr.json";
        bool replacingArray = await destinationStore.ExistsAsync(metadataKey, ct).ConfigureAwait(false);
        var destination = new ZarrArray(destinationStore, destinationPath, ZarrArrayMetadata.FromDocument(ZarrJsonDocument.Parse(metadata)));
        var storedSource = await source.TryListStoredChunksAsync(ct).ConfigureAwait(false);
        report?.Invoke(0, storedSource?.Count);
        ct.ThrowIfCancellationRequested();
        await destinationStore.WriteAsync(metadataKey, metadata, ct).ConfigureAwait(false);
        if (storedSource != null)
        {
            var storedDestination = replacingArray
                ? await destination.TryListStoredChunksAsync(ct).ConfigureAwait(false)
                : Array.Empty<ZarrChunkRef>();
            await CopyListedChunksAsync(source, destination, storedSource, storedDestination, report, ct).ConfigureAwait(false);
            return;
        }

        long copied = 0;
        await foreach (var chunk in source.EnumerateChunksAsync(ct).ConfigureAwait(false))
        {
            var decoded = await source.ReadStoredChunkDecodedAsync(chunk, ct).ConfigureAwait(false);
            if (decoded != null)
            {
                await destination.WriteChunkDecodedAsync(chunk, decoded, ct).ConfigureAwait(false);
                report?.Invoke(++copied, null);
            }
            else if (replacingArray)
                await destination.DeleteStoredChunkAsync(chunk, ct).ConfigureAwait(false);
        }
    }

    private static async Task CopyListedChunksAsync(
        ZarrArray source, ZarrArray destination, IReadOnlyList<ZarrChunkRef> storedSource,
        IReadOnlyList<ZarrChunkRef>? storedDestination, Action<long, long?>? report, CancellationToken ct)
    {
        var stale = storedDestination?.ToDictionary(chunk => chunk.Key, StringComparer.Ordinal);
        var copied = stale == null ? new HashSet<string>(StringComparer.Ordinal) : null;
        long count = 0;
        foreach (var chunk in storedSource)
        {
            var decoded = await source.ReadStoredChunkDecodedAsync(chunk, ct).ConfigureAwait(false)
                ?? throw new IOException($"The listed source Zarr chunk '{chunk.Key}' became unavailable during conversion.");
            await destination.WriteChunkDecodedAsync(chunk, decoded, ct).ConfigureAwait(false);
            if (copied != null)
                copied.Add(destination.BuildChunkKey(chunk.ChunkCoord));
            else if (stale!.Count != 0)
                stale.Remove(destination.BuildChunkKey(chunk.ChunkCoord));
            report?.Invoke(++count, storedSource.Count);
        }

        if (stale != null)
        {
            foreach (var chunk in stale.Values)
                await destination.DeleteStoredChunkAsync(chunk, ct).ConfigureAwait(false);
            return;
        }

        await foreach (var chunk in destination.EnumerateChunksAsync(ct).ConfigureAwait(false))
        {
            if (!copied!.Contains(chunk.Key))
                await destination.DeleteStoredChunkAsync(chunk, ct).ConfigureAwait(false);
        }
    }

    private static async Task EnsureV3RootGroupAsync(IZarrStore store, CancellationToken ct)
    {
        if (await store.ExistsAsync("zarr.json", ct).ConfigureAwait(false)) return;
        await store.WriteAsync("zarr.json", SerializeGroup(null), ct).ConfigureAwait(false);
    }

    private static byte[] SerializeGroup(object? attributes) =>
        JsonSerializer.SerializeToUtf8Bytes(new { zarr_format = 3, node_type = "group", attributes = attributes ?? new { } });

    private static byte[] SerializeArray(ZarrArrayMetadata source, string[]? dimensionNames, JsonElement? attributes,
        ZarrCompression compression = ZarrCompression.None)
    {
        var document = new
        {
            zarr_format = 3,
            node_type = "array",
            shape = source.Shape,
            data_type = source.DataType.TypeString,
            chunk_grid = new { name = "regular", configuration = new { chunk_shape = source.ChunkShape } },
            chunk_key_encoding = new { name = "default", configuration = new { separator = "/" } },
            fill_value = GetV3FillValue(source),
            dimension_names = dimensionNames,
            attributes = (object?)attributes ?? new { },
            codecs = OmeZarrWriter.BuildArrayCodecs(compression, source.DataType.ElementSize)
        };
        return JsonSerializer.SerializeToUtf8Bytes(document);
    }

    private static object GetV3FillValue(ZarrArrayMetadata source)
    {
        if (source.DataType.TypeString == "bool")
            return source.FillValue is { } boolean && ZarrDataType.ReadBooleanFillValue(boolean);
        if (source.DataType.IsComplex)
            return source.FillValue switch
            {
                { ValueKind: JsonValueKind.Array } pair => pair,
                { } real => new object[] { real, 0 },
                _ => new[] { 0, 0 }
            };
        return source.FillValue is { } value ? value : 0;
    }
}
