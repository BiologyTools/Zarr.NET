using System.Collections.Concurrent;
using System.Text.Json;
using ZarrNET.Core;
using ZarrNET;
using ZarrNET.Core.Zarr;
using ZarrNET.Core.Zarr.Store;

namespace ZarrNET.Core;

// =============================================================================
// Image descriptor — caller fills this in before handing off to the writer
// =============================================================================

public enum ZarrCompression
{
    BloscLz4,
    None
}

/// <summary>
/// Everything the writer needs to know about a 5D image being saved.
/// Shape is always interpreted as (T, C, Z, Y, X) in this descriptor.
/// All dimension sizes must be at least 1.
/// </summary>
public class BioImageDescriptor
{
    public string Name     { get; init; } = "image";
    public string DataType { get; init; } = "uint16";
    public ZarrCompression Compression { get; init; } = ZarrCompression.BloscLz4;

    public int SizeT { get; }
    public int SizeC { get; }
    public int SizeZ { get; }
    public int SizeY { get; }
    public int SizeX { get; }

    public double PhysicalSizeZ { get; init; } = 1.0;
    public double PhysicalSizeY { get; init; } = 1.0;
    public double PhysicalSizeX { get; init; } = 1.0;

    public int ChunkT { get; init; } = 1;
    public int ChunkC { get; init; } = 1;
    public int ChunkZ { get; init; } = 1;
    public int ChunkY { get; init; } = 512;
    public int ChunkX { get; init; } = 512;

    public long[] Shape  => [SizeT, SizeC, SizeZ, SizeY, SizeX];
    public int[]  Chunks => [ChunkT, ChunkC, ChunkZ, ChunkY, ChunkX];

    public BioImageDescriptor(int sizeX, int sizeY, ZCT coord)
    {
        SizeX = sizeX; SizeY = sizeY;
        SizeZ = coord.Z; SizeC = coord.C; SizeT = coord.T;
    }
}

// =============================================================================
// Per-level descriptor
// =============================================================================

/// <summary>
/// Describes one resolution level in a multi-scale pyramid.
/// </summary>
public class ResolutionLevelDescriptor
{
    public int    SizeX       { get; }
    public int    SizeY       { get; }
    /// <summary>Horizontal downsample factor relative to level 0. Level 0 = 1.0.</summary>
    public double DownsampleX { get; }
    /// <summary>Vertical downsample factor relative to level 0. Level 0 = 1.0.</summary>
    public double DownsampleY { get; }
    /// <summary>
    /// Legacy uniform downsample value. Prefer <see cref="DownsampleX"/> and
    /// <see cref="DownsampleY"/> for pyramids whose level aspect ratios vary.
    /// </summary>
    public double Downsample => DownsampleX;

    public ResolutionLevelDescriptor(int sizeX, int sizeY, double downsample)
        : this(sizeX, sizeY, downsample, downsample)
    {
    }

    public ResolutionLevelDescriptor(int sizeX, int sizeY, double downsampleX, double downsampleY)
    {
        SizeX = sizeX;
        SizeY = sizeY;
        DownsampleX = downsampleX;
        DownsampleY = downsampleY;
    }
}

// =============================================================================
// Writer
// =============================================================================

/// <summary>
/// Creates a new OME-Zarr v3 dataset on disk and writes pixel data into it.
///
/// Performance notes
/// -----------------
/// • <see cref="ZarrArray"/> handles are opened once per level at construction
///   time and cached for the lifetime of the writer.  Re-opening on every tile
///   (the previous behaviour) paid the cost of reading and parsing zarr.json
///   for every single write call.
///
/// • <see cref="WriteRegionAsync"/> is guarded by a <see cref="SemaphoreSlim"/>
///   whose width is <see cref="MaxConcurrentWrites"/> (default: logical CPU
///   count, capped at 16).  Callers can fire many writes concurrently and the
///   semaphore prevents the store from being overwhelmed while still keeping
///   all cores busy.
///
/// • Metadata for all levels is written in parallel during bootstrap.
/// </summary>
public sealed class OmeZarrWriter : IAsyncDisposable
{
    // Maximum simultaneous in-flight store writes.
    // One write per logical core is a good default for local NVMe/SSD;
    // lower it (e.g. 4) for spinning-disk or network stores.
    public static int MaxConcurrentWrites { get; set; } =
        Math.Min(Environment.ProcessorCount, 16);

    private readonly IZarrStore                              _store;
    private readonly BioImageDescriptor                      _descriptor;
    private readonly IReadOnlyList<ResolutionLevelDescriptor> _levels;

    // One cached ZarrArray per level — opened once, reused for all tiles.
    private readonly ZarrArray[]  _arrays;
    private readonly SemaphoreSlim _writeSem;
    private bool _disposed;

    private OmeZarrWriter(
        IZarrStore                               store,
        BioImageDescriptor                       descriptor,
        IReadOnlyList<ResolutionLevelDescriptor> levels,
        ZarrArray[]                              arrays)
    {
        _store      = store;
        _descriptor = descriptor;
        _levels     = levels;
        _arrays     = arrays;
        _writeSem   = new SemaphoreSlim(MaxConcurrentWrites, MaxConcurrentWrites);
    }

    // -------------------------------------------------------------------------
    // Public factories
    // -------------------------------------------------------------------------

    /// <summary>Single-resolution convenience overload (backward-compatible).</summary>
    public static Task<OmeZarrWriter> CreateAsync(
        string             outputPath,
        BioImageDescriptor descriptor,
        CancellationToken  ct = default)
    {
        var singleLevel = new[]
        {
            new ResolutionLevelDescriptor(descriptor.SizeX, descriptor.SizeY, 1.0)
        };
        return CreateAsync(outputPath, descriptor, singleLevel, ct);
    }

    /// <summary>
    /// Multi-scale factory. Creates one Zarr array per entry in
    /// <paramref name="levels"/> (paths "0", "1", "2", …).
    /// All array zarr.json files are written in parallel.
    /// The returned writer has pre-opened handles to every array.
    /// </summary>
    public static async Task<OmeZarrWriter> CreateAsync(
        string                                   outputPath,
        BioImageDescriptor                       descriptor,
        IReadOnlyList<ResolutionLevelDescriptor> levels,
        CancellationToken                        ct = default)
    {
        if (levels == null || levels.Count == 0)
            throw new ArgumentException("At least one resolution level is required.", nameof(levels));

        Directory.CreateDirectory(outputPath);
        var store = new LocalFileSystemStore(outputPath);

        // --- Bootstrap metadata (root group + all array zarr.json files) ---
        // Write root zarr.json first (sequential), then all array metadata in parallel.
        await WriteRootGroupMetadataAsync(store, descriptor, levels, ct).ConfigureAwait(false);

        await Task.WhenAll(
            Enumerable.Range(0, levels.Count)
                      .Select(i => WriteArrayMetadataAsync(store, descriptor, levels[i], i, ct))
        ).ConfigureAwait(false);

        // --- Pre-open one ZarrArray handle per level ---
        var rootGroup = await ZarrGroup.OpenRootAsync(store, ct).ConfigureAwait(false);
        var arrays    = await Task.WhenAll(
            Enumerable.Range(0, levels.Count)
                      .Select(i => rootGroup.OpenArrayAsync(i.ToString(), ct))
        ).ConfigureAwait(false);

        return new OmeZarrWriter(store, descriptor, levels, arrays);
    }

    // -------------------------------------------------------------------------
    // Public write API
    // -------------------------------------------------------------------------

    /// <summary>
    /// Writes the full pixel buffer for the entire image at level 0 in one call.
    /// </summary>
    public async Task WritePixelDataAsync(byte[] pixelData, CancellationToken ct = default)
    {
        ThrowIfDisposed();
        var arr         = _arrays[0];
        var regionStart = new long[arr.Metadata.Rank];
        var regionEnd   = arr.Metadata.Shape;

        await _writeSem.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await arr.WriteRegionAsync(regionStart, regionEnd, pixelData, ct)
                     .ConfigureAwait(false);
        }
        finally { _writeSem.Release(); }
    }

    /// <summary>
    /// Writes a single Z-plane into the array at level 0.
    /// </summary>
    public async Task WritePlaneAsync(int zIndex, byte[] planeData, CancellationToken ct = default)
        => await WritePlaneAsync(zIndex, planeData.AsMemory(), ct).ConfigureAwait(false);

    /// <summary>
    /// Writes a single Z-plane into the array at level 0.
    /// </summary>
    public async Task WritePlaneAsync(int zIndex, ReadOnlyMemory<byte> planeData, CancellationToken ct = default)
    {
        ThrowIfDisposed();
        var d           = _descriptor;
        var regionStart = new long[] { 0,       0,       zIndex,     0,       0       };
        var regionEnd   = new long[] { d.SizeT, d.SizeC, zIndex + 1, d.SizeY, d.SizeX };

        await _writeSem.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await _arrays[0].WriteRegionAsync(regionStart, regionEnd, planeData, ct)
                            .ConfigureAwait(false);
        }
        finally { _writeSem.Release(); }
    }

    /// <summary>
    /// Writes an arbitrary sub-region into the 5D array at
    /// <paramref name="levelIndex"/> (0 = full resolution).
    ///
    /// Thread-safe: many callers may call this concurrently; the internal
    /// semaphore limits simultaneous in-flight store writes to
    /// <see cref="MaxConcurrentWrites"/>.
    /// </summary>
    public async Task WriteRegionAsync(
        int    t,       int c,      int z,
        int    yOffset, int xOffset,
        int    height,  int width,
        byte[] data,
        int    levelIndex    = 0,
        CancellationToken ct = default)
        => await WriteRegionAsync(t, c, z, yOffset, xOffset, height, width, data.AsMemory(), levelIndex, ct).ConfigureAwait(false);

    /// <summary>
    /// Writes an arbitrary sub-region into the 5D array at
    /// <paramref name="levelIndex"/> (0 = full resolution).
    ///
    /// Thread-safe: many callers may call this concurrently; the internal
    /// semaphore limits simultaneous in-flight store writes to
    /// <see cref="MaxConcurrentWrites"/>.
    /// </summary>
    public async Task WriteRegionAsync(
        int    t,       int c,      int z,
        int    yOffset, int xOffset,
        int    height,  int width,
        ReadOnlyMemory<byte> data,
        int    levelIndex    = 0,
        CancellationToken ct = default)
    {
        ThrowIfDisposed();

        var regionStart = new long[] { t,     c,     z,     yOffset,          xOffset         };
        var regionEnd   = new long[] { t + 1, c + 1, z + 1, yOffset + height, xOffset + width };

        await _writeSem.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await _arrays[levelIndex]
                    .WriteRegionAsync(regionStart, regionEnd, data, ct)
                    .ConfigureAwait(false);
        }
        finally { _writeSem.Release(); }
    }

    // -------------------------------------------------------------------------
    // Metadata helpers (static so they can be called before the writer exists)
    // -------------------------------------------------------------------------

    private static async Task WriteRootGroupMetadataAsync(
        IZarrStore                               store,
        BioImageDescriptor                       d,
        IReadOnlyList<ResolutionLevelDescriptor> levels,
        CancellationToken                        ct)
    {
        var datasets = levels.Select((lvl, i) => new
        {
            path = i.ToString(),
            coordinateTransformations = new object[]
            {
                new
                {
                    type  = "scale",
                    input = new { path = i.ToString() },
                    output = new { name = "physical" },
                    scale = new[]
                    {
                        1.0, 1.0,
                        d.PhysicalSizeZ,
                        d.PhysicalSizeY * lvl.DownsampleY,
                        d.PhysicalSizeX * lvl.DownsampleX
                    }
                }
            }
        }).ToArray();

        var multiscale = new
        {
            name    = d.Name,
            coordinateSystems = new object[]
            {
                new
                {
                    name = "physical",
                    axes = new object[]
                    {
                        new { name = "t", type = "time" },
                        new { name = "c", type = "channel", discrete = true },
                        new { name = "z", type = "space", unit = "micrometer" },
                        new { name = "y", type = "space", unit = "micrometer" },
                        new { name = "x", type = "space", unit = "micrometer" }
                    }
                }
            },
            // Each dataset already includes the physical scale. A parent scale would multiply it again.
            datasets
        };

        var rootDoc = new
        {
            zarr_format = 3,
            node_type   = "group",
            attributes  = new
            {
                ome = new { version = "0.6", multiscales = new[] { multiscale } }
            }
        };

        await WriteJsonAsync(store, "zarr.json", rootDoc, ct).ConfigureAwait(false);
    }

    private static async Task WriteArrayMetadataAsync(
        IZarrStore                 store,
        BioImageDescriptor         d,
        ResolutionLevelDescriptor  lvl,
        int                        levelIndex,
        CancellationToken          ct)
    {
        var dataType    = ZarrDataType.Parse(d.DataType);
        object fillValue = d.DataType == "bool" ? false : dataType.IsComplex ? new[] { 0, 0 } : 0;
        int chunkY      = Math.Min(d.ChunkY, lvl.SizeY);
        int chunkX      = Math.Min(d.ChunkX, lvl.SizeX);

        var arrayDoc = new
        {
            zarr_format = 3,
            node_type   = "array",
            shape       = new long[] { d.SizeT, d.SizeC, d.SizeZ, lvl.SizeY, lvl.SizeX },
            data_type   = d.DataType,
            chunk_grid  = new
            {
                name          = "regular",
                configuration = new { chunk_shape = new[] { d.ChunkT, d.ChunkC, d.ChunkZ, chunkY, chunkX } }
            },
            chunk_key_encoding = new
            {
                name          = "default",
                configuration = new { separator = "/" }
            },
            fill_value      = fillValue,
            dimension_names = new[] { "t", "c", "z", "y", "x" },
            codecs          = BuildArrayCodecs(d.Compression, dataType.ElementSize)
        };

        await WriteJsonAsync(store, $"{levelIndex}/zarr.json", arrayDoc, ct).ConfigureAwait(false);
    }

    internal static object[] BuildArrayCodecs(ZarrCompression compression, int elementSize)
    {
        var bytesCodec = new
        {
            name          = "bytes",
            configuration = new { endian = "little" }
        };

        return compression switch
        {
            ZarrCompression.BloscLz4 => new object[]
            {
                bytesCodec,
                new
                {
                    name          = "blosc",
                    configuration = new
                    {
                        cname     = "lz4",
                        clevel    = 5,
                        shuffle   = "shuffle",
                        typesize  = elementSize,
                        blocksize = 0
                    }
                }
            },

            ZarrCompression.None => new object[] { bytesCodec },

            _ => throw new NotSupportedException(
                $"Unsupported Zarr compression option: {compression}.")
        };
    }

    private static async Task WriteJsonAsync(IZarrStore store, string key, object document, CancellationToken ct)
    {
        var options = new JsonSerializerOptions { WriteIndented = true };
        var json    = JsonSerializer.SerializeToUtf8Bytes(document, options);
        await store.WriteAsync(key, json, ct).ConfigureAwait(false);
    }

    // -------------------------------------------------------------------------
    // Disposal
    // -------------------------------------------------------------------------

    private void ThrowIfDisposed()
    {
        if (_disposed) throw new ObjectDisposedException(nameof(OmeZarrWriter));
    }

    public async ValueTask DisposeAsync()
    {
        if (_disposed) return;
        _disposed = true;
        _writeSem.Dispose();
        await _store.DisposeAsync().ConfigureAwait(false);
    }
}
