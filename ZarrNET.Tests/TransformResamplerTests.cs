using System.Runtime.InteropServices;
using System.Text;
using ZarrNET.Core;
using ZarrNET.Core.OmeZarr.Coordinates;
using ZarrNET.Core.OmeZarr.Metadata;
using ZarrNET.Core.Zarr.Store;
using Xunit;

namespace ZarrNET.Tests;

public sealed class TransformResamplerTests
{
    [Fact]
    public async Task Resampler_ResolvesVectorFieldInsideByDimension()
    {
        using var workspace = new TestWorkspace();
        await using var store = new LocalFileSystemStore(workspace.Path);
        await store.WriteAsync("zarr.json", Encoding.UTF8.GetBytes("""
            {"zarr_format":3,"node_type":"group","attributes":{"ome":{"version":"0.6","multiscales":[
              {"axes":[{"name":"y","type":"space"},{"name":"x","type":"space"}],
               "datasets":[{"path":"0","coordinateTransformations":[
                 {"type":"byDimension","transformations":[
                   {"inputAxes":[0],"outputAxes":[0],"transformation":{"type":"identity"}},
                   {"inputAxes":[1],"outputAxes":[1],"transformation":
                     {"type":"displacements","path":"x-shift","interpolation":"nearest"}}]}]}]}]}}}
            """));
        await store.WriteAsync("0/zarr.json", Encoding.UTF8.GetBytes("""
            {"zarr_format":3,"node_type":"array","shape":[2,3],"data_type":"uint8",
             "chunk_grid":{"name":"regular","configuration":{"chunk_shape":[2,3]}},
             "chunk_key_encoding":{"name":"default","configuration":{"separator":"/"}},
             "fill_value":0,"codecs":[{"name":"bytes","configuration":{"endian":"little"}}]}
            """));
        await store.WriteAsync("0/c/0/0", [1, 2, 3, 4, 5, 6]);
        await store.WriteAsync("x-shift/zarr.json", Encoding.UTF8.GetBytes("""
            {"zarr_format":3,"node_type":"group","attributes":{"ome":{"version":"0.6","multiscales":[
              {"axes":[{"name":"v","type":"displacement"},{"name":"x","type":"space"}],
               "datasets":[{"path":"0"}]}]}}}
            """));
        await store.WriteAsync("x-shift/0/zarr.json", Encoding.UTF8.GetBytes("""
            {"zarr_format":3,"node_type":"array","shape":[1,3],"data_type":"float32",
             "chunk_grid":{"name":"regular","configuration":{"chunk_shape":[1,3]}},
             "chunk_key_encoding":{"name":"default","configuration":{"separator":"/"}},
             "fill_value":0,"codecs":[{"name":"bytes","configuration":{"endian":"little"}}]}
            """));
        float[] shifts = [1, 1, 1];
        byte[] shiftBytes = MemoryMarshal.AsBytes(shifts.AsSpan()).ToArray();
        await store.WriteAsync("x-shift/0/c/0/0", shiftBytes);

        await using var reader = await OmeZarrReader.OpenAsync(store);
        var level = await reader.AsMultiscaleImage().OpenResolutionLevelAsync(0);
        var output = await level.ResamplePhysicalRegionAsync(reader.RootGroup,
            new PhysicalROI(origin: [-0.5, 0.5], size: [2, 2]), outputShape: [2, 2],
            interpolation: ImageResamplingInterpolation.Nearest);

        Assert.Equal<byte>([1, 2, 4, 5], output.Data);
    }

    [Fact]
    public async Task Resampler_EmbedsImageInCreatedProjectionAxis()
    {
        using var workspace = new TestWorkspace();
        await using var store = new LocalFileSystemStore(workspace.Path);
        await store.WriteAsync("zarr.json", Encoding.UTF8.GetBytes("""
            {"zarr_format":3,"node_type":"group","attributes":{"ome":{"version":"0.6","multiscales":[
              {"axes":[{"name":"y","type":"space"},{"name":"x","type":"space"}],
               "coordinateSystems":[{"name":"physical","axes":[
                 {"name":"z","type":"space"},{"name":"y","type":"space"},{"name":"x","type":"space"}]}],
               "datasets":[{"path":"0","coordinateTransformations":[
                 {"type":"projectAxis","createdOutputs":[0]}]}]}]}}}
            """));
        await store.WriteAsync("0/zarr.json", Encoding.UTF8.GetBytes("""
            {"zarr_format":3,"node_type":"array","shape":[2,3],"data_type":"uint8",
             "chunk_grid":{"name":"regular","configuration":{"chunk_shape":[2,3]}},
             "chunk_key_encoding":{"name":"default","configuration":{"separator":"/"}},
             "fill_value":0,"codecs":[{"name":"bytes","configuration":{"endian":"little"}}]}
            """));
        await store.WriteAsync("0/c/0/0", [1, 2, 3, 4, 5, 6]);

        await using var reader = await OmeZarrReader.OpenAsync(store);
        var level = await reader.AsMultiscaleImage().OpenResolutionLevelAsync(0);
        var output = await level.ResamplePhysicalRegionAsync(
            new PhysicalROI(origin: [-0.5, -0.5, -0.5], size: [1, 2, 3]),
            outputShape: [1, 2, 3], interpolation: ImageResamplingInterpolation.Nearest);

        Assert.Equal<byte>([1, 2, 3, 4, 5, 6], output.Data);
        Assert.Equal([1L, 2, 3], output.Shape);
        Assert.Equal(["z", "y", "x"], output.Axes.Select(axis => axis.Name));

        var offPlane = await level.ResamplePhysicalRegionAsync(
            new PhysicalROI(origin: [-0.5, -0.5, -0.5], size: [2, 2, 3]),
            outputShape: [2, 2, 3], interpolation: ImageResamplingInterpolation.Nearest);
        Assert.Equal<byte>([1, 2, 3, 4, 5, 6, 0, 0, 0, 0, 0, 0], offPlane.Data);
    }

    [Fact]
    public async Task Resampler_SlicesDroppedAxisInsideSequence()
    {
        using var workspace = new TestWorkspace();
        await using var store = new LocalFileSystemStore(workspace.Path);
        await store.WriteAsync("zarr.json", Encoding.UTF8.GetBytes("""
            {"zarr_format":3,"node_type":"group","attributes":{"ome":{"version":"0.6","multiscales":[
              {"axes":[{"name":"y","type":"space"},{"name":"x","type":"space"}],
               "coordinateSystems":[{"name":"physical","axes":[{"name":"x","type":"space"}]}],
               "datasets":[{"path":"0","coordinateTransformations":[
                 {"type":"sequence","transformations":[
                   {"type":"scale","scale":[2,1]},
                   {"type":"projectAxis","droppedInputs":[0]}]}]}]}]}}}
            """));
        await store.WriteAsync("0/zarr.json", Encoding.UTF8.GetBytes("""
            {"zarr_format":3,"node_type":"array","shape":[2,3],"data_type":"uint8",
             "chunk_grid":{"name":"regular","configuration":{"chunk_shape":[2,3]}},
             "chunk_key_encoding":{"name":"default","configuration":{"separator":"/"}},
             "fill_value":0,"codecs":[{"name":"bytes","configuration":{"endian":"little"}}]}
            """));
        await store.WriteAsync("0/c/0/0", [1, 2, 3, 4, 5, 6]);

        await using var reader = await OmeZarrReader.OpenAsync(store);
        var level = await reader.AsMultiscaleImage().OpenResolutionLevelAsync(0);
        var roi = new PhysicalROI(origin: [-0.5], size: [3]);
        await Assert.ThrowsAsync<NotSupportedException>(() => level.ResamplePhysicalRegionAsync(
            roi, outputShape: [3], interpolation: ImageResamplingInterpolation.Nearest));

        var output = await level.ResamplePhysicalRegionAsync(roi, outputShape: [3],
            interpolation: ImageResamplingInterpolation.Nearest,
            droppedAxisSlice: (_, axis) => axis == 0 ? 2 : throw new InvalidOperationException());

        Assert.Equal<byte>([4, 5, 6], output.Data);
        Assert.Equal([3L], output.Shape);
        Assert.Equal(["x"], output.Axes.Select(axis => axis.Name));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Resampler_ResolvesNestedVectorField(bool inverseBijection)
    {
        using var workspace = new TestWorkspace();
        await using var store = new LocalFileSystemStore(workspace.Path);
        string transform = inverseBijection
            ? """{"type":"bijection","forward":{"type":"translation","translation":[0,1]},"inverse":{"type":"sequence","transformations":[{"type":"displacements","path":"shift","interpolation":"nearest"},{"type":"translation","translation":[0,0]}]}}"""
            : """{"type":"sequence","transformations":[{"type":"displacements","path":"shift","interpolation":"nearest"},{"type":"translation","translation":[0,0]}]}""";
        string rootMetadata = """
            {"zarr_format":3,"node_type":"group","attributes":{"ome":{"version":"0.6","multiscales":[
              {"axes":[{"name":"y","type":"space"},{"name":"x","type":"space"}],
               "datasets":[{"path":"0","coordinateTransformations":[TRANSFORM]}]}]}}}
            """.Replace("TRANSFORM", transform, StringComparison.Ordinal);
        await store.WriteAsync("zarr.json", Encoding.UTF8.GetBytes(rootMetadata));
        await store.WriteAsync("0/zarr.json", Encoding.UTF8.GetBytes("""
            {"zarr_format":3,"node_type":"array","shape":[2,3],"data_type":"uint8",
             "chunk_grid":{"name":"regular","configuration":{"chunk_shape":[2,3]}},
             "chunk_key_encoding":{"name":"default","configuration":{"separator":"/"}},
             "fill_value":0,"codecs":[{"name":"bytes","configuration":{"endian":"little"}}]}
            """));
        await store.WriteAsync("0/c/0/0", [1, 2, 3, 4, 5, 6]);
        await store.WriteAsync("shift/zarr.json", Encoding.UTF8.GetBytes("""
            {"zarr_format":3,"node_type":"group","attributes":{"ome":{"version":"0.6","multiscales":[
              {"axes":[{"name":"v","type":"displacement"},{"name":"y","type":"space"},{"name":"x","type":"space"}],
               "datasets":[{"path":"0"}]}]}}}
            """));
        await store.WriteAsync("shift/0/zarr.json", Encoding.UTF8.GetBytes("""
            {"zarr_format":3,"node_type":"array","shape":[2,2,3],"data_type":"float32",
             "chunk_grid":{"name":"regular","configuration":{"chunk_shape":[2,2,3]}},
             "chunk_key_encoding":{"name":"default","configuration":{"separator":"/"}},
             "fill_value":0,"codecs":[{"name":"bytes","configuration":{"endian":"little"}}]}
            """));
        float shift = inverseBijection ? -1 : 1;
        float[] vectors = [0, 0, 0, 0, 0, 0, shift, shift, shift, shift, shift, shift];
        byte[] vectorBytes = MemoryMarshal.AsBytes(vectors.AsSpan()).ToArray();
        await store.WriteAsync("shift/0/c/0/0/0", vectorBytes);

        await using var reader = await OmeZarrReader.OpenAsync(store);
        var level = await reader.AsMultiscaleImage().OpenResolutionLevelAsync(0);
        var output = await level.ResamplePhysicalRegionAsync(reader.RootGroup,
            new PhysicalROI(origin: [-0.5, 0.5], size: [2, 2]), outputShape: [2, 2],
            interpolation: ImageResamplingInterpolation.Nearest);

        Assert.Equal<byte>([1, 2, 4, 5], output.Data);
    }

    [Fact]
    public async Task Resampler_UsesRequestedPhysicalGrid()
    {
        using var workspace = new TestWorkspace();
        var path = System.IO.Path.Combine(workspace.Path, "resample.zarr");
        var expected = new byte[] { 0, 1, 2, 3, 4, 5 };
        var descriptor = new BioImageDescriptor(3, 2, new ZCT(1, 1, 1))
        {
            DataType = "uint8",
            Compression = ZarrCompression.None
        };

        await using (var writer = await OmeZarrWriter.CreateAsync(path, descriptor))
            await writer.WritePixelDataAsync(expected);

        await using var reader = await OmeZarrReader.OpenAsync(path);
        var level = await reader.AsMultiscaleImage().OpenResolutionLevelAsync(0);
        var output = await level.ResamplePhysicalRegionAsync(
            new PhysicalROI(origin: [-0.5, -0.5, -0.5, -0.5, -0.5], size: [1, 1, 1, 2, 3]),
            outputShape: [1, 1, 1, 2, 3],
            interpolation: ImageResamplingInterpolation.Linear);

        Assert.Equal(expected, output.Data);
        Assert.Equal(new long[] { 1, 1, 1, 2, 3 }, output.Shape);
    }

    [Fact]
    public void PhysicalRoi_EnclosesRotatedSourceRegion()
    {
        var rotation = new CoordinateTransformation
        {
            Type = "rotation",
            Rotation = [[0, -1], [1, 0]]
        };
        var dataset = new DatasetMetadata { CoordinateTransformations = [rotation] };
        var multiscale = new MultiscaleMetadata
        {
            Axes = [new AxisMetadata { Name = "y" }, new AxisMetadata { Name = "x" }]
        };
        var service = new CoordinateTransformService();

        var pixels = service.PhysicalToPixel(
            new PhysicalROI(origin: [-10, 0], size: [10, 10]),
            dataset,
            multiscale,
            arrayShape: [10, 10]);
        var roundTrip = service.PixelToPhysical(pixels, dataset, multiscale);

        Assert.Equal(new long[] { 0, 0 }, pixels.Start);
        Assert.Equal(new long[] { 10, 10 }, pixels.End);
        Assert.Equal(new double[] { -10, 0 }, roundTrip.Origin);
        Assert.Equal(new double[] { 10, 10 }, roundTrip.Size);
    }
}
