using ZarrNET.Core.OmeZarr.Metadata;
using ZarrNET.Core.Nodes;
using ZarrNET.Core.OmeZarr.Nodes;
using ZarrNET.Core.Zarr;

namespace ZarrNET.Core.OmeZarr.Coordinates;

/// <summary>Interpolation used while resampling an OME-Zarr image into a physical output grid.</summary>
public enum ImageResamplingInterpolation
{
    Nearest,
    Linear,
    CubicBspline
}

/// <summary>
/// Resamples image pixels through the closed-form OME-Zarr coordinate
/// transformation chain. The requested output grid is axis-aligned in the
/// image's physical coordinate system; every output pixel centre is mapped
/// back into source array-index space before it is sampled.
/// </summary>
public static class TransformResampler
{
    private sealed class OutsideProjectionPlaneException : Exception { }

    /// <summary>
    /// Reads <paramref name="source"/> into a physical output grid. Unlike
    /// <see cref="ResolutionLevelNode.ReadRegionAsync"/>, this produces a
    /// resampled grid for rotated, sheared, and axis-mapped coordinate systems.
    /// The result retains the source data type. For a projectAxis transform
    /// that drops input axes, supply a coordinate for each dropped axis through
    /// <paramref name="droppedAxisSlice"/>. Coordinates are in the transform's
    /// input coordinate system, before the axis is dropped.
    /// </summary>
    public static async Task<RegionResult> ResamplePhysicalRegionAsync(
        this ResolutionLevelNode source,
        PhysicalROI physicalRegion,
        long[] outputShape,
        ImageResamplingInterpolation interpolation = ImageResamplingInterpolation.Linear,
        CancellationToken ct = default,
        Func<CoordinateTransformation, int, double>? droppedAxisSlice = null)
        => await ResampleAsync(source, physicalRegion, outputShape, BuildTransforms(source), null,
            interpolation, ct, droppedAxisSlice)
            .ConfigureAwait(false);

    /// <summary>
    /// Resamples an image while resolving array-backed affine/rotation matrices
    /// and vector fields below <paramref name="transformContainer"/>.
    /// Pass the group that owns the transformations (for a root multiscale
    /// image, this is normally <see cref="OmeZarrReader.RootGroup"/>).
    /// Use <paramref name="droppedAxisSlice"/> for projectAxis input axes
    /// that are omitted from the output grid.
    /// </summary>
    public static async Task<RegionResult> ResamplePhysicalRegionAsync(
        this ResolutionLevelNode source,
        ZarrGroup transformContainer,
        PhysicalROI physicalRegion,
        long[] outputShape,
        ImageResamplingInterpolation interpolation = ImageResamplingInterpolation.Linear,
        CancellationToken ct = default,
        Func<CoordinateTransformation, int, double>? droppedAxisSlice = null)
    {
        ArgumentNullException.ThrowIfNull(transformContainer);
        var transforms = await ResolveMatricesAsync(transformContainer, BuildTransforms(source), source.Rank, ct)
            .ConfigureAwait(false);
        var vectorFields = await ResolveVectorFieldsAsync(transformContainer, transforms, source.Rank, ct)
            .ConfigureAwait(false);
        return await ResampleAsync(source, physicalRegion, outputShape, transforms, vectorFields,
                interpolation, ct, droppedAxisSlice)
            .ConfigureAwait(false);
    }

    private static async Task<RegionResult> ResampleAsync(
        ResolutionLevelNode source,
        PhysicalROI physicalRegion,
        long[] outputShape,
        IReadOnlyList<CoordinateTransformation> transforms,
        IReadOnlyDictionary<CoordinateTransformation, VectorFieldTransformation>? vectorFields,
        ImageResamplingInterpolation interpolation,
        CancellationToken ct,
        Func<CoordinateTransformation, int, double>? droppedAxisSlice)
    {
        ArgumentNullException.ThrowIfNull(source);
        ArgumentNullException.ThrowIfNull(physicalRegion);
        ArgumentNullException.ThrowIfNull(outputShape);
        int physicalRank = source.Rank;
        foreach (var transform in transforms)
            physicalRank = OutputRank(transform, physicalRank);
        if (outputShape.Length != physicalRank || physicalRegion.Rank != physicalRank)
            throw new ArgumentException("Physical region and output shape must match the transformed coordinate rank.");
        if (outputShape.Any(length => length <= 0))
            throw new ArgumentOutOfRangeException(nameof(outputShape), "Every output dimension must be positive.");
        if (source.Rank >= sizeof(int) * 8 - 1)
            throw new NotSupportedException("Resampling supports fewer than 31 dimensions.");
        if (interpolation is not ImageResamplingInterpolation.Nearest and not ImageResamplingInterpolation.Linear and not ImageResamplingInterpolation.CubicBspline)
            throw new ArgumentOutOfRangeException(nameof(interpolation));

        var dataType = ZarrDataType.Parse(source.DataType);
        if (dataType.IsComplex)
            throw new NotSupportedException("Transform-aware resampling currently supports real numeric data types only.");
        var elementCount = Product(outputShape);
        var outputBytes = checked((int)(elementCount * dataType.ElementSize));
        var output = new byte[outputBytes];
        var outputAxes = physicalRank == source.Rank && !transforms.Any(ContainsProjectAxis)
            ? source.EffectiveAxes
            : source.Multiscale.CoordinateSystems.FirstOrDefault(system => system.Axes.Length == physicalRank)?.Axes
                ?? Enumerable.Range(0, physicalRank)
                    .Select(axis => new AxisMetadata { Name = $"axis{axis}" }).ToArray();
        var sourceCoordinates = new double[]?[checked((int)elementCount)];
        for (var flat = 0; flat < sourceCoordinates.Length; flat++)
        {
            ct.ThrowIfCancellationRequested();
            var index = UnravelIndex(flat, outputShape);
            var physicalPoint = index.Select((value, axis) =>
                physicalRegion.Origin[axis] + (value + 0.5) * physicalRegion.Size[axis] / outputShape[axis]).ToArray();
            try
            {
                sourceCoordinates[flat] = await TransformInverseAsync(transforms, vectorFields,
                    physicalPoint, droppedAxisSlice, ct)
                    .ConfigureAwait(false);
            }
            catch (OutsideProjectionPlaneException)
            {
                continue;
            }
            if (sourceCoordinates[flat]!.Length != source.Rank)
                throw new InvalidOperationException("The inverse transformation did not produce the source rank.");
        }

        var validCoordinates = sourceCoordinates.Where(point => point is not null).Select(point => point!).ToArray();
        if (validCoordinates.Length == 0)
            return new RegionResult(output, outputShape, source.DataType, outputAxes);
        var sourceRegion = SourceRegion(validCoordinates, source.Shape, interpolation);
        if (sourceRegion is null)
            return new RegionResult(output, outputShape, source.DataType, outputAxes);

        var sourceData = await source.ReadPixelRegionAsync(sourceRegion, ct: ct).ConfigureAwait(false);
        var sourceValues = Decode(sourceData.Data, source.DataType);
        for (var flat = 0; flat < sourceCoordinates.Length; flat++)
        {
            ct.ThrowIfCancellationRequested();
            if (sourceCoordinates[flat] is not { } coordinate) continue;
            var value = Sample(sourceValues, sourceData.Shape, sourceRegion.Start,
                coordinate, source.Shape, interpolation);
            Encode(output, flat * dataType.ElementSize, source.DataType, value);
        }
        return new RegionResult(output, outputShape, source.DataType, outputAxes);
    }

    private static CoordinateTransformation[] BuildTransforms(ResolutionLevelNode source)
        => source.Dataset.CoordinateTransformations
            .Concat(source.Multiscale.CoordinateTransformations ?? Array.Empty<CoordinateTransformation>())
            .ToArray();

    private static async Task<IReadOnlyDictionary<CoordinateTransformation, VectorFieldTransformation>> ResolveVectorFieldsAsync(
        ZarrGroup container,
        IEnumerable<CoordinateTransformation> transforms,
        int rank,
        CancellationToken ct)
    {
        var fields = new Dictionary<CoordinateTransformation, VectorFieldTransformation>();
        int currentRank = rank;
        foreach (var transform in transforms)
            currentRank = await ResolveVectorFieldsAsync(container, transform, currentRank, fields, ct)
                .ConfigureAwait(false);
        return fields;
    }

    private static async Task<int> ResolveVectorFieldsAsync(
        ZarrGroup container,
        CoordinateTransformation transform,
        int inputRank,
        Dictionary<CoordinateTransformation, VectorFieldTransformation> fields,
        CancellationToken ct)
    {
        switch (transform.Type)
        {
            case "coordinates":
            case "displacements":
                fields[transform] = await VectorFieldTransformResolver.ResolveAsync(
                    container, transform, inputRank, inputRank, ct).ConfigureAwait(false);
                return inputRank;
            case "sequence":
                foreach (var child in transform.Transformations)
                    inputRank = await ResolveVectorFieldsAsync(container, child, inputRank, fields, ct)
                        .ConfigureAwait(false);
                return inputRank;
            case "byDimension":
                foreach (var part in transform.ByDimensionTransformations)
                {
                    int childRank = await ResolveVectorFieldsAsync(container, part.Transformation,
                        part.InputAxes.Length, fields, ct).ConfigureAwait(false);
                    if (childRank != part.OutputAxes.Length)
                        throw new InvalidOperationException("byDimension child transformation has an incompatible output rank.");
                }
                return transform.ByDimensionTransformations.SelectMany(part => part.OutputAxes).DefaultIfEmpty(-1).Max() + 1;
            case "bijection":
                int outputRank = transform.Forward is null ? inputRank
                    : await ResolveVectorFieldsAsync(container, transform.Forward, inputRank, fields, ct)
                        .ConfigureAwait(false);
                if (transform.Inverse is not null)
                {
                    int inverseRank = await ResolveVectorFieldsAsync(container, transform.Inverse, outputRank, fields, ct)
                        .ConfigureAwait(false);
                    if (inverseRank != inputRank)
                        throw new InvalidOperationException("bijection inverse has an incompatible output rank.");
                }
                return outputRank;
            case "projectAxis":
                return inputRank - (transform.DroppedInputs?.Length ?? 0) + (transform.CreatedOutputs?.Length ?? 0);
            case "affine":
                return transform.Affine?.Length ?? inputRank;
            default:
                return inputRank;
        }
    }

    private static async Task<CoordinateTransformation[]> ResolveMatricesAsync(
        ZarrGroup container,
        IEnumerable<CoordinateTransformation> transforms,
        int rank,
        CancellationToken ct)
    {
        var resolved = new List<CoordinateTransformation>();
        int currentRank = rank;
        foreach (var transform in transforms)
        {
            var child = await ResolveMatricesAsync(container, transform, currentRank,
                OutputRank(transform, currentRank), ct).ConfigureAwait(false);
            resolved.Add(child);
            currentRank = OutputRank(child, currentRank);
        }
        return resolved.ToArray();
    }

    private static async Task<CoordinateTransformation> ResolveMatricesAsync(
        ZarrGroup container,
        CoordinateTransformation transform,
        int inputRank,
        int outputRank,
        CancellationToken ct)
    {
        if (transform.Type is "affine" or "rotation")
            return await TransformParameterResolver.ResolveMatrixAsync(container, transform, inputRank, outputRank, ct)
                .ConfigureAwait(false);

        if (transform.Type == "sequence")
        {
            var children = new List<CoordinateTransformation>();
            int currentRank = inputRank;
            foreach (var child in transform.Transformations)
            {
                var resolved = await ResolveMatricesAsync(container, child, currentRank,
                    OutputRank(child, currentRank), ct).ConfigureAwait(false);
                children.Add(resolved);
                currentRank = OutputRank(resolved, currentRank);
            }
            return Copy(transform, transformations: children.ToArray());
        }

        if (transform.Type == "byDimension")
        {
            var parts = new List<ByDimensionTransformation>();
            foreach (var part in transform.ByDimensionTransformations)
            {
                var child = await ResolveMatricesAsync(container, part.Transformation,
                    part.InputAxes.Length, part.OutputAxes.Length, ct).ConfigureAwait(false);
                parts.Add(new ByDimensionTransformation
                {
                    InputAxes = part.InputAxes,
                    OutputAxes = part.OutputAxes,
                    Transformation = child
                });
            }
            return Copy(transform, byDimension: parts.ToArray());
        }

        if (transform.Type == "bijection")
            return Copy(transform,
                forward: transform.Forward is null ? null : await ResolveMatricesAsync(container, transform.Forward, inputRank, outputRank, ct).ConfigureAwait(false),
                inverse: transform.Inverse is null ? null : await ResolveMatricesAsync(container, transform.Inverse, outputRank, inputRank, ct).ConfigureAwait(false));
        return transform;
    }

    private static CoordinateTransformation Copy(
        CoordinateTransformation source,
        CoordinateTransformation[]? transformations = null,
        ByDimensionTransformation[]? byDimension = null,
        CoordinateTransformation? forward = null,
        CoordinateTransformation? inverse = null)
        => new()
        {
            Type = source.Type, Scale = source.Scale, Translation = source.Translation,
            Path = source.Path, Name = source.Name, Input = source.Input, Output = source.Output,
            Affine = source.Affine, Rotation = source.Rotation, MapAxis = source.MapAxis,
            CreatedOutputs = source.CreatedOutputs, DroppedInputs = source.DroppedInputs,
            Interpolation = source.Interpolation,
            Transformations = transformations ?? source.Transformations,
            ByDimensionTransformations = byDimension ?? source.ByDimensionTransformations,
            Forward = forward ?? source.Forward, Inverse = inverse ?? source.Inverse
        };

    private static int OutputRank(CoordinateTransformation transform, int inputRank) => transform.Type switch
    {
        "projectAxis" => inputRank - (transform.DroppedInputs?.Length ?? 0) + (transform.CreatedOutputs?.Length ?? 0),
        "affine" => transform.Affine?.Length ?? inputRank,
        "sequence" => transform.Transformations.Aggregate(inputRank, (rank, child) => OutputRank(child, rank)),
        "byDimension" => transform.ByDimensionTransformations
            .SelectMany(part => part.OutputAxes).DefaultIfEmpty(-1).Max() + 1,
        "bijection" when transform.Forward is not null => OutputRank(transform.Forward, inputRank),
        _ => inputRank
    };

    private static bool ContainsProjectAxis(CoordinateTransformation transform) => transform.Type switch
    {
        "projectAxis" => true,
        "sequence" => transform.Transformations.Any(ContainsProjectAxis),
        "byDimension" => transform.ByDimensionTransformations.Any(part => ContainsProjectAxis(part.Transformation)),
        "bijection" => (transform.Forward is not null && ContainsProjectAxis(transform.Forward)) ||
            (transform.Inverse is not null && ContainsProjectAxis(transform.Inverse)),
        _ => false
    };

    private static PixelRegion? SourceRegion(
        IReadOnlyList<double[]> coordinates,
        IReadOnlyList<long> sourceShape,
        ImageResamplingInterpolation interpolation)
    {
        var start = new long[sourceShape.Count];
        var end = new long[sourceShape.Count];
        for (var axis = 0; axis < sourceShape.Count; axis++)
        {
            var min = coordinates.Min(point => point[axis]);
            var max = coordinates.Max(point => point[axis]);
            var padding = interpolation switch
            {
                ImageResamplingInterpolation.Linear => 1,
                ImageResamplingInterpolation.CubicBspline => 2,
                _ => 0
            };
            start[axis] = Math.Max(0, (long)Math.Floor(min) - padding);
            end[axis] = Math.Min(sourceShape[axis], (long)Math.Ceiling(max) + padding + 1);
            if (end[axis] <= start[axis]) return null;
        }
        return new PixelRegion(start, end);
    }

    private static double Sample(
        IReadOnlyList<double> values,
        IReadOnlyList<long> regionShape,
        IReadOnlyList<long> regionStart,
        IReadOnlyList<double> coordinate,
        IReadOnlyList<long> sourceShape,
        ImageResamplingInterpolation interpolation)
    {
        if (coordinate.Where((value, axis) => value < -1e-9 || value > sourceShape[axis] - 1 + 1e-9).Any())
            return 0;
        var samplePoint = coordinate.Select((value, axis) => Math.Clamp(value, 0, sourceShape[axis] - 1)).ToArray();

        if (interpolation == ImageResamplingInterpolation.Nearest)
        {
            var index = samplePoint.Select(value => (long)Math.Round(value, MidpointRounding.AwayFromZero)).ToArray();
            return values[FlatIndex(index.Zip(regionStart, (value, start) => value - start).ToArray(), regionShape)];
        }

        if (interpolation == ImageResamplingInterpolation.CubicBspline)
            return SampleCubicBspline(values, regionShape, regionStart, samplePoint, sourceShape);

        var lower = samplePoint.Select(value => (long)Math.Floor(value)).ToArray();
        var upper = lower.Select((value, axis) => Math.Min(value + 1, sourceShape[axis] - 1)).ToArray();
        var fraction = samplePoint.Select((value, axis) => value - lower[axis]).ToArray();
        var result = 0.0;
        for (var corner = 0; corner < (1 << coordinate.Count); corner++)
        {
            var weight = 1.0;
            var index = new long[coordinate.Count];
            for (var axis = 0; axis < index.Length; axis++)
            {
                var useUpper = (corner & (1 << axis)) != 0;
                index[axis] = useUpper ? upper[axis] : lower[axis];
                weight *= useUpper ? fraction[axis] : 1 - fraction[axis];
            }
            result += weight * values[FlatIndex(index.Zip(regionStart, (value, start) => value - start).ToArray(), regionShape)];
        }
        return result;
    }

    private static double SampleCubicBspline(
        IReadOnlyList<double> values,
        IReadOnlyList<long> regionShape,
        IReadOnlyList<long> regionStart,
        IReadOnlyList<double> coordinate,
        IReadOnlyList<long> sourceShape)
    {
        var baseIndex = coordinate.Select(value => (long)Math.Floor(value)).ToArray();
        var combinations = (int)Math.Pow(4, coordinate.Count);
        var result = 0.0;
        for (var combination = 0; combination < combinations; combination++)
        {
            var encoded = combination;
            var weight = 1.0;
            var index = new long[coordinate.Count];
            for (var axis = 0; axis < index.Length; axis++)
            {
                var offset = encoded % 4 - 1;
                encoded /= 4;
                index[axis] = Math.Clamp(baseIndex[axis] + offset, 0, sourceShape[axis] - 1);
                weight *= CubicBsplineWeight(coordinate[axis] - (baseIndex[axis] + offset));
            }
            result += weight * values[FlatIndex(index.Zip(regionStart, (value, start) => value - start).ToArray(), regionShape)];
        }
        return result;
    }

    private static double CubicBsplineWeight(double distance)
    {
        var x = Math.Abs(distance);
        return x switch
        {
            < 1.0 => (4.0 - 6.0 * x * x + 3.0 * x * x * x) / 6.0,
            < 2.0 => Math.Pow(2.0 - x, 3) / 6.0,
            _ => 0.0
        };
    }

    private static async Task<double[]> TransformInverseAsync(
        IReadOnlyList<CoordinateTransformation> transforms,
        IReadOnlyDictionary<CoordinateTransformation, VectorFieldTransformation>? vectorFields,
        IReadOnlyList<double> point,
        Func<CoordinateTransformation, int, double>? droppedAxisSlice,
        CancellationToken ct)
    {
        var current = point.ToArray();
        foreach (var transform in transforms.Reverse())
            current = await TransformAsync(transform, vectorFields, current, inverse: true,
                droppedAxisSlice, ct).ConfigureAwait(false);
        return current;
    }

    private static async Task<double[]> TransformAsync(
        CoordinateTransformation transform,
        IReadOnlyDictionary<CoordinateTransformation, VectorFieldTransformation>? vectorFields,
        IReadOnlyList<double> point,
        bool inverse,
        Func<CoordinateTransformation, int, double>? droppedAxisSlice,
        CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        if (transform.Type is "coordinates" or "displacements")
        {
            if (vectorFields is null || !vectorFields.TryGetValue(transform, out var field))
                throw new NotSupportedException($"'{transform.Type}' requires a transform container.");
            return inverse
                ? await field.InverseTransformAsync(point, ct: ct).ConfigureAwait(false)
                : await field.TransformAsync(point, ct).ConfigureAwait(false);
        }
        if (inverse && transform.Type == "projectAxis")
        {
            int[] created = transform.CreatedOutputs ?? [];
            int[] dropped = transform.DroppedInputs ?? [];
            if (created.Distinct().Count() != created.Length ||
                created.Any(axis => axis < 0 || axis >= point.Count) ||
                dropped.Distinct().Count() != dropped.Length ||
                dropped.Any(axis => axis < 0 || axis >= point.Count - created.Length + dropped.Length))
                throw new InvalidOperationException("projectAxis indices are invalid for this coordinate rank.");
            if (created.Any(axis => Math.Abs(point[axis]) > 1e-9))
                throw new OutsideProjectionPlaneException();
            if (dropped.Length > 0 && droppedAxisSlice is null)
                throw new NotSupportedException("Resampling a projectAxis transform with dropped inputs requires droppedAxisSlice.");
            var retained = point.Where((_, axis) => !created.Contains(axis)).ToArray();
            var restored = new double[retained.Length + dropped.Length];
            int next = 0;
            for (int axis = 0; axis < restored.Length; axis++)
            {
                if (dropped.Contains(axis))
                {
                    double slice = droppedAxisSlice!(transform, axis);
                    if (!double.IsFinite(slice))
                        throw new ArgumentOutOfRangeException(nameof(droppedAxisSlice), "Projection slice coordinates must be finite.");
                    restored[axis] = slice;
                }
                else restored[axis] = retained[next++];
            }
            return restored;
        }
        if (transform.Type == "sequence")
        {
            if (transform.Transformations.Length == 0)
                throw new InvalidOperationException("sequence requires transformations.");
            var current = point.ToArray();
            IEnumerable<CoordinateTransformation> children = inverse
                ? transform.Transformations.Reverse() : transform.Transformations;
            foreach (var child in children)
                current = await TransformAsync(child, vectorFields, current, inverse,
                    droppedAxisSlice, ct).ConfigureAwait(false);
            return current;
        }
        if (transform.Type == "byDimension")
        {
            var parts = transform.ByDimensionTransformations;
            if (parts.Length == 0) throw new InvalidOperationException("byDimension requires transformations.");
            int outputRank = inverse
                ? parts.SelectMany(part => part.InputAxes).DefaultIfEmpty(-1).Max() + 1
                : parts.SelectMany(part => part.OutputAxes).DefaultIfEmpty(-1).Max() + 1;
            var result = new double[outputRank];
            foreach (var part in parts)
            {
                int[] sourceAxes = inverse ? part.OutputAxes : part.InputAxes;
                int[] targetAxes = inverse ? part.InputAxes : part.OutputAxes;
                var selected = sourceAxes.Select(axis => point[axis]).ToArray();
                var mapped = await TransformAsync(part.Transformation, vectorFields, selected, inverse,
                    droppedAxisSlice, ct)
                    .ConfigureAwait(false);
                if (mapped.Length != targetAxes.Length)
                    throw new InvalidOperationException("byDimension child transformation has an incompatible output rank.");
                for (int i = 0; i < mapped.Length; i++) result[targetAxes[i]] = mapped[i];
            }
            return result;
        }
        if (transform.Type == "bijection")
        {
            var selected = inverse ? transform.Inverse : transform.Forward;
            if (selected is null)
                throw new InvalidOperationException($"bijection is missing its {(inverse ? "inverse" : "forward")} transformation.");
            return await TransformAsync(selected, vectorFields, point, inverse: false,
                droppedAxisSlice, ct).ConfigureAwait(false);
        }
        return inverse
            ? CoordinateTransformationEvaluator.TransformInverse(transform, point)
            : CoordinateTransformationEvaluator.TransformForward(transform, point);
    }

    private static long[] UnravelIndex(int flat, IReadOnlyList<long> shape)
    {
        var index = new long[shape.Count];
        for (var axis = shape.Count - 1; axis >= 0; axis--)
        {
            index[axis] = flat % shape[axis];
            flat /= checked((int)shape[axis]);
        }
        return index;
    }

    private static int FlatIndex(IReadOnlyList<long> index, IReadOnlyList<long> shape)
    {
        long flat = 0;
        for (var axis = 0; axis < shape.Count; axis++) flat = flat * shape[axis] + index[axis];
        return checked((int)flat);
    }

    private static long Product(IEnumerable<long> values)
        => values.Aggregate(1L, (product, value) => checked(product * value));

    private static double[] Decode(byte[] bytes, string dataType)
    {
        var type = ZarrDataType.Parse(dataType);
        var values = new double[bytes.Length / type.ElementSize];
        for (var index = 0; index < values.Length; index++)
        {
            var offset = index * type.ElementSize;
            values[index] = dataType switch
            {
                "bool" or "uint8" => bytes[offset], "int8" => unchecked((sbyte)bytes[offset]),
                "uint16" => BitConverter.ToUInt16(bytes, offset), "int16" => BitConverter.ToInt16(bytes, offset),
                "uint32" => BitConverter.ToUInt32(bytes, offset), "int32" => BitConverter.ToInt32(bytes, offset),
                "uint64" => BitConverter.ToUInt64(bytes, offset), "int64" => BitConverter.ToInt64(bytes, offset),
                "float32" => BitConverter.ToSingle(bytes, offset), "float64" => BitConverter.ToDouble(bytes, offset),
                _ => throw new NotSupportedException($"Data type '{dataType}' is not supported.")
            };
        }
        return values;
    }

    private static void Encode(byte[] bytes, int offset, string dataType, double value)
    {
        switch (dataType)
        {
            case "bool": bytes[offset] = value == 0 ? (byte)0 : (byte)1; break;
            case "uint8": bytes[offset] = (byte)Math.Clamp(Math.Round(value), 0, byte.MaxValue); break;
            case "int8": bytes[offset] = unchecked((byte)(sbyte)Math.Clamp(Math.Round(value), sbyte.MinValue, sbyte.MaxValue)); break;
            case "uint16": BitConverter.GetBytes((ushort)Math.Clamp(Math.Round(value), 0, ushort.MaxValue)).CopyTo(bytes, offset); break;
            case "int16": BitConverter.GetBytes((short)Math.Clamp(Math.Round(value), short.MinValue, short.MaxValue)).CopyTo(bytes, offset); break;
            case "uint32": BitConverter.GetBytes((uint)Math.Clamp(Math.Round(value), 0, uint.MaxValue)).CopyTo(bytes, offset); break;
            case "int32": BitConverter.GetBytes((int)Math.Clamp(Math.Round(value), int.MinValue, int.MaxValue)).CopyTo(bytes, offset); break;
            case "uint64": BitConverter.GetBytes((ulong)Math.Clamp(Math.Round(value), 0, ulong.MaxValue)).CopyTo(bytes, offset); break;
            case "int64": BitConverter.GetBytes((long)Math.Clamp(Math.Round(value), long.MinValue, long.MaxValue)).CopyTo(bytes, offset); break;
            case "float32": BitConverter.GetBytes((float)value).CopyTo(bytes, offset); break;
            case "float64": BitConverter.GetBytes(value).CopyTo(bytes, offset); break;
            default: throw new NotSupportedException($"Data type '{dataType}' is not supported.");
        }
    }
}
