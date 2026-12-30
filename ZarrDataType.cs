using System.Globalization;
using System.Text.Json;

namespace ZarrNET;

/// <summary>
/// Typed representation of a Zarr v3 data type string (e.g. "uint8", "float32", "complex64").
/// Resolves element size in bytes and provides type classification used
/// by the codec pipeline for byte-order handling.
/// </summary>
public sealed class ZarrDataType
{
    public string TypeString { get; }
    public int    ElementSize { get; }
    public int    ByteOrderElementSize { get; }
    public bool   IsFloat     { get; }
    public bool   IsInteger   { get; }
    public bool   IsComplex   { get; }
    public bool   IsSigned    { get; }

    private ZarrDataType(
        string typeString,
        int elementSize,
        int byteOrderElementSize,
        bool isFloat,
        bool isComplex,
        bool isSigned)
    {
        TypeString           = typeString;
        ElementSize          = elementSize;
        ByteOrderElementSize = byteOrderElementSize;
        IsFloat              = isFloat;
        IsComplex            = isComplex;
        IsInteger            = !isFloat && !isComplex;
        IsSigned             = isSigned;
    }

    private static ZarrDataType Numeric(
        string typeString,
        int elementSize,
        bool isFloat,
        bool isSigned)
        => new(
            typeString,
            elementSize,
            byteOrderElementSize: elementSize,
            isFloat,
            isComplex: false,
            isSigned);

    private static ZarrDataType Complex(
        string typeString,
        int elementSize,
        int componentSize)
        => new(
            typeString,
            elementSize,
            byteOrderElementSize: componentSize,
            isFloat: false,
            isComplex: true,
            isSigned: true);

    // -------------------------------------------------------------------------
    // Parsing
    // -------------------------------------------------------------------------

    public static ZarrDataType Parse(string typeString)
    {
        return typeString switch
        {
            "bool"       => Numeric(typeString, 1, isFloat: false, isSigned: false),
            "int8"       => Numeric(typeString, 1, isFloat: false, isSigned: true),
            "uint8"      => Numeric(typeString, 1, isFloat: false, isSigned: false),
            "int16"      => Numeric(typeString, 2, isFloat: false, isSigned: true),
            "uint16"     => Numeric(typeString, 2, isFloat: false, isSigned: false),
            "int32"      => Numeric(typeString, 4, isFloat: false, isSigned: true),
            "uint32"     => Numeric(typeString, 4, isFloat: false, isSigned: false),
            "int64"      => Numeric(typeString, 8, isFloat: false, isSigned: true),
            "uint64"     => Numeric(typeString, 8, isFloat: false, isSigned: false),
            "float32"    => Numeric(typeString, 4, isFloat: true,  isSigned: true),
            "float64"    => Numeric(typeString, 8, isFloat: true,  isSigned: true),
            "complex64"  => Complex(typeString, 8, componentSize: 4),
            "complex128" => Complex(typeString, 16, componentSize: 8),
            _ => throw new NotSupportedException($"Unsupported Zarr data type: '{typeString}'")
        };
    }

    // Decoded chunks use host byte order, including each component of a complex value.
    internal byte[] EncodeFillElement(JsonElement value) => TypeString switch
    {
        "bool" => [(byte)(ReadBooleanFillValue(value) ? 1 : 0)],
        "int8" => [unchecked((byte)value.GetSByte())],
        "uint8" => [value.GetByte()],
        "int16" => BitConverter.GetBytes(value.GetInt16()),
        "uint16" => BitConverter.GetBytes(value.GetUInt16()),
        "int32" => BitConverter.GetBytes(value.GetInt32()),
        "uint32" => BitConverter.GetBytes(value.GetUInt32()),
        "int64" => BitConverter.GetBytes(value.GetInt64()),
        "uint64" => BitConverter.GetBytes(value.GetUInt64()),
        "float32" => BitConverter.GetBytes(ReadFloat32Bits(value)),
        "float64" => BitConverter.GetBytes(ReadFloat64Bits(value)),
        "complex64" or "complex128" => EncodeComplexFillElement(value),
        _ => throw new NotSupportedException($"Unsupported Zarr fill data type '{TypeString}'.")
    };

    internal static bool ReadBooleanFillValue(JsonElement value) => value.ValueKind switch
    {
        JsonValueKind.True => true,
        JsonValueKind.False => false,
        // Existing stores can represent Boolean fill values as zero or one.
        JsonValueKind.Number when value.TryGetByte(out byte number) && number <= 1 => number == 1,
        _ => throw new FormatException("Expected a Boolean fill value.")
    };

    private byte[] EncodeComplexFillElement(JsonElement value)
    {
        // Older Zarr.NET exports wrote a scalar zero for complex arrays.
        bool scalar = value.ValueKind == JsonValueKind.Number;
        if (!scalar && (value.ValueKind != JsonValueKind.Array || value.GetArrayLength() != 2))
            throw new FormatException("Expected the real and imaginary components of a complex fill value.");

        var element = new byte[ElementSize];
        if (ByteOrderElementSize == sizeof(float))
        {
            BitConverter.TryWriteBytes(element, ReadFloat32Bits(scalar ? value : value[0]));
            if (!scalar)
                BitConverter.TryWriteBytes(element.AsSpan(sizeof(float)), ReadFloat32Bits(value[1]));
        }
        else
        {
            BitConverter.TryWriteBytes(element, ReadFloat64Bits(scalar ? value : value[0]));
            if (!scalar)
                BitConverter.TryWriteBytes(element.AsSpan(sizeof(double)), ReadFloat64Bits(value[1]));
        }
        return element;
    }

    private static uint ReadFloat32Bits(JsonElement value)
    {
        if (value.ValueKind == JsonValueKind.Number)
            return BitConverter.SingleToUInt32Bits(value.GetSingle());
        return value.GetString() switch
        {
            "Infinity" => 0x7f800000,
            "-Infinity" => 0xff800000,
            "NaN" => 0x7fc00000,
            string hex when hex.StartsWith("0x", StringComparison.Ordinal) =>
                uint.Parse(hex.AsSpan(2), NumberStyles.AllowHexSpecifier, CultureInfo.InvariantCulture),
            _ => throw new FormatException("Expected a float32 fill value.")
        };
    }

    private static ulong ReadFloat64Bits(JsonElement value)
    {
        if (value.ValueKind == JsonValueKind.Number)
            return BitConverter.DoubleToUInt64Bits(value.GetDouble());
        return value.GetString() switch
        {
            "Infinity" => 0x7ff0000000000000,
            "-Infinity" => 0xfff0000000000000,
            "NaN" => 0x7ff8000000000000,
            string hex when hex.StartsWith("0x", StringComparison.Ordinal) =>
                ulong.Parse(hex.AsSpan(2), NumberStyles.AllowHexSpecifier, CultureInfo.InvariantCulture),
            _ => throw new FormatException("Expected a float64 fill value.")
        };
    }

    public override string ToString() => TypeString;
}
