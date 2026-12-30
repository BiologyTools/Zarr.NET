using System.Runtime.InteropServices;
using System.Text;
using ZarrNET.Core.Zarr;
using ZarrNET.Core.Zarr.Store;
using Xunit;

namespace ZarrNET.Tests;

public sealed class ZarrFillValueTests
{
    [Theory]
    [InlineData("bool", "true", "01")]
    [InlineData("int8", "-17", "EF")]
    [InlineData("uint8", "211", "D3")]
    [InlineData("int16", "-300", "D4FE")]
    [InlineData("uint16", "4660", "3412")]
    [InlineData("int32", "-4", "FCFFFFFF")]
    [InlineData("uint32", "16909060", "04030201")]
    [InlineData("int64", "-4", "FCFFFFFFFFFFFFFF")]
    [InlineData("uint64", "18446744073709551615", "FFFFFFFFFFFFFFFF")]
    [InlineData("float32", "1.5", "0000C03F")]
    [InlineData("float32", "-0", "00000080")]
    [InlineData("float64", "\"Infinity\"", "000000000000F07F")]
    [InlineData("float64", "\"0x7ff8000000000001\"", "010000000000F87F")]
    [InlineData("complex64", "[1.5,\"NaN\"]", "0000C03F0000C07F")]
    [InlineData("complex128", "[1,-2]", "000000000000F03F00000000000000C0")]
    [InlineData("complex64", "0", "0000000000000000")]
    [InlineData("uint16", "null", "0000")]
    public async Task ReadRegionAsync_UsesDeclaredFillValueForSupportedTypes(string dataType, string fill, string littleEndianHex)
    {
        using var workspace = new TestWorkspace();
        await using var store = new LocalFileSystemStore(workspace.Path);
        await WriteJsonAsync(store, "zarr.json", """{"zarr_format":3,"node_type":"group"}""");
        await WriteJsonAsync(store, "0/zarr.json", $$$"""
            {"zarr_format":3,"node_type":"array","shape":[3],"data_type":"{{{dataType}}}","fill_value":{{{fill}}},
             "chunk_grid":{"name":"regular","configuration":{"chunk_shape":[2]}},
             "chunk_key_encoding":{"name":"default","configuration":{"separator":"/"}},
             "codecs":[{"name":"bytes","configuration":{"endian":"little"}}]}
            """);
        var root = await ZarrGroup.OpenRootAsync(store);
        var array = await root.OpenArrayAsync("0");

        byte[] element = Convert.FromHexString(littleEndianHex);
        if (!BitConverter.IsLittleEndian)
        {
            int componentSize = array.Metadata.DataType.ByteOrderElementSize;
            for (int i = 0; i < element.Length; i += componentSize)
                Array.Reverse(element, i, componentSize);
        }
        byte[] result = await array.ReadRegionAsync([0], [3]);

        Assert.Equal<byte>([.. element, .. element, .. element], result);
    }

    [Fact]
    public async Task BigEndianV2_ReadWriteCombinesStoredPixelsAndNativeFillValues()
    {
        using var workspace = new TestWorkspace();
        await using var store = new LocalFileSystemStore(workspace.Path);
        await WriteJsonAsync(store, ".zgroup", """{"zarr_format":2}""");
        await WriteJsonAsync(store, "0/.zarray", """
            {"zarr_format":2,"shape":[2,4],"chunks":[2,2],"dtype":">u2","order":"C","fill_value":60000,
             "dimension_separator":".","filters":null,"compressor":null}
            """);
        await store.WriteAsync("0/0.0", new byte[] { 0, 1, 0, 2, 0, 3, 0, 4 });
        var root = await ZarrGroup.OpenRootAsync(store);
        var array = await root.OpenArrayAsync("0");

        byte[] initial = await array.ReadRegionAsync([0, 0], [2, 4]);
        Assert.Equal<ushort>([1, 2, 60000, 60000, 3, 4, 60000, 60000], MemoryMarshal.Cast<byte, ushort>(initial).ToArray());

        await array.WriteRegionAsync([0, 2], [1, 3], BitConverter.GetBytes((ushort)42));

        byte[] written = await array.ReadRegionAsync([0, 0], [2, 4]);
        Assert.Equal<ushort>([1, 2, 42, 60000, 3, 4, 60000, 60000], MemoryMarshal.Cast<byte, ushort>(written).ToArray());
        byte[]? materialized = await store.ReadAsync("0/0.1");
        Assert.Equal<byte>([0, 42, 0xEA, 0x60, 0xEA, 0x60, 0xEA, 0x60], Assert.IsType<byte[]>(materialized));
    }

    [Fact]
    public async Task ReadRegionAsync_ReportsInvalidFillWithArrayPath()
    {
        using var workspace = new TestWorkspace();
        await using var store = new LocalFileSystemStore(workspace.Path);
        await WriteJsonAsync(store, ".zgroup", """{"zarr_format":2}""");
        await WriteJsonAsync(store, "labels/.zarray", """
            {"zarr_format":2,"shape":[2],"chunks":[2],"dtype":"|u1","order":"C","fill_value":300,
             "dimension_separator":".","filters":null,"compressor":null}
            """);
        var root = await ZarrGroup.OpenRootAsync(store);

        var error = await Assert.ThrowsAsync<InvalidDataException>(() => root.OpenArrayAsync("labels"));
        Assert.Contains("labels", error.Message);
        Assert.Contains("fill_value", error.Message);
    }

    private static Task WriteJsonAsync(IZarrStore store, string key, string json) =>
        store.WriteAsync(key, Encoding.UTF8.GetBytes(json));
}
