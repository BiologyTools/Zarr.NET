using System.Buffers.Binary;
using Xunit;
using ZarrNET;

public class BloscCodecTests
{
    private static byte[] Pattern(int length) =>
        Enumerable.Range(0, length).Select(i => (byte)(i % 4)).ToArray();

    private static int IntAt(byte[] frame, int offset) =>
        BinaryPrimitives.ReadInt32LittleEndian(frame.AsSpan(offset));

    [Fact]
    public async Task WritesSplitUInt16Frame()
    {
        var raw = new byte[32768];
        for (int i = 0; i < raw.Length / 2; i++)
            BinaryPrimitives.WriteUInt16LittleEndian(raw.AsSpan(2 * i), (ushort)(i >> 3));

        var codec = new BloscCodec(typesize: 2);
        var frame = await codec.EncodeAsync(raw);
        Assert.Equal("02012102", Convert.ToHexString(frame[..4]));
        Assert.Equal(raw.Length, IntAt(frame, 4));
        Assert.Equal(raw.Length, IntAt(frame, 8));
        Assert.Equal(frame.Length, IntAt(frame, 12));
        Assert.Equal(20, IntAt(frame, 16));
        int second = 24 + IntAt(frame, 20);
        Assert.Equal(frame.Length, second + 4 + IntAt(frame, second));
        Assert.Equal(raw, await codec.DecodeAsync(frame));
    }

    // numcodecs 0.17.1, blosc.compress(bytes(i%4 for i in range(n)),
    // cname, 5, shuffle, 256, typesize=2), one thread.
    private const string Split = "02012102000100000001000034000000140000000c0000002f00020200665002000200020c0000002f0103020066500301030103";

    [Theory]
    [InlineData(256, Split)] // lz4hc, shuffle
    [InlineData(513, "02012002010200000002000051000000180000004c00000016000000cf0001020300010203000102030c00dc50030001020316000000cf0001020300010203000102030c00dc5003000102030100000000")] // lz4, no shuffle
    [InlineData(256, "02016102000100000001000036000000140000000d000000785e63606218500800208000810d000000785e6364661c50080040c00101")] // zlib
    [InlineData(513, "020191020102000000010000570000001c00000037000000520000001700000028b52ffd6000006d0000200002010302001ba478973a2c1700000028b52ffd6000006d0000200002010302001ba478973a2c0100000000")] // zstd
    [InlineData(7, "0201330207000000060000001700000000010203000102")] // memcpy
    public async Task ReadsNumcodecs(int length, string hex) =>
        Assert.Equal(Pattern(length), await new BloscCodec().DecodeAsync(Convert.FromHexString(hex)));

    [Theory] // d7f500e, typesize 2, blocksize 256, shuffled, odd tail
    [InlineData("0101310207010000000100004700000018000000380000000C0000002F00020200665002000200020C0000002F0103020066500301030103040000000001020303000000000102")]
    [InlineData("0101710207010000000100003D000000180000002E0000000700000063606218500800070000006364661C500800040000000001020303000000000102")]
    [InlineData("0101910207010000000100005300000018000000440000001200000028B52FFD20804D00001000020100BBD461011200000028B52FFD20804D00001001030100BBD46101040000000001020303000000000102")]
    public async Task ReadsOldWriter(string hex) =>
        Assert.Equal(Pattern(263), await new BloscCodec().DecodeAsync(Convert.FromHexString(hex)));

    [Theory]
    [InlineData("lz4", 1)]
    [InlineData("lz4hc", 2)]
    [InlineData("zlib", 4)]
    [InlineData("zstd", 8)]
    public async Task LastShortBlockIsOneStream(string name, int width)
    {
        var codec = new BloscCodec(name, typesize: width, blocksize: 1024);
        var raw = Pattern(2048 + 11);
        var frame = await codec.EncodeAsync(raw);
        int tail = IntAt(frame, 24);
        Assert.Equal(frame.Length, tail + 4 + IntAt(frame, tail));
        Assert.Equal(raw, await codec.DecodeAsync(frame));
    }

    [Fact]
    public async Task ReadsOutOfOrderBlocks()
    {
        // C-Blosc workers may finish in any order. The short block comes first on disk.
        var frame = Convert.FromHexString("0201210201010000000100003d0000001d0000001800000001000000ff" + Split[40..]);
        var raw = Pattern(257);
        raw[^1] = 255;
        Assert.Equal(raw, await new BloscCodec().DecodeAsync(frame));
    }

    [Theory]
    [InlineData(0, 2)]
    [InlineData(7, 2)]
    [InlineData(32768, 4)]
    public async Task RawFallbackPreservesOriginalBytes(int length, int width)
    {
        var raw = new byte[length];
        new Random(41).NextBytes(raw);
        var codec = new BloscCodec(typesize: width);
        var frame = await codec.EncodeAsync(raw);
        Assert.Equal(2, frame[2] & 2);
        Assert.Equal(raw, frame[16..]);
        Assert.Equal(raw, await codec.DecodeAsync(frame));
    }

    [Theory]
    [InlineData(128, 2)]
    [InlineData(4096, 32)]
    public async Task SmallOrWideBlocksAreUnsplit(int length, int width)
    {
        var codec = new BloscCodec(typesize: width, blocksize: 8192);
        var frame = await codec.EncodeAsync(Pattern(length));
        Assert.Equal(0x10, frame[2] & 0x10);
        Assert.Equal(length, IntAt(frame, 8));
        Assert.Equal(Pattern(length), await codec.DecodeAsync(frame));
    }

    [Fact]
    public async Task RejectsUnsupportedFilterAndInvalidWidth()
    {
        await Assert.ThrowsAsync<NotSupportedException>(() =>
            new BloscCodec(shuffle: BloscShuffle.BitShuffle).EncodeAsync(Pattern(256)));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() =>
            new BloscCodec(typesize: 256).EncodeAsync(Pattern(256)));
    }

    [Fact]
    public async Task RejectsTruncatedZlibTrailerEvenWhenLengthsMatch()
    {
        var frame = Convert.FromHexString("02016102000100000001000035000000140000000d000000785e63606218500800208000810c000000785e6364661c50080040c001");
        await Assert.ThrowsAsync<InvalidDataException>(() => new BloscCodec().DecodeAsync(frame));
    }

    [Fact]
    public async Task RejectsBadLegacyAndZstdData()
    {
        var codec = new BloscCodec();
        var legacy = Convert.FromHexString(Split);
        legacy[0] = 1;
        legacy[2] = 0x31;
        legacy[20] = 0;
        await Assert.ThrowsAsync<InvalidDataException>(() => codec.DecodeAsync(legacy));

        var zstd = await new BloscCodec("zstd").EncodeAsync(Pattern(1024));
        zstd[24] ^= 0xff;
        await Assert.ThrowsAsync<InvalidDataException>(() => codec.DecodeAsync(zstd));
    }

    [Fact]
    public async Task RejectsBitshuffleOnRead()
    {
        var frame = Convert.FromHexString("0201240200010000000100004400000014000000150000001b0001001baa01000b1f000f020039500000000000130000001bff01001baa01001f00010047500000000000");
        await Assert.ThrowsAsync<NotSupportedException>(() => new BloscCodec().DecodeAsync(frame));
    }

    [Fact]
    public async Task UnshuffledDataUsesOneStreamAndLevelZeroBypassesCompression()
    {
        var raw = Pattern(1024);
        var codec = new BloscCodec(shuffle: BloscShuffle.None, typesize: 4);
        var frame = await codec.EncodeAsync(raw);
        Assert.Equal(0x30, frame[2]);
        Assert.Equal(frame.Length, 24 + IntAt(frame, 20));
        Assert.Equal(raw, await codec.DecodeAsync(frame));

        var copy = await new BloscCodec(clevel: 0, typesize: 2).EncodeAsync(raw);
        Assert.Equal(2, copy[2] & 2);
        Assert.Equal(raw, copy[16..]);
    }

    [Theory]
    [InlineData(0, 3)] // unsupported format
    [InlineData(0, 1)] // inconsistent legacy flags
    [InlineData(1, 2)] // compressor version
    [InlineData(2, 0x31)] // two streams with dont_split
    [InlineData(2, 0x29)] // reserved bit
    [InlineData(3, 0)] // invalid typesize
    [InlineData(5, 0)] // invalid nbytes
    [InlineData(9, 0)] // invalid block size
    [InlineData(12, 51)] // incorrect cbytes
    [InlineData(16, 16)] // points inside offset table
    [InlineData(20, 0)] // missing stream
    [InlineData(20, 129)] // stream exceeds frame
    [InlineData(24, 255)] // corrupt LZ4 token
    [InlineData(29, 101)] // valid LZ4, one byte too short
    public async Task RejectsMalformedFrame(int index, byte value)
    {
        var frame = Convert.FromHexString(Split);
        frame[index] = value;
        await Assert.ThrowsAsync<InvalidDataException>(() => new BloscCodec().DecodeAsync(frame));
    }
}
