using System.Buffers.Binary;
using Xunit;

namespace ZarrNET.Tests;

public sealed class BloscCodecTests
{
    [Fact]
    public async Task DecodeAsync_DecodesLz4BitShuffle_UInt16()
    {
        const string encoded =
            "AgEkAgAIAAAACAAARgAAABQAAAAcAAAAH6oBAGwfzAEAbB/wAQBsHwABAP//aVAAAAAAAA4AAAAfAAEA////6lAAAAAAAA==";
        var expected = new byte[2048];

        for (int element = 0; element < 1024; element++)
        {
            var value = (ushort)(element % 8);
            expected[element * 2] = (byte)value;
            expected[element * 2 + 1] = (byte)(value >> 8);
        }

        var actual = await new BloscCodec().DecodeAsync(Convert.FromBase64String(encoded));

        Assert.Equal(expected, actual);
    }

    [Fact]
    public async Task DecodeAsync_DecodesLz4BitShuffle_Byte()
    {
        const string encoded =
            "AgEkAQAEAAAABAAAOAAAABQAAAAgAAAAH6oBAGwfzAEAbB/wAQBsLwD/AgBsDwEA/+hQAAAAAAA=";
        var expected = Enumerable.Range(0, 1024)
            .Select(index => (byte)(index % 16))
            .ToArray();

        var actual = await new BloscCodec().DecodeAsync(Convert.FromBase64String(encoded));

        Assert.Equal(expected, actual);
    }

    [Theory]
    [InlineData("lz4")]
    [InlineData("zstd")]
    [InlineData("zlib")]
    public async Task DecodeAsync_RejectsTruncatedFrame(string codecName)
    {
        var codec = new BloscCodec(cname: codecName, typesize: 2, blocksize: 256);
        byte[] expected = Enumerable.Range(0, 2048).Select(i => (byte)(i % 16)).ToArray();
        byte[] encoded = await codec.EncodeAsync(expected);
        Assert.Equal(expected, await codec.DecodeAsync(encoded));

        var error = await Assert.ThrowsAsync<InvalidDataException>(() => codec.DecodeAsync(encoded[..^1]));
        Assert.Contains("truncated", error.Message, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public async Task DecodeAsync_RejectsStreamPastBlockEnd()
    {
        // Keep the frame length valid while declaring more stream bytes than the block contains.
        byte[] frame = SingleStream([0x00]);
        BinaryPrimitives.WriteInt32LittleEndian(frame.AsSpan(20), 8);

        await Assert.ThrowsAsync<InvalidDataException>(() => new BloscCodec().DecodeAsync(frame));
    }

    [Theory]
    [InlineData((byte)0x20)]
    [InlineData((byte)0x80)]
    public async Task DecodeAsync_RejectsInvalidCompressedPayload(byte flags)
    {
        byte[] frame = SingleStream([0xff], flags);

        await Assert.ThrowsAsync<InvalidDataException>(() => new BloscCodec().DecodeAsync(frame));
    }

    [Fact]
    public async Task DecodeAsync_RejectsBlockOffsetInsideTable()
    {
        byte[] frame = SingleStream([0x00]);
        BinaryPrimitives.WriteInt32LittleEndian(frame.AsSpan(16), 16);

        await Assert.ThrowsAsync<InvalidDataException>(() => new BloscCodec().DecodeAsync(frame));
    }

    [Fact]
    public async Task DecodeAsync_DecodesRawFrameAndRejectsShortPayload()
    {
        byte[] expected = [10, 20, 30, 40, 50, 60, 70, 80];
        byte[] frame = new byte[16 + expected.Length];
        frame[0] = 2;
        frame[1] = 1;
        frame[2] = 0x22; // LZ4 with the raw-copy flag.
        frame[3] = 1;
        BinaryPrimitives.WriteInt32LittleEndian(frame.AsSpan(4), expected.Length);
        BinaryPrimitives.WriteInt32LittleEndian(frame.AsSpan(8), expected.Length);
        BinaryPrimitives.WriteInt32LittleEndian(frame.AsSpan(12), frame.Length);
        expected.CopyTo(frame, 16);

        var codec = new BloscCodec();
        Assert.Equal(expected, await codec.DecodeAsync(frame));
        await Assert.ThrowsAsync<InvalidDataException>(() => codec.DecodeAsync(frame[..^1]));
    }

    [Fact]
    public async Task DecodeAsync_DecodesExplicitZeroStream()
    {
        byte[] frame = SingleStream([]);

        Assert.Equal(new byte[8], await new BloscCodec().DecodeAsync(frame));
    }

    [Fact]
    public async Task EncodeAsync_WritesStandardSplitStreamsForEligibleBlocks()
    {
        byte[] expected = Enumerable.Range(0, 1032).Select(i => (byte)(i % 16)).ToArray();
        var codec = new BloscCodec(cname: "lz4", typesize: 2, blocksize: 257);
        byte[] frame = await codec.EncodeAsync(expected);

        Assert.Equal(2, frame[0]);
        Assert.Equal(0x21, frame[2]);  // LZ4, split eligible full blocks, byte shuffle.
        int blockSize = BinaryPrimitives.ReadInt32LittleEndian(frame.AsSpan(8));
        Assert.Equal(256, blockSize);
        int blocks = (expected.Length - 1) / blockSize + 1;
        for (int i = 0; i < blocks; i++)
        {
            int start = BinaryPrimitives.ReadInt32LittleEndian(frame.AsSpan(16 + 4 * i));
            int end = i == blocks - 1 ? frame.Length : BinaryPrimitives.ReadInt32LittleEndian(frame.AsSpan(20 + 4 * i));
            int position = start;
            int streams = i == blocks - 1 ? 1 : 2;
            for (int stream = 0; stream < streams; stream++)
            {
                int stored = BinaryPrimitives.ReadInt32LittleEndian(frame.AsSpan(position));
                Assert.True(stored >= 0);
                position += 4 + stored;
            }
            Assert.Equal(end, position);
        }
        Assert.Equal(expected, await codec.DecodeAsync(frame));
    }

    [Fact]
    public async Task DecodeAsync_AcceptsLegacyZarrNetSplitFrames()
    {
        byte[] frame =
        [
            1, 1, 0x31, 2, // An older writer set the no-split bit on split blocks.
            6, 0, 0, 0, 6, 0, 0, 0, 34, 0, 0, 0,
            20, 0, 0, 0,
            3, 0, 0, 0, 1, 2, 3,
            3, 0, 0, 0, 4, 5, 6
        ];
        byte[] decoded = await new BloscCodec().DecodeAsync(frame);
        Assert.Equal<byte>([1, 4, 2, 5, 3, 6], decoded);
    }

    private static byte[] SingleStream(byte[] payload, byte flags = 0x20)
    {
        var frame = new byte[24 + payload.Length];
        frame[0] = 2;
        frame[1] = 1;
        frame[2] = flags;
        frame[3] = 1;
        BinaryPrimitives.WriteInt32LittleEndian(frame.AsSpan(4), 8);
        BinaryPrimitives.WriteInt32LittleEndian(frame.AsSpan(8), 8);
        BinaryPrimitives.WriteInt32LittleEndian(frame.AsSpan(12), frame.Length);
        BinaryPrimitives.WriteInt32LittleEndian(frame.AsSpan(16), 20);
        BinaryPrimitives.WriteInt32LittleEndian(frame.AsSpan(20), payload.Length);
        payload.CopyTo(frame, 24);
        return frame;
    }
}
