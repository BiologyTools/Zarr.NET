# Blosc1 chunk interoperability

This contract covers the bytes passed to BloscCodec. It is independent of Zarr
metadata. See the [Blosc chunk format](https://blosc.org/c-blosc2/format/chunk_format.html),
[C-Blosc constants](https://github.com/Blosc/c-blosc/blob/main/blosc/blosc.h)
and [C-Blosc implementation](https://github.com/Blosc/c-blosc/blob/main/blosc/blosc.c)
(in particular `write_compression_header`, `blosc_d` and `zlib_wrap_compress`).
The reference used locally was C-Blosc 1.21.7.

* Write a 16-byte little-endian header with format 2, compressor format 1,
  element width 1–255 and exact decoded, block and stored byte counts.
  The stored count includes the header. Use a raw copy after the header
  for level zero, inputs under 128 bytes and when compression gives no saving.
* Read absolute block offsets in logical order. Parallel compressors may
  store the blocks in a different physical order. Require complete, disjoint
  blocks and exact stream lengths. Only a stream whose stored and decoded
  lengths match is raw. A missing or empty stream cannot encode zeros.
* Flag 0x10 inhibits splitting. With the flag clear, a full block splits into
  equal streams when its element width is at most 16 and each stream has at
  least 128 bytes. Short final blocks always have one stream. Shuffle and
  splitting are independent. Byte shuffle transposes complete elements in
  each block and preserves trailing bytes.
* LZ4 and LZ4HC use format ID 1, zlib uses 3 with a zlib wrapper, and
  Zstandard uses 4. Reject unsupported filters including bitshuffle on
  encode and compressed decode. A raw copy bypasses filters.

## Compatibility

At d7f500e the writer marked chunks as format 1, reversed the meaning of
0x10, split even short shuffled tails and stored raw DEFLATE under zlib.
The reader guessed stream counts and could return zeros after decode errors.
A successful self-roundtrip therefore did not establish interoperability.

Limit legacy reads to the old writer's version pair, supported compressors,
matching shuffle/split flags, ordered blocks and exact stream layout.
Never retry broken format 2 chunks as legacy. Reject ambiguous bitshuffle
data. Blosc1 has no general integrity checksum or producer identifier.
Verify recovered bytes against the original data or an external checksum
before re-encoding. Editing the two header bytes alone is unsafe.

The writer keeps the existing 256 KiB automatic target and uses split streams
for eligible byte-shuffled blocks. Other encoders may choose different block
sizes and split policies. Compare decoded bytes, even for floating-point data.
As before, `lz4hc` selects the LZ4 wire format and uses the managed LZ4 encoder.
A configured width of zero retains the library's default of one byte.
Empty input produces a header-only raw copy. C-Blosc returns zero for empty
output, which numcodecs 0.17.1 reports as an error. Use nonempty Zarr chunks.

The decoder checks structure before allocating the output. It still allocates
the entire declared decoded size for structurally valid frames. Restrict chunk
sizes at the caller when working with untrusted datasets. Bitshuffle, BloscLZ
and Snappy compression remain unsupported.

## Verification

Run the offline regression suite with the .NET 10 SDK after package restore.

```sh
dotnet test Zarr.NET.sln -c Release
```

The tests embed short numcodecs fixtures and chunks from the old writer.
For a live comparison, install numcodecs and run
`python tests/check_blosc.py`. The expanded command also exercises Python
Zarr and the Rust zarrs codec pipeline with Python fallback disabled.

```sh
python -m pip install numcodecs==0.17.1 numpy==2.5.5 zarr==3.4.2 zarrs==0.2.3
python tests/check_blosc.py --zarrs
```

On macOS arm64 with .NET SDK 10.0.203 and Python 3.12.16, all 38 .NET
tests and 717 live cases passed. The live cases include 704 combinations of
codec, filter, width and size, the 32 KiB UInt16 reproduction, and 12 array
checks across six scalar types and two backends. Both directions compare
the complete decoded bytes. The array checks use Python-created metadata.
The OME writer's separate v3 `byteshuffle` spelling issue remains open.
