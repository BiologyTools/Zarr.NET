# Zarr interoperability

## Blosc1 chunks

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
  Zstandard uses 4. Bitshuffle decoding is supported for complete groups
  of eight elements; bitshuffle encoding is unsupported. A raw copy bypasses filters.

### Compatibility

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
sizes at the caller when working with untrusted datasets. BloscLZ and Snappy
compression remain unsupported.

### Frame verification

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
frame tests and 717 live cases passed. The live cases include 704 combinations of
codec, filter, width and size, the 32 KiB UInt16 reproduction, and 12 array
checks across six scalar types and two backends. Both directions compare
the complete decoded bytes. The array checks use Python-created metadata.
The writer checks below exercise Zarr.NET-generated metadata.

## Zarr metadata contract

The [v3 Blosc specification](https://zarr-specs.readthedocs.io/en/latest/v3/codecs/blosc/index.html)
names the modes `noshuffle`, `shuffle` and `bitshuffle`. Write `shuffle` for
byte shuffle, explicitly recording the stride in bytes. Read the previous
`byteshuffle` alias and the previously accepted numeric modes 0, 1 and 2
for compatibility. Reject missing or unknown modes instead of guessing.
Require a positive representable stride when shuffling. A no-shuffle
configuration may omit the stride. Bitshuffle metadata enables decoding
of supported Blosc frames; encoding remains unsupported.

[Zarr v2](https://zarr-specs.readthedocs.io/en/latest/v2/v2.0.html) uses
numeric compressor settings in `.zarray`. For unfiltered fixed-width data,
derive the Blosc stride from the dtype on write. Mode -1 selects bitshuffle
for single-byte elements and byte shuffle otherwise, as in numcodecs.
Decoding still uses the stored Blosc header. Opening a store never rewrites
its metadata.

### Writer changes since eb6f1ac and remaining limitations

* The writer used numeric zero for every type. The [v3 fill value rules](https://zarr-specs.readthedocs.io/en/latest/v3/data-types/index.html)
  require `false` for boolean zero and `[0, 0]` for complex zero. Python
  Zarr 3.4.2 rejects scalar zero for complex arrays.
* The writer repeated the physical scale on each dataset and its parent.
  [OME-Zarr 0.5 section 2.4](https://ngff.openmicroscopy.org/0.5/) composes
  these transforms. Record spacing once per level, including the XY
  downsample factor. Preserve both transforms when reading existing data.
  Check calibration against the original acquisition before correcting old
  datasets. Two scales can be intentional.
* The writer's regular chunk grid, default slash keys, TCZYX axis order,
  matching dimension names and little-endian bytes before Blosc agree with
  the [v3 core](https://zarr-specs.readthedocs.io/en/latest/v3/core/index.html)
  and [bytes codec](https://zarr-specs.readthedocs.io/en/latest/v3/codecs/bytes/index.html).
* The array reader still discards nonzero fill values and
  supplies zero for absent chunks, including during partial writes. Avoid
  sparse arrays with nonzero fill until the array read/write paths support
  them. The OME writer produces zero-filled arrays. General validation of
  codec ordering, dimension ranks, v2 filters and Fortran order remains
  outside this writer correction.

### Metadata verification

Run `python tests/check_metadata.py` with the Python environment above.
Before these changes, Python failed to open the UInt16 OME array because
the shuffle name was invalid. The new test compares every decoded byte for
27 combinations of nine dtypes and three storage configurations. It covers
Blosc/LZ4 and uncompressed v3 arrays from both writers, plus Python-created
v2 Blosc arrays. It removes the last single-voxel edge chunk to check zero
fill and changes a voxel on writeback to detect skipped writes.

On macOS arm64 all 27 combinations passed. In a separate check, standalone
Rust zarrs 0.23.15 read, wrote and copied UInt16 data using unmodified
Zarr.NET metadata at ZYX chunk sizes 2 × 16 × 24, 4 × 64 × 64 and
8 × 128 × 128. Zarr.NET verified both Rust outputs byte-for-byte.
