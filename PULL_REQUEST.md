# Fix Blosc1 frame interoperability with C-Blosc, numcodecs and zarrs

## Problem

A 32 KiB UInt16 chunk written by Zarr.NET at `d7f500e` passed a local
round trip but failed in numcodecs with decompression error `-1`. The
writer emitted format 1 and set `0x10` on split blocks. The
[Blosc chunk format](https://blosc.org/c-blosc2/format/chunk_format.html)
defines that bit as disabling splitting. [C-Blosc](https://github.com/Blosc/c-blosc/blob/main/blosc/blosc.c)
also treats short final blocks as a single stream.

The reader guessed stream counts from the shuffle setting. That could lose
data from valid unshuffled split blocks. It also accepted incomplete LZ4
output. The zlib path used raw DEFLATE, which failed on standard zlib streams.

## Changes

- Write format 2 with compressor format 1. The original UInt16 example now starts with `02 01 21 02`.
- Honor split eligibility, short tails, partial elements, raw streams and whole-chunk copies.
- Validate offsets and lengths, including blocks stored out of order by parallel writers. Reject incomplete decompression and unsupported bitshuffle encoding.
- Use zlib framing and keep a separate read path for recognizable chunks from the previous writer.

The public API and runtime dependencies are unchanged. Existing chunks are
never rewritten automatically. The codec cannot verify every kind of damage
because Blosc1 has no general checksum. See [compatibility notes](docs/INTEROPERABILITY.md).

## Verification

On macOS arm64, 28 of 38 regression tests failed on a clean copy of the
original revision. All 38 passed with this change. All 717 live comparisons
passed byte-for-byte in both directions. I also checked 192 chunks from
the previous writer and four UInt16 shapes with standalone Rust zarrs.

```sh
dotnet test Zarr.NET.sln -c Release
python tests/check_blosc.py --zarrs
```

## Scope

This PR covers Blosc chunk bytes. The array tests use Python-created
metadata. The OME writer's v3 shuffle spelling and filesystem buffering
are separate follow-ups. Windows and Linux remain unverified.
