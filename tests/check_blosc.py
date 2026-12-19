"""Optional byte-for-byte interoperability check. Requires .NET 10 and numcodecs."""
from itertools import product
from pathlib import Path
import argparse
import random
import subprocess
import tempfile

from numcodecs import blosc

# Run one file-based .NET app for all cases. Both writers use the same raw input.
PROBE = """#:property PublishAot=false
#:project PROJECT_PATH
using ZarrNET;

foreach (string path in Directory.EnumerateFiles(".", "*.raw"))
{
    var fields = Path.GetFileNameWithoutExtension(path).Split('-');
    var codec = new BloscCodec(fields[0], 5, (BloscShuffle)int.Parse(fields[1]),
        int.Parse(fields[2]), int.Parse(fields[3]));
    var raw = File.ReadAllBytes(path);
    var decoded = await codec.DecodeAsync(File.ReadAllBytes(path + ".reference"));
    if (!raw.SequenceEqual(decoded)) throw new InvalidDataException(path);
    var frame = await codec.EncodeAsync(raw);
    decoded = await codec.DecodeAsync(frame);
    if (!raw.SequenceEqual(decoded)) throw new InvalidDataException(path);
    File.WriteAllBytes(path + ".net", frame);
}
"""


def zarr_cases(root):
    import numpy as np
    import zarr
    import zarrs

    cases = []
    for dtype in ["u1", "<u2", "<i2", "<u4", "<f4", "<f8"]:
        data = (np.arange(4 * 64 * 64) // 8).astype(dtype).reshape(4, 64, 64)
        width = data.itemsize
        codec = zarr.codecs.BloscCodec(typesize=width, cname="lz4", clevel=5, shuffle="shuffle")
        path = root / data.dtype.name
        array = zarr.create_array(store=str(path), shape=data.shape, chunks=data.shape,
                                  dtype=dtype, compressors=[codec], zarr_format=3)
        with zarr.config.set({"codec_pipeline.path": "zarrs.ZarrsCodecPipeline",
                              "codec_pipeline.strict": True}):
            rust = zarr.open_array(str(path), mode="r+")
            pipeline = rust._async_array.codec_pipeline
            if (not isinstance(pipeline, zarrs.ZarrsCodecPipeline) or pipeline.impl is None
                    or pipeline.python_impl is not None):
                raise RuntimeError("Rust codec dispatch required")
        chunk = path / "c/0/0/0"
        for name, backend in [("python", array), ("rust", rust)]:
            raw = root / f"lz4-1-{width}-0-{data.dtype.name}-{name}.raw"
            raw.write_bytes(data.tobytes())
            chunk.unlink(missing_ok=True)
            backend[:] = data
            raw.with_suffix(".raw.reference").write_bytes(chunk.read_bytes())
            cases.append((raw, chunk, backend))
    return cases


def check(root, with_zarrs):
    project = Path(__file__).resolve().parents[1] / "Zarr.NET.csproj"
    (root / "Probe.cs").write_text(PROBE.replace("PROJECT_PATH", str(project)))
    rng = random.Random(222)
    blosc.set_nthreads(4)
    sizes = [(1, 0), (7, 128), (127, 64), (128, 0), (255, 2), (256, 256),
             (513, 255), (1037, 512), (4125, 2048), (32768, 0), (262147, 0)]
    codecs = ["lz4", "lz4hc", "zlib", "zstd"]
    widths = [1, 2, 3, 4, 8, 16, 17, 255]
    pattern = bytes(i % 7 for i in range(411))
    for codec, shuffle, width, (n, block) in product(codecs, [0, 1], widths, sizes):
        data = (pattern * ((n + 410) // 411))[:n]
        if n == 32768:
            data = rng.randbytes(n)
        if n == 262147:
            data = data[:131072] + rng.randbytes(n - 131072)
        frame = blosc.compress(data, codec.encode(), 5, shuffle, block, typesize=width)
        raw = root / f"{codec}-{shuffle}-{width}-{block}-{n}.raw"
        raw.write_bytes(data)
        raw.with_suffix(".raw.reference").write_bytes(frame)

    # Reproduce the reported little-endian UInt16 case separately from noise.
    raw = root / "lz4-1-2-0-ramp.raw"
    data = b"".join((i >> 3).to_bytes(2, "little") for i in range(16384))
    raw.write_bytes(data)
    raw.with_suffix(".raw.reference").write_bytes(blosc.compress(data, b"lz4", 5, 1, typesize=2))

    arrays = zarr_cases(root) if with_zarrs else []
    subprocess.run(["dotnet", "run", "--file", "Probe.cs", "-c", "Release"], cwd=root, check=True)
    cases = list(root.glob("*.raw"))
    for raw in cases:
        if blosc.decompress(raw.with_suffix(".raw.net").read_bytes()) != raw.read_bytes():
            raise ValueError(f"Incorrect bytes for {raw.name}")
    for raw, chunk, backend in arrays:
        chunk.write_bytes(raw.with_suffix(".raw.net").read_bytes())
        if backend[:].tobytes() != raw.read_bytes():
            raise ValueError(f"Incorrect Zarr array bytes for {raw.name}")
    print(f"{len(cases)} cases passed in both directions")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--zarrs", action="store_true", help="also check Zarr Python and Rust zarrs")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as directory:
        check(Path(directory), args.zarrs)
