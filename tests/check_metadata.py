"""Exercise unmodified OME-Zarr writer metadata and read Python-generated arrays."""
from pathlib import Path
import subprocess
import tempfile

import numpy as np
import zarr
from numcodecs import Blosc

PROBE = """#:property PublishAot=false
#:project PROJECT_PATH
using ZarrNET.Core;
using ZarrNET.Core.Zarr;
using ZarrNET.Core.Zarr.Store;

foreach (string path in Directory.EnumerateFiles(".", "*.raw"))
{
    var name = Path.GetFileNameWithoutExtension(path);
    var parts = name.Split('-');
    var image = new BioImageDescriptor(25, 17, new ZCT(3, 1, 1))
    {
        DataType = parts[0], ChunkX = 24, ChunkY = 16, ChunkZ = 2,
        PhysicalSizeZ = 3, PhysicalSizeY = 0.5, PhysicalSizeX = 0.25,
        Compression = parts[1] == "blosc" ? ZarrCompression.BloscLz4 : ZarrCompression.None
    };
    var raw = File.ReadAllBytes(path);
    if (parts[1] != "v2")
    {
        await using var writer = await OmeZarrWriter.CreateAsync(name + ".net", image);
        await writer.WritePixelDataAsync(raw);
    }

    await using var store = new LocalFileSystemStore(name + ".python");
    var group = await ZarrGroup.OpenRootAsync(store);
    var array = await group.OpenArrayAsync("0");
    var decoded = await array.ReadRegionAsync(new long[5], image.Shape);
    if (!decoded.SequenceEqual(raw)) throw new InvalidDataException(name);
    // Change the first voxel so a skipped write cannot pass the independent check.
    Array.Clear(raw, 0, array.Metadata.DataType.ElementSize);
    await array.WriteRegionAsync(new long[5], image.Shape, raw);
}
"""


def check(root):
    project = Path(__file__).resolve().parents[1] / "Zarr.NET.csproj"
    (root / "Probe.cs").write_text(PROBE.replace("PROJECT_PATH", str(project)))
    shape = (1, 1, 3, 17, 25)
    chunks = (1, 1, 2, 16, 24)
    types = ["uint16", "uint8", "int16", "uint32", "float32", "float64",
             "complex64", "complex128", "bool"]
    cases = {}
    for dtype in types:
        data = (np.arange(np.prod(shape)) % 127 + 1).astype(dtype).reshape(shape)
        if data.dtype.kind == "c":
            data.imag = -data.real
        # The last chunk contains a single voxel. Leave it absent in Python.
        data.flat[-1] = 0
        for mode in ["blosc", "none", "v2"]:
            name = f"{dtype}-{mode}"
            path = root / (name + ".python")
            version = 2 if mode == "v2" else 3
            group = zarr.create_group(store=str(path), zarr_format=version)
            codecs = []
            if mode == "blosc":
                codecs = [zarr.codecs.BloscCodec(typesize=data.itemsize, cname="lz4", shuffle="shuffle")]
            if mode == "v2":
                codecs = [Blosc(cname="lz4", shuffle=1)]
            a = group.create_array("0", shape=shape, chunks=chunks, dtype=dtype, compressors=codecs)
            a[:] = data
            last = "0.0.1.1.1" if version == 2 else "c/0/0/1/1/1"
            (path / "0" / last).unlink(missing_ok=True)
            data.tofile(root / (name + ".raw"))
            cases[name] = data

    subprocess.run(["dotnet", "run", "--file", "Probe.cs", "-c", "Release"], cwd=root, check=True)
    for name, data in cases.items():
        for source in (["python"] if name.endswith("-v2") else ["net", "python"]):
            path = root / f"{name}.{source}" / "0"
            a = zarr.open_array(str(path), mode="r")
            if a.shape != shape or a.chunks != chunks or a.dtype != data.dtype:
                raise ValueError(f"Wrong metadata for {path}")
            expected = data.copy()
            if source == "python":
                expected.flat[0] = 0
            if a[:].tobytes() != expected.tobytes():
                raise ValueError(f"Wrong data for {path}")
            if source == "net":
                (path / "c/0/0/1/1/1").unlink()
                if a[:].tobytes() != data.tobytes():
                    raise ValueError(f"Wrong missing chunk for {path}")
    print(f"{len(cases)} metadata cases passed in both directions")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as directory:
        check(Path(directory))
