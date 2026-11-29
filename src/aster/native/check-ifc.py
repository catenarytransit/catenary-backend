#!/usr/bin/env python3
"""Exercise the real native separator on a shuffled grid and malformed input."""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import random
import struct
import subprocess
import tempfile


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("executable", type=Path)
    args = parser.parse_args()
    exe = args.executable.resolve()
    with tempfile.TemporaryDirectory(prefix="aster-ifc-check-") as directory:
        root = Path(directory)
        source = root / "input"
        source.mkdir()
        width, height = 19, 17
        count = width * height
        shuffled = list(range(count))
        random.Random(17).shuffle(shuffled)
        inverse = [0] * count
        for index, original in enumerate(shuffled):
            inverse[original] = index
        with (source / "nodes.bin").open("wb") as file:
            for original in shuffled:
                row, column = divmod(original, width)
                file.write(struct.pack("<ddIIII", 50 + row * .001, 8 + column * .001, original, 0, 0, 0))
        arcs = []
        for row in range(height):
            for column in range(width):
                node = row * width + column
                for target in ([node + 1] if column + 1 < width else []) + ([node + width] if row + 1 < height else []):
                    arcs.append((inverse[node], inverse[target]))
        # Partition projection must tolerate one-way input, loops and duplicates
        # without changing the directed routing file in place.
        with (source / "arcs.bin").open("wb") as file:
            for a, b in arcs + arcs[:5] + [(0, 0)]:
                file.write(struct.pack("<IIIIIIII", a, b, 10, 10, 10000, 0, 0, 0))
        before = hashlib.sha256((source / "arcs.bin").read_bytes()).digest()
        output = root / "order"
        command = [str(exe), "--input", str(source), "--output", str(output), "--leaf-size", "32", "--threads", "1"]
        subprocess.run(command, check=True)
        order = [x[0] for x in struct.iter_unpack("<I", (output / "order.u32").read_bytes())]
        bounds = [x[0] for x in struct.iter_unpack("<I", (output / "partitions.u32").read_bytes())]
        assert sorted(order) == list(range(count)), "not a complete permutation"
        assert bounds[0] == 0 and bounds[-1] == count
        assert all(0 < b - a <= 32 for a, b in zip(bounds, bounds[1:])), "invalid leaves"
        metadata = json.loads((output / "metadata.json").read_text())
        assert metadata["ifc_cut_count"] > 0, "real separator was not called"
        assert metadata["ifc_revision"] == "f3730a164dfd2731914a51a5be791a22e8265f72"
        assert hashlib.sha256((source / "arcs.bin").read_bytes()).digest() == before
        partitions = [0] * count
        for part, (a, b) in enumerate(zip(bounds, bounds[1:])):
            for node in order[a:b]:
                partitions[node] = part
        cut = sum(partitions[a] != partitions[b] for a, b in arcs)
        shuffled_cut = sum(a // 32 != b // 32 for a, b in arcs)
        assert cut < shuffled_cut, "partitioning did not improve shuffled grid locality"
        # Reproducibility of the supported single-thread configuration.
        repeat = root / "repeat"
        again = list(command)
        again[4] = str(repeat)
        subprocess.run(again, check=True)
        assert (repeat / "order.u32").read_bytes() == (output / "order.u32").read_bytes()
        assert (repeat / "partitions.u32").read_bytes() == (output / "partitions.u32").read_bytes()
        bad = root / "bad"
        bad.mkdir()
        (bad / "nodes.bin").write_bytes((source / "nodes.bin").read_bytes())
        (bad / "arcs.bin").write_bytes(struct.pack("<IIIIIIII", 0, count, 1, 1, 1, 0, 0, 0))
        rejected = subprocess.run([str(exe), "--input", str(bad), "--output", str(root / "bad-order")], capture_output=True, text=True)
        assert rejected.returncode != 0 and "invalid input arc endpoint" in rejected.stderr
        (bad / "nodes.bin").write_bytes(b"truncated")
        rejected = subprocess.run([str(exe), "--input", str(bad), "--output", str(root / "bad-order")], capture_output=True, text=True)
        assert rejected.returncode != 0
        print(f"IFC checks passed: {count} nodes, {metadata['ifc_cut_count']} cuts, {len(bounds)-1} leaves; crossing edges {shuffled_cut} -> {cut}")


if __name__ == "__main__":
    main()
