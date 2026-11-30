#!/usr/bin/env python3
"""Exercise real IFC, disconnected coverage, reproducibility and invalid input."""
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
        assert metadata["geo_pos_ordering_cutter_count"] == 8, "lost an inertial direction"
        assert metadata["max_active_flow_cutters"] == 1, "flow states must be visited serially"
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
        threaded = root / "threaded"
        again[4], again[-1] = str(threaded), "2"
        subprocess.run(again, check=True)
        assert (threaded / "order.u32").read_bytes() == (output / "order.u32").read_bytes()
        assert (threaded / "partitions.u32").read_bytes() == (output / "partitions.u32").read_bytes()

        # A national graph contains islands and disconnected profile states.
        # Keep two nontrivial components and isolated nodes in one permutation;
        # IFC must process both grids, and must never invent intercomponent arcs.
        disconnected = root / "disconnected"
        disconnected.mkdir()
        isolated = 7
        total = 2 * count + isolated
        with (disconnected / "nodes.bin").open("wb") as file:
            for index in range(total):
                component, local = divmod(index, count)
                row, column = divmod(shuffled[local], width)
                file.write(struct.pack("<ddIIII", 50 + component + row * .001,
                                       8 + column * .001, index, 0, 0, 0))
        with (disconnected / "arcs.bin").open("wb") as file:
            for offset in (0, count):
                for a, b in arcs:
                    file.write(struct.pack("<IIIIIIII", a + offset, b + offset,
                                           10, 10, 10000, 0, 0, 0))
        original_arcs = (disconnected / "arcs.bin").read_bytes()
        disconnected_order = root / "disconnected-order"
        subprocess.run([str(exe), "--input", str(disconnected), "--output",
                        str(disconnected_order), "--leaf-size", "32"], check=True)
        all_nodes = [x[0] for x in struct.iter_unpack("<I", (disconnected_order / "order.u32").read_bytes())]
        all_bounds = [x[0] for x in struct.iter_unpack("<I", (disconnected_order / "partitions.u32").read_bytes())]
        assert sorted(all_nodes) == list(range(total)), "lost an island or isolated state"
        assert all_bounds[0] == 0 and all_bounds[-1] == total
        for a, b in zip(all_bounds, all_bounds[1:]):
            assert 0 < b - a <= 32
            components = {node // count if node < 2 * count else node for node in all_nodes[a:b]}
            assert len(components) == 1, "disconnected roots share a leaf"
        disconnected_meta = json.loads((disconnected_order / "metadata.json").read_text())
        assert disconnected_meta["ifc_cut_count"] >= 2, "IFC must cut both large components"
        assert (disconnected / "arcs.bin").read_bytes() == original_arcs

        # Two profile state graphs share one physical network. Duplicate level
        # states must not multiply IFC's input; a bike-only physical node must
        # still be covered. Every directed input arc remains byte-for-byte intact.
        bike = root / "bike"
        bike.mkdir()
        raw_nodes = list(struct.iter_unpack("<ddIIII", (source / "nodes.bin").read_bytes()))
        with (bike / "nodes.bin").open("wb") as file:
            for lat, lon, native, _, flags, reserved in raw_nodes:
                for state in (0, 37):
                    file.write(struct.pack("<ddIIII", lat, lon, native, state, flags, reserved))
            file.write(struct.pack("<ddIIII", 50.5, 8.5, count + 10, 0, 0, 0))
        with (bike / "arcs.bin").open("wb") as file:
            for a, b in arcs:
                for state in (0, 1):
                    file.write(struct.pack("<IIIIIIII", 2*a + state, 2*b + state, 7, 7, 7000, 0, 0, 0))
            file.write(struct.pack("<IIIIIIII", 0, 2*count, 7, 7, 7000, 0, 0, 0))
        bike_before = (bike / "arcs.bin").read_bytes()
        shared = root / "shared"
        subprocess.run([str(exe), "--profile-input", f"foot={source}",
                        "--profile-input", f"bike={bike}", "--output", str(shared),
                        "--leaf-size", "32"], check=True)
        physical_order = [x[0] for x in struct.iter_unpack("<I", (shared / "physical/order.u32").read_bytes())]
        physical_bounds = [x[0] for x in struct.iter_unpack("<I", (shared / "physical/partitions.u32").read_bytes())]
        assert sorted(physical_order) == list(range(count + 1))
        physical_part = {}
        for p, (a, b) in enumerate(zip(physical_bounds, physical_bounds[1:])):
            for node in physical_order[a:b]:
                physical_part[node] = p
        for profile, expected in (("foot", count), ("bike", 2*count + 1)):
            projected = shared / profile
            projected_order = [x[0] for x in struct.iter_unpack("<I", (projected / "order.u32").read_bytes())]
            projected_bounds = [x[0] for x in struct.iter_unpack("<I", (projected / "partitions.u32").read_bytes())]
            assert sorted(projected_order) == list(range(expected)), "lost a projected routing state"
            metadata_projected = json.loads((projected / "metadata.json").read_text())
            assert metadata_projected["physical_node_count"] == count + 1
            assert metadata_projected["projection"] == "shared-physical-native-node-union"
            assert metadata_projected["node_count"] == expected
            for a, b in zip(projected_bounds, projected_bounds[1:]):
                assert len({physical_part[n if profile == 'foot' else n // 2]
                            for n in projected_order[a:b]}) == 1
            if profile == "bike":
                state_partition = {}
                for p, (a, b) in enumerate(zip(projected_bounds, projected_bounds[1:])):
                    for node in projected_order[a:b]:
                        state_partition[node] = p
                for node in range(count):
                    assert state_partition[2*node] == state_partition[2*node + 1]
        assert (bike / "arcs.bin").read_bytes() == bike_before
        assert hashlib.sha256((source / "arcs.bin").read_bytes()).digest() == before

        conflicting = root / "conflicting"
        conflicting.mkdir()
        (conflicting / "nodes.bin").write_bytes(struct.pack("<ddIIII", 0, 0, raw_nodes[0][2], 0, 0, 0))
        (conflicting / "arcs.bin").write_bytes(b"")
        rejected = subprocess.run([str(exe), "--profile-input", f"foot={source}",
                                   "--profile-input", f"bike={conflicting}", "--output", str(root / "conflicting-order")],
                                  capture_output=True, text=True)
        assert rejected.returncode != 0 and "profiles disagree on coordinates" in rejected.stderr
        bad = root / "bad"
        bad.mkdir()
        (bad / "nodes.bin").write_bytes((source / "nodes.bin").read_bytes())
        (bad / "arcs.bin").write_bytes(struct.pack("<IIIIIIII", 0, count, 1, 1, 1, 0, 0, 0))
        rejected = subprocess.run([str(exe), "--input", str(bad), "--output", str(root / "bad-order")], capture_output=True, text=True)
        assert rejected.returncode != 0 and "invalid input arc endpoint" in rejected.stderr
        (bad / "nodes.bin").write_bytes(b"truncated")
        rejected = subprocess.run([str(exe), "--input", str(bad), "--output", str(root / "bad-order")], capture_output=True, text=True)
        assert rejected.returncode != 0
        print(f"IFC checks passed: {count} grid nodes, {metadata['ifc_cut_count']} cuts, {len(bounds)-1} leaves; "
              f"crossing edges {shuffled_cut} -> {cut}; {total} disconnected states retained; "
              f"{3*count+1} profile states projected from {count+1} shared physical nodes")


if __name__ == "__main__":
    main()
