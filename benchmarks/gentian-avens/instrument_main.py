#!/usr/bin/env python3
"""Expose main's unchanged Gentian transfer stage for a database-free experiment.

This deliberately fails if the expected source shape changes. It does not copy
candidate routing/storage algorithms into the baseline.
"""
from __future__ import annotations

import argparse
import difflib
import hashlib
import json
from pathlib import Path
import subprocess


def sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def instrument(repository: Path, source: Path) -> dict:
    main = repository / "src/gentian/main.rs"
    compile_rs = repository / "src/gentian/compile.rs"
    footpaths = repository / "src/gentian/footpaths.rs"
    original_main, original_compile = main.read_text(), compile_rs.read_text()
    original_footpaths = footpaths.read_bytes()
    module = repository / "src/gentian/footpath_benchmark_baseline.rs"
    anchor = "fn main() -> Result<()> {\n"
    if original_main.count(anchor) != 1 or module.exists():
        raise ValueError("baseline main entry point changed or was already instrumented")
    for marker in ["fn add_footpaths(", "fn bounded_closure(", "pub fn compute("]:
        text = original_compile if marker == "fn add_footpaths(" else original_footpaths.decode()
        if text.count(marker) != 1:
            raise ValueError(f"baseline does not expose the expected original algorithm: {marker}")
    replacement = (
        "mod footpath_benchmark_baseline;\n\n" + anchor
        + '    if std::env::args_os().any(|arg| arg == "--benchmark-footpaths") {\n'
        + "        return footpath_benchmark_baseline::run();\n    }\n"
    )
    modified_main = original_main.replace(anchor, replacement, 1)
    wrapper = (
        "\n// Experiment-only visibility shim; the implementation above is unchanged.\n"
        "pub(crate) fn benchmark_add_footpaths(\n"
        "    tt: &mut TimetableOwned, transfers: Vec<Vec<(u32, u32)>>,\n"
        ") -> Result<()> { add_footpaths(tt, transfers) }\n"
    )
    # Prove that the only edits are one dispatch insertion and an appended wrapper.
    assert modified_main.replace(replacement, anchor, 1) == original_main
    main.write_text(modified_main)
    compile_rs.write_text(original_compile + wrapper)
    module.write_bytes(source.read_bytes())
    assert compile_rs.read_text()[:len(original_compile)] == original_compile
    assert footpaths.read_bytes() == original_footpaths
    return {
        "baseline_commit": subprocess.check_output(
            ["git", "-C", str(repository), "rev-parse", "HEAD"], text=True).strip(),
        "original_main_sha256": sha256(original_main.encode()),
        "original_compile_sha256": sha256(original_compile.encode()),
        "unchanged_footpaths_sha256": sha256(original_footpaths),
        "benchmark_module_sha256": sha256(source.read_bytes()),
        "scope": "original Gentian compute + bounded_closure + add_footpaths + publish",
        "algorithm_modified": False,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repository", required=True, type=Path)
    parser.add_argument("--metadata", required=True, type=Path)
    parser.add_argument("--diff", required=True, type=Path)
    args = parser.parse_args()
    result = instrument(args.repository.resolve(), Path(__file__).with_name("baseline.rs"))
    args.metadata.parent.mkdir(parents=True, exist_ok=True)
    args.metadata.write_text(json.dumps(result, indent=2) + "\n")
    patch = subprocess.check_output(
        ["git", "-C", str(args.repository), "diff", "--", "src/gentian"], text=True)
    module = args.repository / "src/gentian/footpath_benchmark_baseline.rs"
    patch += "".join(difflib.unified_diff([], module.read_text().splitlines(keepends=True),
                                         fromfile="/dev/null",
                                         tofile="b/src/gentian/footpath_benchmark_baseline.rs"))
    args.diff.write_text(patch)


if __name__ == "__main__":
    main()
