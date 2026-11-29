#!/usr/bin/env python3
"""Build ASTER's offline tools against the existing, patched osr-ffi build.

First build the osr-ffi consumer (tools/aster-bench). This script reuses that
native CMake cache, adds one exporter target, and builds the genuine pinned
InertialFlowCutter adapter separately. It never alters the user's OSR checkout.
All subprocesses are checked and use argument arrays, not a command shell.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys

OSR_REVISION = "d53c174408a859f29be7bd5cfbf176cf9649cd06"
IFC_REVISION = "f3730a164dfd2731914a51a5be791a22e8265f72"
ROOT = Path(__file__).resolve().parents[1]
NATIVE = ROOT / "src" / "aster" / "native"


def run(args: list[str | Path], **kwargs) -> subprocess.CompletedProcess:
    command = [str(x) for x in args]
    print("+", " ".join(command), flush=True)
    return subprocess.run(command, check=True, **kwargs)


def cmake_string(path: str | Path) -> str:
    return str(path).replace("\\", "/").replace('"', '\\"').replace("$", "\\$").replace(";", "\\;")


def cache_values(path: Path) -> dict[str, str]:
    result = {}
    for line in path.read_text().splitlines():
        if not line or line.startswith(("//", "#")) or "=" not in line:
            continue
        key, value = line.split("=", 1)
        result[key.split(":", 1)[0]] = value
    return result


def revision(source: Path) -> str:
    return run(["git", "-C", source, "rev-parse", "HEAD"], capture_output=True, text=True).stdout.strip()


def sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def verify_osr(source: Path, original: Path | None) -> None:
    patched = {"include/osr/ways.h", "include/osr/lookup.h", "src/ways.cc", "src/lookup.cc"}
    if (source / ".git").exists():
        if revision(source) != OSR_REVISION:
            raise RuntimeError(f"OSR build must use pinned revision {OSR_REVISION}")
        changed = set(run(["git", "-C", source, "diff", "--name-only", "HEAD", "--", "include", "src"], capture_output=True, text=True).stdout.splitlines())
        if changed - patched:
            raise RuntimeError(f"unexpected changes in pinned OSR: {sorted(changed - patched)}")
        return
    if original is None:
        raise RuntimeError(
            "Staged OSR has no Git metadata (OSR_SOURCE_DIR builds omit it). "
            "Pass --osr-source-dir pointing to the original pinned checkout."
        )
    original = original.resolve()
    if revision(original) != OSR_REVISION:
        raise RuntimeError(f"--osr-source-dir must be at {OSR_REVISION}")
    run(["git", "-C", original, "diff", "--quiet", "HEAD", "--", "include", "src"])
    # osr-ffi modifies these four files for metadata mapping. Other native
    # routing/extraction sources must be byte-for-byte copies of the pin.
    tracked = run(["git", "-C", original, "ls-files", "include", "src"], capture_output=True, text=True).stdout.splitlines()
    for relative in tracked:
        if relative in patched:
            continue
        candidate = source / relative
        if not candidate.is_file() or sha256(candidate) != sha256(original / relative):
            raise RuntimeError(f"staged OSR differs from the pinned source: {relative}")


def get_ifc(output: Path, supplied: Path | None) -> Path:
    if supplied is not None:
        source = supplied.resolve()
    else:
        source = output / "sources" / "InertialFlowCutter"
        if not (source / ".git").is_dir():
            source.parent.mkdir(parents=True, exist_ok=True)
            run(["git", "clone", "--no-checkout", "https://github.com/kit-algo/InertialFlowCutter.git", source])
        run(["git", "-C", source, "checkout", "--detach", IFC_REVISION])
    if revision(source) != IFC_REVISION:
        raise RuntimeError(f"InertialFlowCutter must be pinned to {IFC_REVISION}")
    dirty = run(["git", "-C", source, "status", "--porcelain", "--untracked-files=no"], capture_output=True, text=True).stdout
    if dirty:
        raise RuntimeError("InertialFlowCutter source must have no tracked modifications")
    return source


def executable(build: Path, name: str) -> Path:
    for candidate in (build / name, build / "Release" / name, build / "bin" / name):
        if candidate.is_file():
            return candidate
    raise RuntimeError(f"built executable not found: {name} under {build}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ffi-build-dir", type=Path, required=True, help="osr-ffi Cargo OUT_DIR or its build subdirectory")
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--osr-source-dir", type=Path, default=Path(os.environ["OSR_SOURCE_DIR"]) if os.environ.get("OSR_SOURCE_DIR") else None)
    parser.add_argument("--ifc-source-dir", type=Path, help="optional already-checked-out pinned IFC source")
    parser.add_argument("--jobs", type=int, default=2)
    parser.add_argument("--cmake", default="cmake")
    args = parser.parse_args()
    if not 1 <= args.jobs <= 64:
        parser.error("--jobs must be between 1 and 64")
    output = args.output_dir.resolve()
    output.mkdir(parents=True, exist_ok=True)
    binaries = output / "bin"
    binaries.mkdir(exist_ok=True)
    cache_dir = args.ffi_build_dir.resolve()
    if not (cache_dir / "CMakeCache.txt").is_file():
        cache_dir /= "build"
    if not (cache_dir / "CMakeCache.txt").is_file():
        raise RuntimeError("--ffi-build-dir does not contain an osr-ffi CMakeCache.txt; build the consumer first")
    cache = cache_values(cache_dir / "CMakeCache.txt")
    source = Path(cache["CMAKE_HOME_DIRECTORY"])
    if "OSR_FFI_LATE_INCLUDE" not in cache or "OSR_FFI_ROOT" not in cache:
        raise RuntimeError("CMake cache is not an osr-ffi native build")
    verify_osr(source, args.osr_source_dir)
    late = Path(cache["OSR_FFI_LATE_INCLUDE"])
    hook = cache_dir / "aster-native-late.cmake"
    state_path = cache_dir / "aster-native-build.json"
    if late == hook:
        late = Path(json.loads(state_path.read_text())["original_late_include"])
    if not late.is_file() or late == hook:
        raise RuntimeError("original osr-ffi CMake hook is unavailable")
    state_path.write_text(json.dumps({"original_late_include": str(late)}, indent=2) + "\n")
    hook.write_text(
        f'include("{cmake_string(late)}")\n'
        f'include("{cmake_string(NATIVE / "osr-targets.cmake")}")\n'
    )
    run([args.cmake, "-S", source, "-B", cache_dir,
         f"-DOSR_FFI_LATE_INCLUDE={hook}", f"-DASTER_NATIVE_SOURCE_DIR={NATIVE}",
         f"-DASTER_OSR_REVISION={OSR_REVISION}"])
    run([args.cmake, "--build", cache_dir, "--config", "Release", "--target",
         "aster-osr-export", "osr-extract", "--parallel", args.jobs])
    for name in ("aster-osr-export", "osr-extract"):
        shutil.copy2(executable(cache_dir, name), binaries / name)

    ifc = get_ifc(output, args.ifc_source_dir)
    ifc_build = output / "ifc-build"
    command = [args.cmake, "-S", NATIVE, "-B", ifc_build,
               "-DCMAKE_BUILD_TYPE=Release", f"-DIFC_SOURCE_DIR={ifc}",
               f"-DASTER_IFC_REVISION={IFC_REVISION}"]
    # Retain the tested compiler and nonstandard package prefix of the FFI
    # build. The adapter otherwise needs only system oneTBB, not KaHiP/readline.
    for key in ("CMAKE_CXX_COMPILER", "CMAKE_PREFIX_PATH", "TBB_DIR"):
        if cache.get(key):
            command.append(f"-D{key}={cache[key]}")
    run(command)
    run([args.cmake, "--build", ifc_build, "--target", "aster-ifc-order", "--parallel", args.jobs])
    shutil.copy2(executable(ifc_build, "aster-ifc-order"), binaries / "aster-ifc-order")
    licenses = output / "licenses"
    licenses.mkdir(exist_ok=True)
    shutil.copy2(NATIVE / "licenses" / "OSR-MIT.txt", licenses)
    shutil.copy2(NATIVE / "licenses" / "IFC-BSD-3.txt", licenses)
    manifest = {
        "osr_revision": OSR_REVISION, "ifc_revision": IFC_REVISION,
        "ffi_cmake_build": str(cache_dir),
        "executables": {name: {"path": str(binaries / name), "sha256": sha256(binaries / name)}
                        for name in ("aster-osr-export", "osr-extract", "aster-ifc-order")},
    }
    (output / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    print(f"ASTER offline tools: {binaries}")


if __name__ == "__main__":
    try:
        main()
    except (OSError, RuntimeError, subprocess.CalledProcessError) as error:
        print(f"build-aster-native: {error}", file=sys.stderr)
        sys.exit(1)
