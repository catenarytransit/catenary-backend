#!/usr/bin/env python3
"""Measure real Gentian transfer-stage memory, time, and exact directed-edge parity.

Each observation launches a fresh process. Graph preparation and compilation are
outside the measurements. The baseline is instrumented main, not a reimplementation.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import platform
import select
import signal
import statistics
import subprocess
import sys
import time

HASH_FORMAT = "sha256-le-u32-from-to-seconds-by-from-seconds-to-v1"
DIRECT_HASH_FORMAT = "sha256-le-u32-from-to-seconds-by-from-to-seconds-v1"
VARIANTS = ("main-osr", "candidate-osr", "candidate-avens")


def write_json(path: Path, value: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(value, indent=2, allow_nan=False) + "\n")
    temporary.replace(path)


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(8 * 1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def proc_memory(pid: int) -> dict[str, int]:
    """Linux reports these fields in KiB; missing fields are not fabricated."""
    wanted = {"VmHWM", "VmRSS", "RssAnon", "RssFile", "RssShmem", "VmSwap"}
    try:
        lines = Path(f"/proc/{pid}/status").read_text().splitlines()
    except (FileNotFoundError, ProcessLookupError):
        return {}
    return {name: int(value.split()[0]) for line in lines if ":" in line
            for name, value in [line.split(":", 1)] if name in wanted}


def directory_bytes(path: Path) -> int:
    total = 0
    for item in path.rglob("*"):
        try:
            if item.is_file() and not item.is_symlink():
                total += item.stat().st_size
        except FileNotFoundError:
            pass  # A completed external merge may remove an input during sampling.
    return total


class Cgroup:
    """One disposable cgroup per observation, without modifying parent settings."""
    def __init__(self, root: Path | None, memory_limit_mib: int, name: str):
        self.path = None
        self.unavailable = None
        if root is None:
            self.unavailable = "disabled"
            if memory_limit_mib:
                raise ValueError("--memory-limit-mib requires a usable --cgroup-root")
            return
        candidate = root / f"gentian-avens-{os.getpid()}-{name}"
        try:
            candidate.mkdir()
            if not (candidate / "memory.peak").exists():
                raise OSError("memory controller is not enabled for this cgroup")
            if memory_limit_mib:
                (candidate / "memory.max").write_text(str(memory_limit_mib * 1024 * 1024))
            self.path = candidate
        except OSError as error:
            self.unavailable = str(error)
            try:
                candidate.rmdir()
            except OSError:
                pass
            if memory_limit_mib:
                raise RuntimeError(f"cannot enforce requested memory limit: {error}") from error

    def enter_child(self) -> None:
        if self.path is not None:
            (self.path / "cgroup.procs").write_text(str(os.getpid()))

    def result(self) -> dict:
        result = {"available": self.path is not None}
        if self.path is None:
            result["reason"] = self.unavailable
            return result
        for field in ("memory.peak", "memory.current", "memory.swap.peak"):
            try:
                result[field] = int((self.path / field).read_text())
            except (OSError, ValueError):
                pass
        for field in ("memory.events", "memory.stat"):
            try:
                result[field] = dict((k, int(v)) for k, v in
                                     (line.split() for line in (self.path / field).read_text().splitlines()))
            except (OSError, ValueError):
                pass
        return result

    def close(self) -> None:
        if self.path is not None:
            try:
                self.path.rmdir()
            except OSError:
                pass


def measured_process(command: list[str], log: Path, scratch: Path, timeout: float,
                     interval: float, cgroup_root: Path | None = None,
                     memory_limit_mib: int = 0) -> dict:
    if sys.platform != "linux":
        raise RuntimeError("this experiment requires Linux /proc and wait4 RSS accounting")
    group = Cgroup(cgroup_root, memory_limit_mib, log.stem)
    peaks: dict[str, int] = {}
    samples = 0
    scratch_peak = 0
    timed_out = False
    process = None
    pidfd = None
    start = time.monotonic()
    next_scratch = start
    log.parent.mkdir(parents=True, exist_ok=True)
    try:
        with log.open("w") as output:
            process = subprocess.Popen(command, stdout=output, stderr=subprocess.STDOUT,
                                       start_new_session=True, preexec_fn=group.enter_child)
            try:
                pidfd = os.pidfd_open(process.pid)
            except (AttributeError, OSError):
                pass
            while True:
                memory = proc_memory(process.pid)
                if memory:
                    samples += 1
                    for key, value in memory.items():
                        peaks[key] = max(value, peaks.get(key, 0))
                now = time.monotonic()
                if now >= next_scratch:
                    scratch_peak = max(scratch_peak, directory_bytes(scratch))
                    next_scratch = now + 1.0
                # Do not call Popen.poll/wait here: that would consume wait4's rusage.
                waited, status, usage = os.wait4(process.pid, os.WNOHANG)
                if waited:
                    process.returncode = os.waitstatus_to_exitcode(status)
                    break
                if now - start > timeout and not timed_out:
                    timed_out = True
                    try:
                        os.killpg(process.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                if pidfd is not None:
                    select.select([pidfd], [], [], interval)
                else:
                    time.sleep(interval)
            elapsed = time.monotonic() - start
        result = {
            "command": command,
            "exit_code": process.returncode,
            "timed_out": timed_out,
            "wall_seconds": elapsed,
            "user_seconds": usage.ru_utime,
            "system_seconds": usage.ru_stime,
            "maximum_resident_set_kib": int(usage.ru_maxrss),
            "sampled_peak_kib": peaks,
            "memory_samples": samples,
            "sampling_interval_seconds": interval,
            "exit_notification": "pidfd" if pidfd is not None else "polling",
            "scratch_peak_bytes_sampled": scratch_peak,
            "scratch_remaining_bytes": directory_bytes(scratch),
            "cgroup": group.result(),
            "log": str(log),
        }
        return result
    finally:
        if process is not None and process.returncode is None:
            try:
                os.killpg(process.pid, signal.SIGKILL)
                _, status, _ = os.wait4(process.pid, 0)
                process.returncode = os.waitstatus_to_exitcode(status)
            except (ProcessLookupError, ChildProcessError):
                pass
        if pidfd is not None:
            os.close(pidfd)
        group.close()


def compare(observations: list[dict], expected_stops: int,
            max_rss_ratio: float, max_wall_ratio: float) -> tuple[dict, list[str]]:
    failures: list[str] = []
    groups = {name: [x for x in observations if x["variant"] == name and x["measured"]]
              for name in VARIANTS}
    for observation in observations:
        report = observation.get("report", {})
        label = f'{observation["variant"]} repetition {observation["repetition"]}'
        if observation.get("exit_code") != 0 or not report.get("complete"):
            failures.append(f"{label}: did not complete successfully")
            continue
        if report.get("scope") != "gentian-footpath-stage" or report.get("schema_version") != 1:
            failures.append(f"{label}: invalid benchmark report schema/scope")
        if report.get("backend") != observation["variant"]:
            failures.append(f"{label}: reported backend does not match requested variant")
        if report.get("stops") != expected_stops:
            failures.append(f"{label}: stop count changed")
        if report.get("footpaths_hash_format") != HASH_FORMAT:
            failures.append(f"{label}: unknown edge digest format")
        if report.get("direct_edges_hash_format") != DIRECT_HASH_FORMAT:
            failures.append(f"{label}: unknown direct-edge digest format")
        for field in ("footpaths_sha256", "direct_edges_sha256", "source_stops_sha256"):
            digest = report.get(field, "")
            if len(digest) != 64 or any(c not in "0123456789abcdef" for c in digest):
                failures.append(f"{label}: missing canonical {field}")
        if not isinstance(report.get("footpaths"), int) or report.get("footpaths", 0) <= 0:
            failures.append(f"{label}: no routed footpaths; an empty result is not a useful comparison")
        if not isinstance(report.get("direct_edges"), int) or report.get("direct_edges", 0) <= 0:
            failures.append(f"{label}: no routed direct edges")
        if observation.get("scratch_remaining_bytes", 0):
            failures.append(f"{label}: scratch files were not cleaned up")
        if observation.get("cgroup", {}).get("memory.events", {}).get("oom_kill", 0):
            failures.append(f"{label}: cgroup recorded an OOM kill")
        if observation.get("output_validation_error"):
            failures.append(f"{label}: {observation['output_validation_error']}")
    valid = [x for x in observations if x.get("exit_code") == 0 and x.get("report", {}).get("complete")]
    baseline = next((x["report"] for x in valid if x["variant"] == "main-osr"), None)
    if baseline is None:
        failures.append("no successful main baseline; memory/speed ratios are not valid")
    else:
        for observation in valid:
            report = observation["report"]
            if any(report.get(k) != baseline.get(k) for k in
                   ("direct_edges", "direct_edges_sha256", "direct_edges_hash_format")):
                failures.append(f'{observation["variant"]} repetition {observation["repetition"]}: '
                                "directed edges before closure differ from main")
            if any(report.get(k) != baseline.get(k) for k in
                   ("stops", "footpaths", "footpaths_sha256", "footpaths_hash_format")):
                failures.append(f'{observation["variant"]} repetition {observation["repetition"]}: '
                                "directed transfer closure differs from main")
            if report.get("timetable_version") != baseline.get("timetable_version"):
                failures.append(f'{observation["variant"]}: timetable wire version differs from main')
            if report.get("source_stops_sha256") != baseline.get("source_stops_sha256"):
                failures.append(f'{observation["variant"]}: source stop corpus differs from main')
    metrics: dict = {}
    for name, items in groups.items():
        successful = [x for x in items if x.get("exit_code") == 0 and x.get("report", {}).get("complete")]
        if not items or len(successful) != len(items):
            failures.append(f"{name}: missing successful measured observations")
            continue
        metrics[name] = {
            "samples": len(successful),
            "median_wall_seconds": statistics.median(x["wall_seconds"] for x in successful),
            "median_maximum_resident_set_kib": statistics.median(x["maximum_resident_set_kib"] for x in successful),
            "maximum_resident_set_kib": max(x["maximum_resident_set_kib"] for x in successful),
            "median_peak_anon_kib_sampled": statistics.median(x["sampled_peak_kib"].get("RssAnon", 0) for x in successful),
            "median_peak_file_kib_sampled": statistics.median(x["sampled_peak_kib"].get("RssFile", 0) for x in successful),
            "maximum_scratch_bytes_sampled": max(x["scratch_peak_bytes_sampled"] for x in successful),
            "footpaths": successful[0]["report"]["footpaths"],
            "footpaths_sha256": successful[0]["report"]["footpaths_sha256"],
            "direct_edges": successful[0]["report"]["direct_edges"],
            "direct_edges_sha256": successful[0]["report"]["direct_edges_sha256"],
            "output_bytes": successful[0]["report"].get("output_bytes"),
        }
    if "main-osr" in metrics:
        reference = metrics["main-osr"]
        for name in VARIANTS[1:]:
            if name not in metrics:
                continue
            result = metrics[name]
            result["rss_ratio_to_main"] = (result["median_maximum_resident_set_kib"]
                                           / max(1, reference["median_maximum_resident_set_kib"]))
            result["wall_ratio_to_main"] = (result["median_wall_seconds"]
                                            / max(1e-9, reference["median_wall_seconds"]))
            # Both candidate modes must avoid a memory regression. The complete
            # Avens migration is also checked for a configurable time regression.
            if result["rss_ratio_to_main"] > max_rss_ratio:
                failures.append(f"{name}: RSS ratio {result['rss_ratio_to_main']:.3f} exceeds {max_rss_ratio:.3f}")
            if name == "candidate-avens" and result["wall_ratio_to_main"] > max_wall_ratio:
                failures.append(f"{name}: time ratio {result['wall_ratio_to_main']:.3f} exceeds {max_wall_ratio:.3f}")
    return metrics, failures


def summary_markdown(document: dict) -> str:
    lines = ["# Gentian footpath-stage memory experiment", "",
             f"Status: **{document['status']}**. This measures transfer compilation only; "
             "database loading and transit schedule assembly are outside its scope.", "",
             f"Frozen stops: **{document['input']['stops']}**. "
             f"Baseline: `{document['revisions']['baseline']}`. "
             f"Candidate: `{document['revisions']['candidate']}`.", "",
             "Fresh process per observation; one excluded warm-up per variant; "
             "measured execution order rotates. Shared OS page cache is warm. "
             "Peak RSS includes mapped resident pages. Sampled anonymous/file peaks "
             "are diagnostic and may occur at different instants.", "",
             "| Variant | Median wall (s) | Median peak RSS (MiB) | Sampled anon (MiB) | "
             "Sampled file (MiB) | RSS/main | Time/main | Footpaths |",
             "|---|---:|---:|---:|---:|---:|---:|---:|"]
    for name in VARIANTS:
        m = document.get("metrics", {}).get(name)
        if m is None:
            lines.append(f"| {name} | incomplete | — | — | — | — | — | — |")
            continue
        lines.append(f"| {name} | {m['median_wall_seconds']:.3f} | "
                     f"{m['median_maximum_resident_set_kib']/1024:.2f} | "
                     f"{m['median_peak_anon_kib_sampled']/1024:.2f} | "
                     f"{m['median_peak_file_kib_sampled']/1024:.2f} | "
                     f"{m.get('rss_ratio_to_main', 1):.3f} | "
                     f"{m.get('wall_ratio_to_main', 1):.3f} | {m['footpaths']} |")
    lines.extend(["", "## Gates", "",
                  "Exact direct-edge and closed-footpath counts and SHA-256 parity with main are required. "
                  "Identical coordinates alone do not establish routing parity.", "",
                  f"Maximum candidate RSS/main ratio: **{document['limits']['max_rss_ratio']}**. "
                  f"Maximum Avens wall/main ratio: **{document['limits']['max_wall_ratio']}**.", ""])
    failures = document.get("failures", [])
    lines.extend([f"- {failure}" for failure in failures] or ["All completed comparison gates passed."])
    lines.extend(["", "The JSON artifact includes all observations, process exit codes, phase timings, "
                  "sampled scratch use, and disposable-cgroup memory/OOM counters when available. "
                  "Cgroup file-cache charging is affected by page ownership and is not used for "
                  "cross-variant memory ratios. This experiment does not establish a whole-process "
                  "hard RSS bound or predict countrywide/whole-Gentian memory.", ""])
    return "\n".join(lines)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline-bin", type=Path, required=True)
    parser.add_argument("--candidate-bin", type=Path, required=True)
    parser.add_argument("--baseline-sha", required=True)
    parser.add_argument("--candidate-sha", required=True)
    parser.add_argument("--stops", type=Path, required=True)
    parser.add_argument("--osr-dir", type=Path, required=True)
    parser.add_argument("--avens-graph", type=Path, required=True)
    parser.add_argument("--avens-manifest", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--repetitions", type=int, default=3)
    parser.add_argument("--footpath-memory-mib", type=int, default=32)
    parser.add_argument("--matching-memory-mib", type=int, default=32)
    parser.add_argument("--routing-memory-mib", type=int, default=64)
    parser.add_argument("--transfer-batch-size", type=int, default=256)
    parser.add_argument("--max-seconds", type=int, default=900)
    parser.add_argument("--candidate-meters", type=float, default=1200.0)
    parser.add_argument("--max-rss-ratio", type=float, default=1.05)
    parser.add_argument("--max-wall-ratio", type=float, default=1.25)
    parser.add_argument("--timeout-seconds", type=float, default=3600)
    parser.add_argument("--sampling-interval-seconds", type=float, default=0.1)
    parser.add_argument("--cgroup-root", type=Path)
    parser.add_argument("--memory-limit-mib", type=int, default=0)
    args = parser.parse_args()
    if (args.repetitions < 1 or min(args.footpath_memory_mib, args.matching_memory_mib,
                                  args.routing_memory_mib, args.transfer_batch_size) < 1 or args.memory_limit_mib < 0
            or not 1 <= args.max_seconds <= 3600
            or not all(math.isfinite(x) and x > 0 for x in
                       [args.candidate_meters, args.max_rss_ratio, args.max_wall_ratio,
                        args.timeout_seconds, args.sampling_interval_seconds])):
        parser.error("invalid repetitions, memory, routing, sampling, or comparison limits")
    for path in (args.baseline_bin, args.candidate_bin):
        if not path.is_file() or not os.access(path, os.X_OK):
            parser.error(f"missing executable: {path}")
    if args.output_dir.exists() and any(args.output_dir.iterdir()):
        parser.error("output directory must be empty to prevent stale reports passing a failed run")
    args.output_dir.mkdir(parents=True, exist_ok=True)
    # Do not retain a second potentially large stop corpus in the monitor. Parse
    # it in a short-lived helper outside the measured processes.
    stop_count = int(subprocess.check_output([
        sys.executable, "-c",
        "import json,sys; print(len(json.load(open(sys.argv[1]))['stops']))",
        str(args.stops),
    ], text=True))
    if stop_count < 1:
        parser.error("benchmark has no stops")
    document = {
        "schema_version": 1, "scope": "gentian-footpath-stage", "status": "running",
        "started_utc": datetime.now(timezone.utc).isoformat(),
        "revisions": {"baseline": args.baseline_sha, "candidate": args.candidate_sha},
        "executables": {"baseline_sha256": sha256(args.baseline_bin), "candidate_sha256": sha256(args.candidate_bin)},
        "input": {"stops": stop_count, "stops_sha256": sha256(args.stops),
                  "avens_sha256": sha256(args.avens_graph), "avens_bytes": args.avens_graph.stat().st_size,
                  "avens_manifest_sha256": sha256(args.avens_manifest),
                  "osr_dir": str(args.osr_dir.resolve()), "max_seconds": args.max_seconds,
                  "candidate_meters": args.candidate_meters},
        "limits": {"max_rss_ratio": args.max_rss_ratio, "max_wall_ratio": args.max_wall_ratio,
                   "footpath_memory_mib": args.footpath_memory_mib,
                   "matching_memory_mib": args.matching_memory_mib,
                   "routing_memory_mib": args.routing_memory_mib,
                   "transfer_batch_size": args.transfer_batch_size,
                   "cgroup_memory_limit_mib": args.memory_limit_mib},
        "environment": {"platform": platform.platform(), "machine": platform.machine(),
                        "cpu_count": os.cpu_count(), "python": sys.version,
                        "meminfo": Path("/proc/meminfo").read_text()},
        "observations": [],
    }
    summary = args.output_dir / "summary.json"
    write_json(summary, document)
    try:
        for repetition in range(args.repetitions + 1):
            # First round warms every variant; later rounds rotate first position.
            rotation = max(0, repetition - 1) % len(VARIANTS)
            order = VARIANTS[rotation:] + VARIANTS[:rotation]
            for variant in order:
                label = f"{variant}-{'warmup' if repetition == 0 else repetition}"
                directory = args.output_dir / label
                directory.mkdir()
                scratch = directory / "scratch"
                scratch.mkdir()
                report = directory / "report.json"
                binary = args.baseline_bin if variant == "main-osr" else args.candidate_bin
                command = [str(binary.resolve()), "--benchmark-footpaths", str(args.stops.resolve()),
                           "--benchmark-report", str(report.resolve()),
                           "--osr-dir", str(args.osr_dir.resolve()),
                           "--output", str((directory / "timetable.bin").resolve()),
                           "--transfer-backend", "avens" if variant == "candidate-avens" else "osr",
                           "--max-seconds", str(args.max_seconds), "--candidate-meters", str(args.candidate_meters)]
                if variant != "main-osr":
                    command.extend(["--footpath-memory-mib", str(args.footpath_memory_mib),
                                    "--matching-memory-mib", str(args.matching_memory_mib),
                                    "--routing-memory-mib", str(args.routing_memory_mib),
                                    "--transfer-batch-size", str(args.transfer_batch_size),
                                    "--scratch-dir", str(scratch.resolve())])
                if variant == "candidate-avens":
                    command.extend(["--avens-graph", str(args.avens_graph.resolve()),
                                    "--avens-manifest", str(args.avens_manifest.resolve())])
                print(f"Running {label}", flush=True)
                observation = measured_process(command, directory / "process.log", scratch,
                                               args.timeout_seconds, args.sampling_interval_seconds,
                                               args.cgroup_root, args.memory_limit_mib)
                observation.update(variant=variant, repetition=repetition, measured=repetition > 0)
                if report.is_file():
                    try:
                        observation["report"] = json.loads(report.read_text())
                    except (json.JSONDecodeError, OSError) as error:
                        observation["report_error"] = str(error)
                reported = observation.get("report", {})
                if reported.get("complete"):
                    published = directory / "timetable.bin"
                    if not published.is_file():
                        observation["output_validation_error"] = "completed report has no published timetable"
                    elif (published.stat().st_size != reported.get("output_bytes")
                          or sha256(published) != reported.get("output_sha256")):
                        observation["output_validation_error"] = "published timetable differs from its report"
                    elif reported.get("source_stops_sha256") != document["input"]["stops_sha256"]:
                        observation["output_validation_error"] = "report uses a different input stop corpus"
                write_json(directory / "measurement.json", observation)
                document["observations"].append(observation)
                write_json(summary, document)
                # Reports retain digest/count/size; keep disk bounded across fresh processes.
                (directory / "timetable.bin").unlink(missing_ok=True)
        metrics, failures = compare(document["observations"], stop_count, args.max_rss_ratio, args.max_wall_ratio)
        for path, key in [(args.stops, "stops_sha256"), (args.avens_graph, "avens_sha256"),
                          (args.avens_manifest, "avens_manifest_sha256")]:
            if sha256(path) != document["input"][key]:
                failures.append(f"input changed during measured runs: {path}")
        document.update(metrics=metrics, failures=failures, status="failed" if failures else "passed")
    except BaseException as error:
        document.update(status="failed", failures=[f"experiment interrupted: {type(error).__name__}: {error}"])
        raise
    finally:
        document["finished_utc"] = datetime.now(timezone.utc).isoformat()
        write_json(summary, document)
        (args.output_dir / "summary.md").write_text(summary_markdown(document))
    print(summary_markdown(document))
    return 0 if document["status"] == "passed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
