"""Reproducible benchmark harness enforcing the CSAI 302 measurement protocol."""

from __future__ import annotations

import json
import math
import os
import platform
import statistics
import subprocess
import time
from collections.abc import Callable, Sequence
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path


@dataclass(frozen=True)
class EnvironmentInfo:
    """Machine, OS, Python runtime, and git commit metadata captured per run."""

    os_system: str
    os_release: str
    machine: str
    processor: str
    cpu_count: int
    total_ram_bytes: int | None
    python_version: str
    git_commit: str
    timestamp_utc: str


@dataclass(frozen=True)
class CorrectnessCheck:
    """Correctness assertion recorded alongside benchmark latency numbers."""

    name: str
    passed: bool
    detail: str


@dataclass(frozen=True)
class BenchmarkResult:
    """Structured output for a single benchmark scenario."""

    name: str
    dataset_source: str
    dataset_size: int
    config: dict[str, object]
    seed: int
    concurrency: int
    command: list[str]
    warmup_runs: int
    measured_runs: int
    wall_ms_runs: list[float]
    mean_ms: float
    stdev_ms: float
    median_ms: float
    p95_ms: float
    throughput_ops_per_sec: float
    correctness: list[CorrectnessCheck]
    environment: EnvironmentInfo


def capture_environment() -> EnvironmentInfo:
    """Collect OS, hardware, Python, and git commit information."""
    return EnvironmentInfo(
        os_system=platform.system(),
        os_release=platform.release(),
        machine=platform.machine(),
        processor=platform.processor() or _read_cpu_model(),
        cpu_count=os.cpu_count() or 1,
        total_ram_bytes=_read_total_ram_bytes(),
        python_version=platform.python_version(),
        git_commit=_read_git_commit(),
        timestamp_utc=datetime.now(UTC).isoformat(),
    )


def _read_total_ram_bytes() -> int | None:
    meminfo = Path("/proc/meminfo")
    if not meminfo.exists():
        return None
    for line in meminfo.read_text(encoding="utf-8").splitlines():
        if line.startswith("MemTotal:"):
            parts = line.split()
            if len(parts) >= 2 and parts[1].isdigit():
                return int(parts[1]) * 1024
    return None


def _read_cpu_model() -> str:
    cpuinfo = Path("/proc/cpuinfo")
    if not cpuinfo.exists():
        return "unknown"
    for line in cpuinfo.read_text(encoding="utf-8").splitlines():
        if line.startswith("model name"):
            return line.split(":", 1)[1].strip()
    return "unknown"


def _read_git_commit() -> str:
    try:
        completed = subprocess.run(
            ["git", "rev-parse", "--short", "HEAD"],
            check=True,
            capture_output=True,
            text=True,
        )
        return completed.stdout.strip() or "uncommitted"
    except OSError, subprocess.SubprocessError:
        return "uncommitted"


def _percentile(sorted_values: Sequence[float], fraction: float) -> float:
    if not sorted_values:
        return 0.0
    if len(sorted_values) == 1:
        return sorted_values[0]
    rank = (len(sorted_values) - 1) * fraction
    low = math.floor(rank)
    high = math.ceil(rank)
    if low == high:
        return sorted_values[low]
    weight = rank - low
    return sorted_values[low] * (1.0 - weight) + sorted_values[high] * weight


def run_benchmark(
    *,
    name: str,
    fn: Callable[[], Sequence[CorrectnessCheck]],
    operations_per_run: int,
    dataset_source: str,
    dataset_size: int,
    config: dict[str, object],
    seed: int,
    concurrency: int = 1,
    command: Sequence[str] = (),
    warmup_runs: int = 1,
    measured_runs: int = 5,
) -> BenchmarkResult:
    """Execute warm-up runs followed by measured runs and summarize latency and correctness."""
    if measured_runs < 1:
        raise ValueError("measured_runs must be at least 1")

    for _ in range(warmup_runs):
        fn()

    wall_ms_runs: list[float] = []
    final_checks: list[CorrectnessCheck] = []
    for _ in range(measured_runs):
        start = time.perf_counter()
        checks = list(fn())
        elapsed_ms = (time.perf_counter() - start) * 1000.0
        wall_ms_runs.append(round(elapsed_ms, 4))
        final_checks = checks

    sorted_ms = sorted(wall_ms_runs)
    mean_ms = statistics.fmean(wall_ms_runs)
    stdev_ms = statistics.stdev(wall_ms_runs) if len(wall_ms_runs) > 1 else 0.0
    median_ms = statistics.median(wall_ms_runs)
    p95_ms = _percentile(sorted_ms, 0.95)
    total_sec = sum(wall_ms_runs) / 1000.0
    throughput = (
        (operations_per_run * measured_runs) / total_sec
        if total_sec > 0.0 and operations_per_run > 0
        else 0.0
    )

    return BenchmarkResult(
        name=name,
        dataset_source=dataset_source,
        dataset_size=dataset_size,
        config=dict(config),
        seed=seed,
        concurrency=concurrency,
        command=list(command),
        warmup_runs=warmup_runs,
        measured_runs=measured_runs,
        wall_ms_runs=wall_ms_runs,
        mean_ms=round(mean_ms, 4),
        stdev_ms=round(stdev_ms, 4),
        median_ms=round(median_ms, 4),
        p95_ms=round(p95_ms, 4),
        throughput_ops_per_sec=round(throughput, 2),
        correctness=final_checks,
        environment=capture_environment(),
    )


def save_result(result: BenchmarkResult, output_path: Path) -> None:
    """Serialize a BenchmarkResult to formatted JSON on disk."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(json.dumps(asdict(result), indent=2) + "\n", encoding="utf-8")
