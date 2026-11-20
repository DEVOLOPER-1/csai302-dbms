"""Workload-driven index selection stub (Milestone M2)."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

from dbcore.types import WorkloadHint


@dataclass(frozen=True)
class IndexSelectionDecision:
    index_type: Literal["bptree", "lsm"]
    reason: str


class IndexSelector:
    """Selects between B+ Tree and LSM Tree by workload rules (Milestone M2, not built yet)."""

    WRITE_HEAVY_THRESHOLD: float = 0.6

    def select_index_type(
        self,
        workload: WorkloadHint,
        *,
        range_queries_required: bool = False,
    ) -> str:
        """Return the recommended index identifier ('bptree' or 'lsm') for a workload."""
        return self.explain(
            workload,
            range_queries_required=range_queries_required,
        ).index_type

    def explain(
        self,
        workload: WorkloadHint,
        *,
        range_queries_required: bool = False,
    ) -> IndexSelectionDecision:
        if workload == WorkloadHint.READ_HEAVY:
            return IndexSelectionDecision(
                index_type="bptree",
                reason=(
                    "Read-heavy workloads benefit from bounded O(log_B N) point lookups "
                    "without multi-SSTable merge overhead."
                ),
            )

        if workload == WorkloadHint.RANGE_SCAN:
            return IndexSelectionDecision(
                index_type="bptree",
                reason=(
                    "Range scans traverse linked B+ Tree leaf pages sequentially "
                    "without merge-sorting SSTables."
                ),
            )

        if workload == WorkloadHint.WRITE_HEAVY:
            if range_queries_required:
                return IndexSelectionDecision(
                    index_type="bptree",
                    reason=(
                        "Range query latency takes priority over write throughput, "
                        "avoiding multi-SSTable range merge overhead."
                    ),
                )
            return IndexSelectionDecision(
                index_type="lsm",
                reason=(
                    "Write-heavy point workloads benefit from sequential MemTable and "
                    "SSTable appends without random page splits."
                ),
            )

        return IndexSelectionDecision(
            index_type="bptree",
            reason=(
                "Mixed workloads favor predictable point and range latency "
                "without background compaction tail spikes."
            ),
        )

    def select_from_metrics(
        self,
        *,
        read_ratio: float,
        write_ratio: float,
        range_queries_required: bool = False,
        append_only: bool = False,
    ) -> IndexSelectionDecision:
        if not (0.0 <= read_ratio <= 1.0) or not (0.0 <= write_ratio <= 1.0):
            raise ValueError("read_ratio and write_ratio must be between 0.0 and 1.0.")
        if abs((read_ratio + write_ratio) - 1.0) >= 1e-6:
            raise ValueError("read_ratio and write_ratio must sum to 1.0.")

        if range_queries_required:
            return IndexSelectionDecision(
                index_type="bptree",
                reason=(
                    "Range queries are required; B+ Tree linked leaves avoid "
                    "multi-SSTable range scan overhead."
                ),
            )

        if append_only or write_ratio >= self.WRITE_HEAVY_THRESHOLD:
            return IndexSelectionDecision(
                index_type="lsm",
                reason=(
                    f"High write ratio ({write_ratio:.2f}) or append-only pattern "
                    "without range-scan priority favors sequential LSM-Tree ingestion."
                ),
            )

        return IndexSelectionDecision(
            index_type="bptree",
            reason=(
                f"Read/balanced workload (read_ratio={read_ratio:.2f}, "
                f"write_ratio={write_ratio:.2f}) favors B+ Tree low-latency lookups."
            ),
        )
