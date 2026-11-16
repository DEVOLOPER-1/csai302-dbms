"""Workload-driven index selection stub (Milestone M2)."""

from __future__ import annotations

from dbcore.types import WorkloadHint


class IndexSelector:
    """Selects between B+ Tree and LSM Tree by workload rules (Milestone M2, not built yet)."""

    def select_index_type(
        self,
        workload: WorkloadHint,
        *,
        range_queries_required: bool = False,
    ) -> str:
        """Return the recommended index identifier ('bptree' or 'lsm') for a workload."""
        raise NotImplementedError("M2 index selector rule not built yet")
