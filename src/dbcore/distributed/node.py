"""Persistent cluster nodes and a deterministic, fault-injectable message bus.

Services (shard replication, Raft, two-phase commit) attach to a node with
``register_handler`` and talk through ``InProcessNetwork.call``. Everything runs on the
caller's thread; neither class is thread-safe.
"""

from __future__ import annotations

import copy
import random
import re
import time
from collections.abc import Callable, Iterable
from pathlib import Path
from typing import Any, NewType, Protocol

from dbcore.catalog import Catalog, TableSchema
from dbcore.config import StorageConfig
from dbcore.errors import CatalogError, DbCoreError
from dbcore.storage.buffer import BufferPool, LRUPolicy
from dbcore.storage.disk import DiskManager
from dbcore.storage.layouts import ColumnLayout, RowLayout
from dbcore.storage.table import TableStore

NodeId = NewType("NodeId", str)

type Handler = Callable[[Any], Any]


class DistributedError(DbCoreError):
    """Base class of cluster failures."""


class NetworkError(DistributedError):
    """A call got no reply. The receiver may still have processed the request."""


class NodeDownError(NetworkError):
    """The node is not running."""


class ClusterNode:
    """One database node with private storage under ``data_dir / node_id``.

    ``kill`` models a crash: buffered pages are lost and files are closed. ``restart``
    reopens only what had reached disk, then runs the restart hooks in order.
    """

    def __init__(self, node_id: str, data_dir: Path) -> None:
        if not re.fullmatch(r"[A-Za-z0-9_-]+", node_id):
            raise ValueError(f"invalid node id {node_id!r}")
        self.node_id = NodeId(node_id)
        self.path = Path(data_dir) / node_id
        self.is_alive = False
        self.generation = 0  # Increases on every start, so callers can detect restarts.
        self._tables: dict[str, TableStore] = {}
        self._handlers: dict[str, Handler] = {}
        self._restart_hooks: list[Callable[[], None]] = []
        self._start()

    def _start(self) -> None:
        self.path.mkdir(parents=True, exist_ok=True)
        config = StorageConfig(self.path)
        catalog = Catalog.load(self.path / "catalog.json")
        self._disk = DiskManager(self.path / "pages.db", page_size=config.page_size)
        self._pool = BufferPool(
            self._disk, LRUPolicy(config.buffer_pool_pages), config.buffer_pool_pages
        )
        self._tables = {}
        self.is_alive = True
        self.generation += 1
        for table in catalog.tables.values():
            self.create_table(table.schema, table.layout_name)

    def require_alive(self) -> None:
        """Raise ``NodeDownError`` unless the node is running."""
        if not self.is_alive:
            raise NodeDownError(f"node {self.node_id!r} is down")

    @property
    def disk(self) -> DiskManager:
        """The running node's page file."""
        self.require_alive()
        return self._disk

    @property
    def pool(self) -> BufferPool:
        """The running node's buffer pool."""
        self.require_alive()
        return self._pool

    @property
    def tables(self) -> dict[str, TableStore]:
        """The running node's open tables, by name."""
        self.require_alive()
        return self._tables

    def create_table(self, schema: TableSchema, layout_name: str = "row") -> TableStore:
        """Open or create a table; a new one is durable once it is flushed."""
        self.require_alive()
        existing = self._tables.get(schema.name)
        if existing is not None:
            if existing.schema != schema or existing.layout_name != layout_name:
                raise CatalogError(f"table {schema.name!r} exists with a different definition")
            return existing
        if layout_name not in ("row", "column"):
            raise CatalogError(f"unknown table layout: {layout_name!r}")
        layout = ColumnLayout() if layout_name == "column" else RowLayout()
        store = self._tables[schema.name] = TableStore(schema, self._pool, layout)
        return store

    def table(self, name: str) -> TableStore:
        """Return an open table."""
        try:
            return self.tables[name]
        except KeyError as exc:
            raise CatalogError(f"table {name!r} does not exist on {self.node_id!r}") from exc

    def register_handler(self, method: str, handler: Handler) -> None:
        """Serve ``method``; handlers stay registered across restarts."""
        if method in self._handlers:
            raise ValueError(f"handler {method!r} is already registered on {self.node_id!r}")
        self._handlers[method] = handler

    def on_restart(self, hook: Callable[[], None]) -> None:
        """Run ``hook`` after each restart, for example to reload volatile state."""
        self._restart_hooks.append(hook)

    def handle(self, method: str, payload: Any) -> Any:
        """Process one request on this node."""
        self.require_alive()
        try:
            handler = self._handlers[method]
        except KeyError as exc:
            raise DistributedError(f"node {self.node_id!r} does not serve {method!r}") from exc
        return handler(payload)

    def kill(self) -> None:
        """Stop without flushing buffered pages; idempotent."""
        if self.is_alive:
            self.is_alive = False
            self._disk.close()

    def restart(self) -> None:
        """Start a killed node from its files; does nothing when it is running."""
        if not self.is_alive:
            self._start()
            for hook in self._restart_hooks:
                hook()


class NetworkTransport(Protocol):
    """What distributed services need from a network."""

    def call(self, src: str, dst: str, method: str, payload: Any) -> Any:
        """Return the handler's reply, or raise ``NetworkError`` if none arrives."""
        ...


class InProcessNetwork:
    """Synchronous request/reply bus with injectable faults.

    Requests travel ``src -> dst`` and replies ``dst -> src``. Faults apply to each leg,
    so dropping ``dst -> src`` loses the reply to a request that was processed.
    Delays advance ``clock_ms`` without sleeping unless ``real_delays`` is set. Messages
    are deep-copied, so nodes never share mutable state.
    """

    def __init__(
        self,
        nodes: Iterable[ClusterNode] = (),
        *,
        timeout_ms: float = 1000.0,
        real_delays: bool = False,
        seed: int = 0,
    ) -> None:
        self.nodes: dict[str, ClusterNode] = {}
        self.timeout_ms = timeout_ms
        self.real_delays = real_delays
        self.clock_ms = 0.0
        self.messages_sent = 0
        self._random = random.Random(seed)
        self._drop_rate = 0.0
        self._drops: dict[tuple[str, str], int] = {}
        self._delays: dict[tuple[str, str], float] = {}
        self._blocked: set[frozenset[str]] = set()
        for node in nodes:
            self.add_node(node)

    def add_node(self, node: ClusterNode) -> None:
        """Attach a node."""
        if node.node_id in self.nodes:
            raise ValueError(f"duplicate node id {node.node_id!r}")
        self.nodes[node.node_id] = node

    def node(self, node_id: str) -> ClusterNode:
        """Return an attached node."""
        try:
            return self.nodes[node_id]
        except KeyError as exc:
            raise DistributedError(f"unknown node {node_id!r}") from exc

    def partition(self, group_a: Iterable[str], group_b: Iterable[str]) -> None:
        """Block both directions between two groups, in addition to earlier partitions."""
        left, right = set(group_a), set(group_b)
        if left & right:
            raise ValueError("partition groups must not overlap")
        for node_id in left | right:
            self.node(node_id)
        self._blocked |= {frozenset((a, b)) for a in left for b in right}

    def heal_partitions(self) -> None:
        """Remove every partition."""
        self._blocked.clear()

    def set_delay_ms(self, src: str, dst: str, ms: float) -> None:
        """Delay each message from ``src`` to ``dst``."""
        if ms < 0:
            raise ValueError("delay must be nonnegative")
        self._delays[self.node(src).node_id, self.node(dst).node_id] = ms

    def drop_next(self, src: str, dst: str, count: int = 1) -> None:
        """Lose the next ``count`` messages from ``src`` to ``dst``."""
        if count < 0:
            raise ValueError("count must be nonnegative")
        self._drops[self.node(src).node_id, self.node(dst).node_id] = count

    def set_drop_rate(self, rate: float) -> None:
        """Lose each message with this probability, reproducibly for a given seed."""
        if not 0 <= rate <= 1:
            raise ValueError("drop rate must be between 0 and 1")
        self._drop_rate = rate

    def kill_node(self, node_id: str) -> None:
        """Crash a node."""
        self.node(node_id).kill()

    def restart_node(self, node_id: str) -> None:
        """Restart a crashed node."""
        self.node(node_id).restart()

    def _send(self, src: str, dst: str) -> float:
        """Carry one message and return its delay."""
        self.messages_sent += 1
        if frozenset((src, dst)) in self._blocked:
            raise NetworkError(f"{src!r} cannot reach {dst!r}: network partition")
        pending = self._drops.get((src, dst), 0)
        if pending:
            self._drops[src, dst] = pending - 1
        if pending or (self._drop_rate and self._random.random() < self._drop_rate):
            raise NetworkError(f"message from {src!r} to {dst!r} was lost")
        delay = self._delays.get((src, dst), 0.0)
        self.clock_ms += delay
        if delay and self.real_delays:
            time.sleep(delay / 1000)
        return delay

    def call(self, src: str, dst: str, method: str, payload: Any) -> Any:
        """Deliver a request and return the reply."""
        source, target = self.node(src), self.node(dst)
        source.require_alive()
        if src == dst:
            return copy.deepcopy(target.handle(method, copy.deepcopy(payload)))
        elapsed = self._send(src, dst)
        reply = copy.deepcopy(target.handle(method, copy.deepcopy(payload)))
        elapsed += self._send(dst, src)
        if elapsed > self.timeout_ms:
            raise NetworkError(f"call from {src!r} to {dst!r} timed out")
        return reply


__all__ = [
    "ClusterNode",
    "DistributedError",
    "Handler",
    "InProcessNetwork",
    "NetworkError",
    "NetworkTransport",
    "NodeDownError",
    "NodeId",
]
