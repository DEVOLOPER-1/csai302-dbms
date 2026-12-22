"""Shard routing, primary-backup replication, and partitioned tables.

Every replica of a shard keeps a durable, ordered log. The primary appends a change to
its log, sends it to the other replicas, and commits once a quorum has stored it; only
committed entries reach the tables. Each promotion starts a new *epoch*:

* Only the most up-to-date log among a majority can be promoted. A committed entry is on
  a majority, so the new primary always has it.
* A candidate first claims its epoch on a majority, so no two primaries share one.
* Replicas reject older epochs, so a deposed primary cannot reach a quorum.
* A rejoining replica drops log entries that conflict with the primary's, then copies
  what it missed.

``ReplicatedShardGroup`` decides when to promote. It is a single in-process controller,
not a distributed election; Raft (``raft.py``) covers that. Logs are never compacted.
"""

from __future__ import annotations

import base64
import hashlib
import json
import os
from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any, Protocol, Self

from dbcore.catalog import ColumnDef, TableSchema
from dbcore.distributed.node import (
    ClusterNode,
    DistributedError,
    InProcessNetwork,
    NetworkError,
    NetworkTransport,
)
from dbcore.errors import CatalogError, StorageError
from dbcore.storage.page import HEADER_SIZE, SLOT_ENTRY_SIZE
from dbcore.types import ColumnType, Record, RecordId, Value

_CHECKPOINT_ENTRIES = 64


class QuorumError(DistributedError):
    """Too few replicas answered.

    A write that raises this may still be committed later, by a retry or a promotion.
    Inserting the record again either succeeds or reports a duplicate primary key.
    """


class DuplicateKeyError(DistributedError):
    """The primary key already exists in the shard."""


class ShardRouter(Protocol):
    """Maps a shard-key value to a shard number below ``num_shards``."""

    @property
    def num_shards(self) -> int: ...

    def shard_for(self, key: Value) -> int: ...

    def describe(self) -> dict[str, Any]:
        """Return JSON data identifying the placement, to detect a changed router."""
        ...


class HashShardRouter:
    """Spread keys evenly with SHA-256 modulo the shard count."""

    def __init__(self, num_shards: int) -> None:
        if num_shards < 1:
            raise ValueError("num_shards must be positive")
        self._num_shards = num_shards

    @property
    def num_shards(self) -> int:
        return self._num_shards

    def shard_for(self, key: Value) -> int:
        if key is None:
            raise DistributedError("shard key must not be NULL")
        digest = hashlib.sha256(str(key).encode()).digest()
        return int.from_bytes(digest[:8], "big") % self._num_shards

    def describe(self) -> dict[str, Any]:
        return {"kind": "hash", "num_shards": self._num_shards}


class KeyShardRouter:
    """Place each listed key, such as a channel or language, on a chosen shard."""

    def __init__(self, mapping: Mapping[str, int]) -> None:
        self.mapping = dict(mapping)
        self._num_shards = len(set(self.mapping.values()))
        if not self.mapping or set(self.mapping.values()) != set(range(self._num_shards)):
            raise ValueError("mapping must use every shard number from 0 upwards")

    @property
    def num_shards(self) -> int:
        return self._num_shards

    def shard_for(self, key: Value) -> int:
        if not isinstance(key, str) or key not in self.mapping:
            raise DistributedError(f"no shard is assigned to key {key!r}")
        return self.mapping[key]

    def describe(self) -> dict[str, Any]:
        return {"kind": "key", "mapping": self.mapping}


@dataclass(frozen=True)
class _Entry:
    """One replicated change: a no-op, a table creation, or a batch of rows."""

    epoch: int
    table: str | None = None
    schema: TableSchema | None = None
    shard_key: str | None = None
    records: tuple[Record, ...] = ()

    def to_json(self) -> str:
        document: dict[str, Any] = {"epoch": self.epoch, "table": self.table}
        if self.schema is not None:
            document["shard_key"] = self.shard_key
            document["primary_key"] = self.schema.primary_key
            document["columns"] = [
                [column.name, column.col_type.value, column.nullable]
                for column in self.schema.columns
            ]
        if self.records:
            document["records"] = [
                {
                    name: {"base64": base64.b64encode(value).decode()}
                    if isinstance(value, bytes)
                    else value
                    for name, value in record.items()
                }
                for record in self.records
            ]
        return json.dumps(document)

    @classmethod
    def from_json(cls, line: str) -> _Entry:
        document = json.loads(line)
        schema = None
        if "columns" in document:
            schema = TableSchema(
                document["table"],
                tuple(
                    ColumnDef(name, ColumnType(kind), nullable)
                    for name, kind, nullable in document["columns"]
                ),
                document["primary_key"],
            )
        records = tuple(
            {
                name: base64.b64decode(value["base64"]) if isinstance(value, dict) else value
                for name, value in record.items()
            }
            for record in document.get("records", ())
        )
        return cls(document["epoch"], document["table"], schema, document.get("shard_key"), records)


@dataclass(frozen=True, order=True)
class _Position:
    """How up to date a log is: compare the last epoch, then the length."""

    last_epoch: int
    length: int


@dataclass(frozen=True)
class _Status:
    epoch: int
    position: _Position


@dataclass(frozen=True)
class _Append:
    """Entries following position ``previous``, plus the primary's commit point."""

    epoch: int
    previous: _Position
    entries: tuple[_Entry, ...]
    committed: int


@dataclass(frozen=True)
class _AppendReply:
    accepted: bool
    epoch: int
    length: int


def _write_atomically(path: Path, text: str) -> None:
    temporary = path.with_name(path.name + ".tmp")
    with open(temporary, "w", encoding="utf-8") as stream:
        stream.write(text)
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(temporary, path)


class ShardReplica:
    """One node's copy of a shard: a durable log plus the tables built from it.

    The log is synced before a write is acknowledged. Tables are flushed every few
    entries; after a crash the persisted row counts show which log entries they hold,
    so each entry is applied exactly once.
    """

    def __init__(self, shard_id: int, node: ClusterNode) -> None:
        self.shard_id = shard_id
        self.node = node
        self._log_path = node.path / f"shard_{shard_id}.log"
        self._epoch_path = node.path / f"shard_{shard_id}.epoch"
        self._load()
        node.register_handler(self.method("status"), lambda _: self.status())
        node.register_handler(self.method("claim"), self.claim)
        node.register_handler(self.method("append"), self._handle_append)
        node.on_restart(self._load)

    def method(self, name: str) -> str:
        """Return this shard's RPC method name."""
        return f"shard.{self.shard_id}.{name}"

    def _table_name(self, table: str) -> str:
        """Shards on one node share its catalog, so qualify their table names."""
        return f"{table}__shard_{self.shard_id}"

    def _load(self) -> None:
        self.epoch = int(self._epoch_path.read_text()) if self._epoch_path.exists() else 0
        self.log = self._read_log()
        if self.log:
            self.epoch = max(self.epoch, self.log[-1].epoch)
        self.committed = 0  # Relearned from the primary.
        self.schemas: dict[str, TableSchema] = {}
        self.shard_keys: dict[str, str] = {}
        self._rows: dict[str, dict[Value, RecordId]] = {}
        self._flushed_rows: dict[str, int] = {}
        self._unflushed = 0

    def _read_log(self) -> list[_Entry]:
        if not self._log_path.exists():
            return []
        data = self._log_path.read_bytes()
        complete = data.rfind(b"\n") + 1
        if complete != len(data):
            # A crash cut the last append short, so it was never acknowledged.
            os.truncate(self._log_path, complete)
        try:
            return [_Entry.from_json(line) for line in data[:complete].decode().split("\n") if line]
        except (ValueError, KeyError, TypeError) as exc:
            raise StorageError(f"corrupt shard log {self._log_path}: {exc}") from exc

    @property
    def position(self) -> _Position:
        """Where the log ends."""
        return self._position_at(len(self.log))

    def _position_at(self, length: int) -> _Position:
        return _Position(self.log[length - 1].epoch if length else 0, length)

    def status(self) -> _Status:
        """Report the known epoch and log position."""
        return _Status(self.epoch, self.position)

    def adopt_epoch(self, epoch: int) -> None:
        """Durably refuse every older epoch."""
        if epoch > self.epoch:
            _write_atomically(self._epoch_path, str(epoch))
            self.epoch = epoch

    def claim(self, epoch: int) -> _Status | None:
        """Grant a candidate a new epoch, at most once per epoch; None means refused."""
        if epoch <= self.epoch:
            return None
        self.adopt_epoch(epoch)
        return self.status()

    def append(self, entries: Sequence[_Entry]) -> None:
        """Durably extend the log."""
        self.node.require_alive()
        if not entries:
            return
        with open(self._log_path, "a", encoding="utf-8") as stream:
            stream.writelines(entry.to_json() + "\n" for entry in entries)
            stream.flush()
            os.fsync(stream.fileno())
        self.log.extend(entries)

    def _truncate(self, length: int) -> None:
        if length < self.committed:
            raise DistributedError(f"shard {self.shard_id} would lose committed entries")
        kept = self.log[:length]
        _write_atomically(self._log_path, "".join(entry.to_json() + "\n" for entry in kept))
        self.log = kept

    def request_after(self, length: int) -> _Append:
        """Build the request that sends everything after ``length``."""
        return _Append(
            self.epoch, self._position_at(length), tuple(self.log[length:]), self.committed
        )

    def _handle_append(self, request: _Append) -> _AppendReply:
        if request.epoch < self.epoch:
            return _AppendReply(False, self.epoch, len(self.log))
        self.adopt_epoch(request.epoch)
        start = request.previous.length
        if start > len(self.log) or self._position_at(start) != request.previous:
            # Ask the primary to step back to a point that may match.
            return _AppendReply(False, self.epoch, min(len(self.log), start - 1))
        fresh = 0
        for entry in request.entries:
            index = start + fresh
            if index >= len(self.log):
                break
            if self.log[index].epoch != entry.epoch:
                self._truncate(index)
                break
            fresh += 1
        self.append(request.entries[fresh:])
        matched = start + len(request.entries)
        self.commit(min(request.committed, matched))
        return _AppendReply(True, self.epoch, matched)

    def commit(self, length: int) -> None:
        """Apply log entries up to ``length`` to the tables."""
        while self.committed < length:
            self._apply(self.log[self.committed])
            self.committed += 1
            self._unflushed += 1
        if self._unflushed >= _CHECKPOINT_ENTRIES:
            self.checkpoint()

    def _apply(self, entry: _Entry) -> None:
        if entry.table is None:
            return
        if entry.schema is not None and entry.shard_key is not None:
            key = entry.schema.primary_key
            assert key is not None  # Checked before the entry was logged.
            store = self.node.create_table(
                replace(entry.schema, name=self._table_name(entry.table))
            )
            rows = {row[key]: record_id for record_id, row in store.scan(columns=[key])}
            self.schemas[entry.table] = entry.schema
            self.shard_keys[entry.table] = entry.shard_key
            self._rows[entry.table] = rows
            self._flushed_rows[entry.table] = len(rows)
            return
        remaining = self._flushed_rows[entry.table]
        if remaining >= len(entry.records):  # The tables already held it before a restart.
            self._flushed_rows[entry.table] = remaining - len(entry.records)
            return
        if remaining:
            raise StorageError(
                f"shard {self.shard_id} table {entry.table!r} does not match its log"
            )
        key = self.schemas[entry.table].primary_key
        assert key is not None
        record_ids = self.node.table(self._table_name(entry.table)).insert_records(entry.records)
        for record, record_id in zip(entry.records, record_ids, strict=True):
            self._rows[entry.table][record[key]] = record_id

    def checkpoint(self) -> None:
        """Flush the shard's tables, so a restart has less to apply again."""
        for table in self.schemas:
            self.node.table(self._table_name(table)).flush()
        self._unflushed = 0

    def schema(self, table: str) -> TableSchema:
        """Return a table's schema."""
        try:
            return self.schemas[table]
        except KeyError as exc:
            raise CatalogError(f"table {table!r} does not exist") from exc

    def contains(self, table: str, primary_key: Value) -> bool:
        """Return whether a committed row has this key."""
        self.schema(table)
        return primary_key in self._rows[table]

    def get(self, table: str, primary_key: Value) -> Record | None:
        """Return a committed row, or None."""
        self.node.require_alive()
        if not self.contains(table, primary_key):
            return None
        record_id = self._rows[table][primary_key]
        return self.node.table(self._table_name(table)).get_record(record_id)

    def scan(self, table: str) -> list[Record]:
        """Return every committed row in commit order."""
        self.schema(table)
        return [row for _, row in self.node.table(self._table_name(table)).scan()]


class ReplicatedShardGroup:
    """One shard's replicas: writes through a primary, promotion, and catch-up.

    A dead or restarted primary is replaced automatically by the next operation. A
    primary that is running but cut off fails writes with ``QuorumError``; call
    ``failover`` to move to the majority side.

    ``write_quorum`` counts the primary. It defaults to a majority and may be raised up
    to the number of replicas for fully synchronous writes.
    """

    def __init__(
        self,
        shard_id: int,
        primary: ClusterNode,
        replicas: Sequence[ClusterNode],
        network: NetworkTransport,
        *,
        write_quorum: int | None = None,
        read_from_replica: bool = False,
    ) -> None:
        nodes = [primary, *replicas]
        if len({node.node_id for node in nodes}) != len(nodes):
            raise ValueError("replicas of a shard must be on different nodes")
        self.shard_id = shard_id
        self.network = network
        self.majority = len(nodes) // 2 + 1
        self.write_quorum = self.majority if write_quorum is None else write_quorum
        if not self.majority <= self.write_quorum <= len(nodes):
            raise ValueError(f"write_quorum must be between {self.majority} and {len(nodes)}")
        self.read_from_replica = read_from_replica
        self.members = [ShardReplica(shard_id, node) for node in nodes]
        self.failovers = 0
        self._leader: ShardReplica | None = None
        self._last_leader: ShardReplica | None = None
        self._leader_generation = 0
        self._next_reader = 0
        self._matched: dict[str, int] = {}
        for node in nodes:
            node.on_restart(self.catch_up)

    @property
    def primary_id(self) -> str | None:
        """The current primary's node, or None until a promotion succeeds."""
        leader = self._current_leader()
        return leader.node.node_id if leader is not None else None

    def _current_leader(self) -> ShardReplica | None:
        leader = self._leader
        if (
            leader is None
            or not leader.node.is_alive
            or leader.node.generation != self._leader_generation
        ):
            return None
        return leader

    def _require_leader(self) -> ShardReplica:
        leader = self._current_leader()
        return leader if leader is not None else self.failover()

    def failover(self) -> ShardReplica:
        """Promote an up-to-date replica, preferring one that is not already primary."""
        previous = self._last_leader
        self._leader = None
        for candidate in sorted(self.members, key=lambda member: member is previous):
            if candidate.node.is_alive and self._try_promote(candidate):
                if previous is not None and previous is not candidate:
                    self.failovers += 1
                self._leader = self._last_leader = candidate
                self._leader_generation = candidate.node.generation
                return candidate
        raise QuorumError(f"shard {self.shard_id} has no electable primary")

    def _ask_peers(self, source: ShardReplica, name: str, payload: Any) -> list[_Status]:
        """Collect the statuses returned by reachable peers that did not refuse."""
        replies = []
        for peer in self.members:
            if peer is not source:
                try:
                    reply = self._call(source, peer, name, payload)
                except NetworkError:
                    continue
                if reply is not None:
                    replies.append(reply)
        return replies

    def _try_promote(self, candidate: ShardReplica) -> bool:
        statuses = self._ask_peers(candidate, "status", None)
        if len(statuses) + 1 < self.majority or any(
            status.position > candidate.position for status in statuses
        ):
            return False
        epoch = max(status.epoch for status in [*statuses, candidate.status()]) + 1
        candidate.adopt_epoch(epoch)
        grants = self._ask_peers(candidate, "claim", epoch)
        if len(grants) + 1 < self.majority or any(
            grant.position > candidate.position for grant in grants
        ):
            return False
        # Entries from older epochs may only be committed together with one from this
        # epoch; otherwise a later promotion could still discard them.
        self._matched = {
            peer.node.node_id: len(candidate.log) for peer in self.members if peer is not candidate
        }
        candidate.append([_Entry(epoch)])
        return self._replicate(candidate, self.majority)

    def _call(self, source: ShardReplica, peer: ShardReplica, name: str, payload: Any) -> Any:
        return self.network.call(
            source.node.node_id, peer.node.node_id, source.method(name), payload
        )

    def _send_log(self, leader: ShardReplica, peer: ShardReplica) -> bool:
        """Bring one replica level with the leader; return whether it confirmed."""
        length = self._matched[peer.node.node_id]
        while True:
            try:
                reply = self._call(leader, peer, "append", leader.request_after(length))
            except NetworkError:
                return False
            if reply.accepted:
                self._matched[peer.node.node_id] = reply.length
                return True
            if reply.epoch > leader.epoch:
                self._leader = None  # Another controller promoted a newer primary.
                return False
            length = min(reply.length, length - 1)

    def _replicate(self, leader: ShardReplica, quorum: int) -> bool:
        """Copy the log everywhere reachable, then commit it if a quorum has it."""
        peers = [peer for peer in self.members if peer is not leader]
        confirmed = [peer for peer in peers if self._send_log(leader, peer)]
        if len(confirmed) + 1 < quorum:
            return False
        if leader.committed < len(leader.log):
            leader.commit(len(leader.log))
            for peer in confirmed:
                self._send_log(leader, peer)  # Announce the commit point.
        return True

    def catch_up(self) -> None:
        """Bring reachable replicas up to date.

        Runs after a member restarts and with every write; call it after healing a
        partition to avoid waiting for the next write.
        """
        leader = self._current_leader()
        if leader is not None:
            self._replicate(leader, self.write_quorum)

    def _ready_leader(self) -> ShardReplica:
        """Return a primary whose earlier, unconfirmed writes have been settled."""
        leader = self._require_leader()
        if leader.committed < len(leader.log) and not self._replicate(leader, self.write_quorum):
            raise QuorumError(f"shard {self.shard_id} cannot reach {self.write_quorum} replicas")
        return leader

    def _write(self, leader: ShardReplica, entry: _Entry) -> None:
        leader.append([entry])
        if not self._replicate(leader, self.write_quorum):
            raise QuorumError(
                f"shard {self.shard_id} write was not confirmed by {self.write_quorum} replicas"
            )

    def create_table(self, schema: TableSchema, shard_key: str) -> None:
        """Create a table on every replica; repeating an identical call does nothing."""
        if schema.primary_key is None:
            raise CatalogError("a partitioned table needs a primary key")
        if not {schema.primary_key, shard_key} <= set(schema.column_names()):
            raise CatalogError(f"table {schema.name!r} lacks its primary-key or shard-key column")
        leader = self._ready_leader()
        if schema.name in leader.schemas:
            if (leader.schemas[schema.name], leader.shard_keys[schema.name]) != (schema, shard_key):
                raise CatalogError(f"table {schema.name!r} exists with a different definition")
            return
        self._write(leader, _Entry(leader.epoch, schema.name, schema, shard_key))

    def shard_key(self, table: str) -> str:
        """Return the column a table is partitioned by."""
        leader = self._require_leader()
        leader.schema(table)
        return leader.shard_keys[table]

    def schema(self, table: str) -> TableSchema:
        """Return a table's schema."""
        return self._require_leader().schema(table)

    def validate(self, table: str, records: Sequence[Mapping[str, Value]]) -> None:
        """Reject rows that could not be stored, before anything is logged."""
        leader = self._ready_leader()
        schema = leader.schema(table)
        key = schema.primary_key
        assert key is not None
        store = leader.node.table(leader._table_name(table))
        limit = leader.node.disk.page_size - HEADER_SIZE - SLOT_ENTRY_SIZE
        seen: set[Value] = set()
        for record in records:
            unknown = set(record) - set(schema.column_names())
            if unknown:
                raise CatalogError(f"unknown column {min(unknown)!r} in table {table!r}")
            try:
                size = len(store.layout.encode_records(schema, [record]))
            except UnicodeError as exc:
                raise CatalogError(f"text cannot be encoded as UTF-8: {exc}") from exc
            if size > limit:
                raise StorageError("record is too large to fit in one page")
            value = record.get(key)
            if value is None:
                raise CatalogError(f"primary key {key!r} must not be NULL")
            if value in seen or leader.contains(table, value):
                raise DuplicateKeyError(f"{table}.{key} {value!r} already exists")
            seen.add(value)

    def insert(self, table: str, records: Sequence[Mapping[str, Value]]) -> None:
        """Insert all rows or none, returning once a quorum has stored them."""
        self.validate(table, records)
        if records:
            leader = self._ready_leader()
            entry = _Entry(leader.epoch, table, records=tuple(dict(row) for row in records))
            self._write(leader, entry)

    def _reader(self, read_from_replica: bool | None) -> ShardReplica:
        """Pick the primary, or rotate over replicas that hold everything committed."""
        leader = self._require_leader()
        if not (self.read_from_replica if read_from_replica is None else read_from_replica):
            return leader
        current = [
            member
            for member in self.members
            if member is not leader
            and member.node.is_alive
            and member.epoch == leader.epoch
            and member.committed == leader.committed
        ]
        if not current:
            return leader
        self._next_reader += 1
        return current[self._next_reader % len(current)]

    def get(
        self, table: str, primary_key: Value, *, read_from_replica: bool | None = None
    ) -> Record | None:
        """Return one committed row, or None."""
        return self._reader(read_from_replica).get(table, primary_key)

    def scan(self, table: str, *, read_from_replica: bool | None = None) -> list[Record]:
        """Return every committed row of this shard."""
        return self._reader(read_from_replica).scan(table)


class PartitionedCluster:
    """Tables split over replicated shards by a router.

    ``shard_key`` is the default partitioning column. Primary keys are unique within a
    shard, hence globally only when they are also the shard key. A batch is atomic per
    shard; cross-shard atomicity needs two-phase commit.
    """

    def __init__(
        self,
        network: InProcessNetwork,
        groups: Sequence[ReplicatedShardGroup],
        router: ShardRouter,
        shard_key: str,
    ) -> None:
        if len(groups) != router.num_shards:
            raise ValueError(f"router needs {router.num_shards} shard groups, got {len(groups)}")
        self.network = network
        self.groups = list(groups)
        self.router = router
        self.shard_key = shard_key

    @classmethod
    def open(
        cls,
        data_dir: Path,
        router: ShardRouter,
        shard_key: str,
        *,
        num_nodes: int = 3,
        replication_factor: int = 3,
        write_quorum: int | None = None,
        read_from_replica: bool = False,
    ) -> Self:
        """Create or reopen a cluster of ``node_0 .. node_N`` under ``data_dir``.

        Shard ``s`` starts with its primary on node ``s % num_nodes`` and replicas on
        the following nodes. Reopening with another layout is refused, because
        existing rows would no longer be found.
        """
        if not 1 <= replication_factor <= num_nodes:
            raise ValueError("replication_factor must be between 1 and num_nodes")
        data_dir = Path(data_dir)
        data_dir.mkdir(parents=True, exist_ok=True)
        layout = {
            "router": router.describe(),
            "num_nodes": num_nodes,
            "replication_factor": replication_factor,
        }
        path = data_dir / "cluster.json"
        if not path.exists():
            _write_atomically(path, json.dumps(layout, indent=2) + "\n")
        elif json.loads(path.read_text(encoding="utf-8")) != layout:
            raise DistributedError(f"cluster at {data_dir} was created with a different layout")
        nodes = [ClusterNode(f"node_{number}", data_dir) for number in range(num_nodes)]
        network = InProcessNetwork(nodes)
        groups = []
        for shard in range(router.num_shards):
            primary, *replicas = (
                nodes[(shard + offset) % num_nodes] for offset in range(replication_factor)
            )
            groups.append(
                ReplicatedShardGroup(
                    shard,
                    primary,
                    replicas,
                    network,
                    write_quorum=write_quorum,
                    read_from_replica=read_from_replica,
                )
            )
        return cls(network, groups, router, shard_key)

    def create_table(self, schema: TableSchema, shard_key: str | None = None) -> None:
        """Create a table on every shard; safe to repeat after a failure."""
        for group in self.groups:
            group.create_table(schema, shard_key or self.shard_key)

    def _group(self, table: str, key: Value) -> ReplicatedShardGroup:
        """Route a shard-key value, giving equal FLOAT keys such as 1 and 1.0 one shard."""
        first = self.groups[0]
        name = first.shard_key(table)
        kind = next(c.col_type for c in first.schema(table).columns if c.name == name)
        if kind == ColumnType.FLOAT and isinstance(key, int):
            key = float(key)
        return self.groups[self.router.shard_for(key)]

    def insert(self, table: str, record: Mapping[str, Value]) -> int:
        """Insert one row and return its shard."""
        group = self._group(table, record.get(self.groups[0].shard_key(table)))
        group.insert(table, [record])
        return group.shard_id

    def insert_many(self, table: str, records: Iterable[Mapping[str, Value]]) -> dict[int, int]:
        """Insert rows as one batch per shard and return the row count of each shard.

        Every row is validated first. If a shard then loses its quorum, batches already
        committed on other shards remain.
        """
        name = self.groups[0].shard_key(table)
        batches: dict[int, list[Mapping[str, Value]]] = {}
        for record in records:
            batches.setdefault(self._group(table, record.get(name)).shard_id, []).append(record)
        for shard, batch in batches.items():
            self.groups[shard].validate(table, batch)
        for shard, batch in batches.items():
            self.groups[shard].insert(table, batch)
        return {shard: len(batch) for shard, batch in sorted(batches.items())}

    def get(self, table: str, shard_key: Value, primary_key: Value) -> Record | None:
        """Read one row from the single shard that can hold it."""
        return self._group(table, shard_key).get(table, primary_key)

    def scan(self, table: str) -> Iterator[Record]:
        """Gather rows from every shard, in shard order."""
        for group in self.groups:
            yield from group.scan(table)

    def catch_up(self) -> None:
        """Bring reachable replicas of every shard up to date."""
        for group in self.groups:
            group.catch_up()

    def close(self) -> None:
        """Flush and stop every running node."""
        for group in self.groups:
            for member in group.members:
                if member.node.is_alive:
                    member.checkpoint()
        for node in self.network.nodes.values():
            node.kill()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.close()


__all__ = [
    "DuplicateKeyError",
    "HashShardRouter",
    "KeyShardRouter",
    "PartitionedCluster",
    "QuorumError",
    "ReplicatedShardGroup",
    "ShardReplica",
    "ShardRouter",
]
