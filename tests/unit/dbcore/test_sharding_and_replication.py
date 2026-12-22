"""Cluster nodes, the simulated network, sharding, and replication (issue #33)."""

from __future__ import annotations

import contextlib
import csv
import tempfile
from collections import Counter
from pathlib import Path

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from dbcore.catalog import ColumnDef, TableSchema
from dbcore.distributed import (
    ClusterNode,
    DistributedError,
    DuplicateKeyError,
    HashShardRouter,
    InProcessNetwork,
    KeyShardRouter,
    NetworkError,
    NodeDownError,
    PartitionedCluster,
    QuorumError,
    ReplicatedShardGroup,
)
from dbcore.errors import CatalogError, StorageError
from dbcore.types import ColumnType, Record
from ticketdesk.schema import CUSTOMERS_SCHEMA, TICKETS_SCHEMA

TICKETS_CSV = Path(__file__).resolve().parents[3] / "data" / "samples" / "tickets.csv"
CHANNELS = {"email": 0, "webform": 1, "call_center": 2, "whatsapp": 3}
ITEMS = TableSchema(
    "items",
    (
        ColumnDef("id", ColumnType.INT),
        ColumnDef("data", ColumnType.BYTES, nullable=True),
        ColumnDef("score", ColumnType.FLOAT, nullable=True),
        ColumnDef("note", ColumnType.TEXT, nullable=True),
    ),
    "id",
)
NODES = ("n0", "n1", "n2")


@pytest.fixture(scope="module")
def tickets() -> list[Record]:
    with TICKETS_CSV.open(encoding="utf-8", newline="") as stream:
        return [dict(row) for row in csv.DictReader(stream)]


def _group(path: Path, **options: int | bool) -> tuple[InProcessNetwork, ReplicatedShardGroup]:
    nodes = [ClusterNode(name, path) for name in NODES]
    network = InProcessNetwork(nodes)
    group = ReplicatedShardGroup(0, nodes[0], nodes[1:], network, **options)  # ty: ignore[invalid-argument-type]
    return network, group


@pytest.fixture
def shard(tmp_path: Path) -> tuple[InProcessNetwork, ReplicatedShardGroup]:
    network, group = _group(tmp_path)
    group.create_table(ITEMS, "id")
    return network, group


def _ids(group: ReplicatedShardGroup, **options: bool) -> list[object]:
    return sorted(row["id"] for row in group.scan("items", **options))  # ty: ignore[invalid-argument-type]


def _assert_replicas_match(group: ReplicatedShardGroup) -> None:
    first, *others = group.members
    for other in others:
        assert other.log == first.log
        assert other.committed == first.committed == len(first.log)
        assert other.scan("items") == first.scan("items")


# Nodes and network


def test_node_storage_is_private_and_kill_loses_unflushed_pages(tmp_path: Path) -> None:
    one, two = ClusterNode("one", tmp_path), ClusterNode("two", tmp_path)
    table = one.create_table(ITEMS)
    table.insert_record({"id": 1})
    table.flush()
    table.insert_record({"id": 2})
    one.kill()
    one.kill()
    with pytest.raises(NodeDownError):
        one.table("items")
    generation = one.generation
    one.restart()
    assert one.generation == generation + 1
    assert [row["id"] for _, row in one.table("items").scan()] == [1]
    assert two.tables == {}
    with pytest.raises(CatalogError):
        two.table("items")
    with pytest.raises(ValueError):
        ClusterNode("../escape", tmp_path)
    one.kill()
    two.kill()


def test_network_faults(tmp_path: Path) -> None:
    nodes = [ClusterNode(name, tmp_path) for name in NODES]
    network = InProcessNetwork(nodes, timeout_ms=100)
    received: list[object] = []
    nodes[1].register_handler("echo", lambda payload: received.append(payload) or payload)
    message = {"rows": [1]}
    reply = network.call("n0", "n1", "echo", message)
    assert reply == message
    assert reply is not message and received[0] is not message

    network.partition(["n0"], ["n1", "n2"])
    with pytest.raises(NetworkError, match="partition"):
        network.call("n0", "n1", "echo", 1)
    assert network.call("n2", "n1", "echo", 2) == 2
    network.heal_partitions()

    network.drop_next("n0", "n1")
    with pytest.raises(NetworkError, match="lost"):
        network.call("n0", "n1", "echo", "request lost")
    network.drop_next("n1", "n0")
    with pytest.raises(NetworkError, match="lost"):
        network.call("n0", "n1", "echo", "reply lost")
    assert received == [{"rows": [1]}, 2, "reply lost"]

    network.set_delay_ms("n0", "n1", 60)
    assert network.call("n0", "n1", "echo", 3) == 3
    assert network.clock_ms == 60
    network.set_delay_ms("n1", "n0", 60)
    with pytest.raises(NetworkError, match="timed out"):
        network.call("n0", "n1", "echo", 4)

    network.kill_node("n1")
    with pytest.raises(NodeDownError):
        network.call("n0", "n1", "echo", 5)
    with pytest.raises(NodeDownError):
        network.call("n1", "n0", "echo", 5)
    with pytest.raises(DistributedError, match="does not serve"):
        network.call("n0", "n2", "missing", 5)
    for node in nodes:
        node.kill()


def test_drop_rate_is_reproducible(tmp_path: Path) -> None:
    nodes = [ClusterNode(name, tmp_path) for name in NODES]
    nodes[1].register_handler("ping", lambda _: True)

    def outcomes(seed: int) -> list[bool]:
        network = InProcessNetwork(nodes, seed=seed)
        network.set_drop_rate(0.3)
        results = []
        for _ in range(50):
            try:
                results.append(network.call("n0", "n1", "ping", None))
            except NetworkError:
                results.append(False)
        return results

    assert outcomes(1) == outcomes(1) != outcomes(2)
    assert 5 < sum(outcomes(1)) < 45
    for node in nodes:
        node.kill()


# Routers


def test_routers() -> None:
    router = HashShardRouter(3)
    # Fixed values: placement must not change between processes or releases.
    assert [router.shard_for(f"T00000{n}") for n in range(1, 7)] == [0, 2, 0, 0, 1, 2]
    keyed = KeyShardRouter(CHANNELS)
    assert keyed.num_shards == 4
    assert keyed.shard_for("call_center") == 2
    for key in ("fax", None, 1):
        with pytest.raises(DistributedError):
            keyed.shard_for(key)
    with pytest.raises(DistributedError):
        router.shard_for(None)
    for mapping in ({}, {"a": 1}, {"a": 0, "b": 2}):
        with pytest.raises(ValueError):
            KeyShardRouter(mapping)
    with pytest.raises(ValueError):
        HashShardRouter(0)


# Partitioned tables over the EVA workload


def test_hash_sharding_all_tickets(tmp_path: Path, tickets: list[Record]) -> None:
    with PartitionedCluster.open(tmp_path, HashShardRouter(3), "ticket_id") as cluster:
        cluster.create_table(TICKETS_SCHEMA)
        counts = cluster.insert_many("tickets", tickets)
        assert sum(counts.values()) == 3000
        assert all(900 <= count <= 1100 for count in counts.values())
        assert [group.primary_id for group in cluster.groups] == ["node_0", "node_1", "node_2"]
        rows = sorted(cluster.scan("tickets"), key=lambda row: str(row["ticket_id"]))
        assert rows == tickets
        assert cluster.get("tickets", "T000004", "T000004") == tickets[3]
        assert cluster.get("tickets", "nope", "nope") is None
    with PartitionedCluster.open(tmp_path, HashShardRouter(3), "ticket_id") as cluster:
        assert sum(1 for _ in cluster.scan("tickets")) == 3000
        with pytest.raises(DuplicateKeyError):
            cluster.insert("tickets", tickets[0])
    with pytest.raises(DistributedError, match="different layout"):
        PartitionedCluster.open(tmp_path, HashShardRouter(4), "ticket_id")


def test_key_sharding_all_tickets(tmp_path: Path, tickets: list[Record]) -> None:
    with PartitionedCluster.open(tmp_path, KeyShardRouter(CHANNELS), "channel") as cluster:
        cluster.create_table(TICKETS_SCHEMA)
        counts = cluster.insert_many("tickets", tickets)
        expected = Counter(CHANNELS[str(row["channel"])] for row in tickets)
        assert counts == expected
        assert max(counts.values()) < 1.3 * min(counts.values())
        for channel, number in CHANNELS.items():
            assert {row["channel"] for row in cluster.groups[number].scan("tickets")} == {channel}
        rows = sorted(cluster.scan("tickets"), key=lambda row: str(row["ticket_id"]))
        assert rows == tickets
        assert cluster.get("tickets", tickets[0]["channel"], "T000001") == tickets[0]
        with pytest.raises(DistributedError):
            cluster.insert("tickets", tickets[0] | {"ticket_id": "X", "channel": "fax"})
        with pytest.raises(CatalogError, match="shard-key"):
            cluster.create_table(CUSTOMERS_SCHEMA)


def test_node_crash_keeps_every_ticket_available(tmp_path: Path, tickets: list[Record]) -> None:
    with PartitionedCluster.open(tmp_path, HashShardRouter(3), "ticket_id") as cluster:
        cluster.create_table(TICKETS_SCHEMA)
        cluster.create_table(CUSTOMERS_SCHEMA, shard_key="customer_id")
        cluster.insert_many("tickets", tickets[:300])
        cluster.network.kill_node("node_0")
        assert cluster.groups[0].primary_id is None
        rows = sorted(cluster.scan("tickets"), key=lambda row: str(row["ticket_id"]))
        assert rows == tickets[:300]
        assert cluster.groups[0].primary_id == "node_1"
        assert cluster.groups[0].failovers == 1
        cluster.insert_many("tickets", tickets[300:600])
        for row in tickets[600:606]:
            cluster.insert("tickets", row)
        cluster.network.restart_node("node_0")
        for group in cluster.groups:
            first, *others = group.members
            for other in others:
                assert other.log == first.log
                assert other.scan("tickets") == first.scan("tickets")
        cluster.network.kill_node("node_1")
        assert sum(1 for _ in cluster.scan("tickets")) == 606


def test_float_shard_keys_route_by_value(tmp_path: Path) -> None:
    with PartitionedCluster.open(tmp_path, HashShardRouter(5), "score") as cluster:
        cluster.create_table(ITEMS)
        for number in range(10):
            cluster.insert("items", {"id": number, "score": number})
            assert cluster.get("items", float(number), number) is not None
            assert cluster.get("items", number, number) is not None


# Replication


def test_values_survive_replication_and_restart(
    shard: tuple[InProcessNetwork, ReplicatedShardGroup],
) -> None:
    network, group = shard
    rows: list[Record] = [
        {"id": 1, "data": b"\x00\xff\n", "score": 0.1, "note": "سطر\nline \u2028 '\""},
        {"id": -(1 << 63), "data": None, "score": None, "note": ""},
    ]
    group.insert("items", rows)
    for name in NODES:
        network.kill_node(name)
    for name in NODES:
        network.restart_node(name)
    assert group.scan("items") == rows
    _assert_replicas_match(group)
    assert group.get("items", 1, read_from_replica=True) == rows[0]


def test_invalid_rows_are_never_logged(
    shard: tuple[InProcessNetwork, ReplicatedShardGroup],
) -> None:
    _, group = shard
    group.insert("items", [{"id": 1}])
    before = group.members[0].position
    cases: list[tuple[list[Record], type[Exception]]] = [
        ([{"id": 2}, {"id": 1}], DuplicateKeyError),
        ([{"id": 2}, {"id": 2}], DuplicateKeyError),
        ([{"id": 2}, {"id": "text"}], CatalogError),
        ([{"id": 2}, {"note": "no key"}], CatalogError),
        ([{"id": 2, "typo": 1}], CatalogError),
        ([{"id": 2, "note": "\ud800"}], CatalogError),
        ([{"id": 2, "note": "x" * 5000}], StorageError),
    ]
    for rows, error in cases:
        with pytest.raises(error):
            group.insert("items", rows)
    with pytest.raises(CatalogError):
        group.insert("missing", [{"id": 2}])
    with pytest.raises(CatalogError):
        group.create_table(TableSchema("items", ITEMS.columns[:1], "id"), "id")
    group.create_table(ITEMS, "id")
    group.insert("items", [])
    assert group.members[0].position == before
    assert _ids(group) == [1]


def test_reads_can_be_served_by_current_replicas_only(
    shard: tuple[InProcessNetwork, ReplicatedShardGroup],
) -> None:
    network, group = shard
    group.insert("items", [{"id": 1}])
    readers = {group._reader(True).node.node_id for _ in range(4)}
    assert readers == {"n1", "n2"}
    assert group._reader(None).node.node_id == "n0"
    network.partition(["n0"], ["n1"])
    group.insert("items", [{"id": 2}])
    assert {group._reader(True).node.node_id for _ in range(4)} == {"n2"}
    assert _ids(group, read_from_replica=True) == [1, 2]
    network.heal_partitions()
    group.catch_up()
    _assert_replicas_match(group)


def test_write_without_quorum_is_invisible_then_settles(
    shard: tuple[InProcessNetwork, ReplicatedShardGroup],
) -> None:
    network, group = shard
    network.partition(["n0"], ["n1", "n2"])
    with pytest.raises(QuorumError):
        group.insert("items", [{"id": 1}])
    assert _ids(group) == []
    network.heal_partitions()
    with pytest.raises(DuplicateKeyError):  # The retry learns that the first one landed.
        group.insert("items", [{"id": 1}])
    assert _ids(group) == [1]
    _assert_replicas_match(group)


def test_partitioned_primary_cannot_split_the_shard(
    shard: tuple[InProcessNetwork, ReplicatedShardGroup],
) -> None:
    network, group = shard
    group.insert("items", [{"id": 1}])
    network.partition(["n0"], ["n1", "n2"])
    with pytest.raises(QuorumError):
        group.insert("items", [{"id": 100}])
    old = group.members[0]
    group.failover()
    assert group.primary_id == "n1"
    group.insert("items", [{"id": 2}])
    assert old.contains("items", 2) is False
    network.heal_partitions()
    # The deposed primary is refused by a replica that has seen the newer epoch.
    reply = network.call("n0", "n1", old.method("append"), old.request_after(len(old.log)))
    assert not reply.accepted and reply.epoch > old.epoch
    group.catch_up()
    assert _ids(group) == [1, 2]
    _assert_replicas_match(group)


def test_unacknowledged_write_survives_when_replicas_stored_it(
    shard: tuple[InProcessNetwork, ReplicatedShardGroup],
) -> None:
    network, group = shard
    network.drop_next("n1", "n0")
    network.drop_next("n2", "n0")
    with pytest.raises(QuorumError):
        group.insert("items", [{"id": 1}])
    network.kill_node("n0")
    assert _ids(group) == [1]
    network.restart_node("n0")
    _assert_replicas_match(group)


def test_stale_replica_is_not_promoted(
    shard: tuple[InProcessNetwork, ReplicatedShardGroup],
) -> None:
    network, group = shard
    network.kill_node("n1")
    group.insert("items", [{"id": 1}])
    network.partition(["n0"], ["n1"])  # n1 rejoins without catching up.
    network.restart_node("n1")
    network.kill_node("n0")
    assert _ids(group) == [1]
    assert group.primary_id == "n2"


def test_interrupted_promotions_never_share_an_epoch(
    shard: tuple[InProcessNetwork, ReplicatedShardGroup],
) -> None:
    """A failed candidate keeps a log entry that a later primary must overwrite."""
    network, group = shard
    first = group.members[0]
    network.partition(["n0"], ["n1", "n2"])
    with pytest.raises(QuorumError):
        group.insert("items", [{"id": 1}])
    network.heal_partitions()
    # n0 wins its claim, but its first entry reaches nobody.
    epoch = first.epoch + 1
    first.adopt_epoch(epoch)
    assert network.call("n0", "n1", first.method("claim"), epoch) is not None
    assert network.call("n0", "n2", first.method("claim"), epoch) is not None
    assert network.call("n0", "n2", first.method("claim"), epoch) is None
    network.kill_node("n0")
    group.insert("items", [{"id": 2}])
    assert group.members[1].epoch > epoch
    network.restart_node("n0")
    assert _ids(group) == [2]
    _assert_replicas_match(group)


def test_no_majority_means_no_primary_until_a_node_returns(
    shard: tuple[InProcessNetwork, ReplicatedShardGroup],
) -> None:
    network, group = shard
    group.insert("items", [{"id": 1}])
    network.kill_node("n0")
    network.kill_node("n1")
    with pytest.raises(QuorumError):
        group.scan("items")
    network.restart_node("n1")
    assert _ids(group) == [1]


def test_synchronous_writes_need_every_replica(tmp_path: Path) -> None:
    network, group = _group(tmp_path, write_quorum=3)
    group.create_table(ITEMS, "id")
    network.kill_node("n2")
    with pytest.raises(QuorumError):
        group.insert("items", [{"id": 1}])
    network.restart_node("n2")
    assert _ids(group) == [1]
    with pytest.raises(ValueError):
        _group(tmp_path / "other", write_quorum=1)


def test_torn_log_tail_is_dropped(shard: tuple[InProcessNetwork, ReplicatedShardGroup]) -> None:
    network, group = shard
    group.insert("items", [{"id": 1}])
    network.kill_node("n2")
    path = group.members[2].node.path / "shard_0.log"
    intact = path.read_bytes()
    path.write_bytes(intact + b'{"epoch": 1, "tab')
    network.restart_node("n2")
    assert path.read_bytes() == intact
    _assert_replicas_match(group)
    network.kill_node("n2")
    path.write_bytes(b"garbage\n" + intact)
    with pytest.raises(StorageError, match="corrupt"):
        network.restart_node("n2")


def test_restart_applies_each_entry_once(
    shard: tuple[InProcessNetwork, ReplicatedShardGroup],
) -> None:
    network, group = shard
    other = TableSchema("other", ITEMS.columns, "id")
    group.create_table(other, "id")
    for number in range(100):  # Crosses a checkpoint, leaving later rows unflushed.
        group.insert("items" if number % 3 else "other", [{"id": number}])
    member = group.members[1]
    member.node.table("items__shard_0").flush()  # Crash between two table flushes.
    network.kill_node("n1")
    network.restart_node("n1")
    _assert_replicas_match(group)
    assert member.scan("other") == group.members[0].scan("other")
    assert len(group.scan("items")) + len(group.scan("other")) == 100


_ACTIONS = st.one_of(
    st.tuples(st.just("insert"), st.just("n0")),
    st.tuples(st.sampled_from(["kill", "restart", "isolate"]), st.sampled_from(NODES)),
    st.tuples(st.sampled_from(["heal", "failover", "lossy", "reliable"]), st.just("n0")),
)


@settings(max_examples=120, deadline=None)
@given(actions=st.lists(_ACTIONS, max_size=30), seed=st.integers(0, 1000))
def test_confirmed_writes_survive_any_fault_sequence(
    actions: list[tuple[str, str]], seed: int
) -> None:
    with tempfile.TemporaryDirectory() as directory:
        nodes = [ClusterNode(name, Path(directory)) for name in NODES]
        network = InProcessNetwork(nodes, seed=seed)
        group = ReplicatedShardGroup(0, nodes[0], nodes[1:], network)
        group.create_table(ITEMS, "id")
        confirmed: set[int] = set()
        attempted: set[int] = set()
        for number, (action, name) in enumerate(actions):
            if action == "insert":
                attempted.add(number)
                try:
                    group.insert("items", [{"id": number}])
                    confirmed.add(number)
                except QuorumError:
                    pass
            elif action == "kill":
                network.kill_node(name)
            elif action == "restart":
                network.restart_node(name)
            elif action == "isolate":
                network.partition([name], [other for other in NODES if other != name])
            elif action == "heal":
                network.heal_partitions()
            elif action == "failover":
                with contextlib.suppress(QuorumError):
                    group.failover()
            else:
                network.set_drop_rate(0.3 if action == "lossy" else 0.0)
            try:
                visible = set(_ids(group))
            except QuorumError:
                continue
            assert confirmed <= visible <= attempted
        network.set_drop_rate(0.0)
        network.heal_partitions()
        for name in NODES:
            network.restart_node(name)
        group.insert("items", [{"id": 1000}])
        assert confirmed | {1000} <= set(_ids(group)) <= attempted | {1000}
        _assert_replicas_match(group)
        for node in nodes:
            node.kill()
