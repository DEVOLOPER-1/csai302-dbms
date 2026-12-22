"""Raft schedules use logical ticks, durable node directories and no sleeps."""

from __future__ import annotations

from pathlib import Path

import pytest

from dbcore.distributed.raft import (
    AppendEntriesArgs,
    Command,
    RaftCluster,
    RaftRole,
    RequestVoteArgs,
)


@pytest.mark.parametrize("size", [1, 3, 5])
@pytest.mark.parametrize("seed", [0, 302, 42])
def test_election_replication_and_restart(tmp_path: Path, size: int, seed: int) -> None:
    cluster = RaftCluster(tmp_path, [f"n{i}" for i in range(size)], seed=seed)
    leader = cluster.elect()
    for i in range(20):
        command: Command = {"ticket_id": f"T{i:06}", "value": i}
        assert leader.propose(command)[0]
    cluster.tick(4)
    reference = cluster.applied[leader.node_id]
    assert len(reference) == 20
    assert all(cluster.applied[n] == reference for n in cluster.ids)
    for name in cluster.ids:
        cluster.kill_node(name)
    for name in cluster.ids:
        cluster.restart_node(name)
    leader = cluster.elect()
    assert leader.propose({"ticket_id": "after-restart"})[0]
    cluster.tick(4)
    assert all(cluster.applied[n] == cluster.applied[leader.node_id] for n in cluster.ids)


@pytest.mark.parametrize("size", [3, 5])
def test_leader_crash_and_catch_up(tmp_path: Path, size: int) -> None:
    cluster = RaftCluster(tmp_path, [f"n{i}" for i in range(size)])
    old = cluster.elect()
    assert old.propose("before")[0]
    cluster.kill_node(old.node_id)
    new = cluster.elect()
    assert new.node_id != old.node_id and new.current_term > old.current_term
    assert new.propose("after")[0]
    cluster.restart_node(old.node_id)
    cluster.tick(6)
    assert cluster.nodes[old.node_id].role == RaftRole.FOLLOWER
    assert all(cluster.applied[n] == ["before", "after"] for n in cluster.ids)


@pytest.mark.parametrize("seed", range(10))
def test_partition_cannot_commit_and_suffix_repair(tmp_path: Path, seed: int) -> None:
    cluster = RaftCluster(tmp_path, seed=seed)
    old = cluster.elect()
    assert old.propose("prefix")[0]
    majority = [n for n in cluster.ids if n != old.node_id]
    cluster.partition([old.node_id], majority)
    success, index = old.propose("minority-uncommitted")
    assert not success and old.commit_index < index
    cluster.tick(80)
    candidates = [cluster.nodes[n] for n in majority if cluster.nodes[n].role == RaftRole.LEADER]
    assert len(candidates) == 1
    new = candidates[0]
    assert new.propose("majority-committed")[0]
    cluster.heal_partitions()
    cluster.tick(30)
    assert old.role == RaftRole.FOLLOWER
    assert all(cluster.applied[n] == ["prefix", "majority-committed"] for n in cluster.ids)
    assert all(cluster.nodes[n].log == new.log for n in cluster.ids)


def test_vote_up_to_date_and_persistence(tmp_path: Path) -> None:
    cluster = RaftCluster(tmp_path)
    leader = cluster.elect()
    assert leader.propose("value")[0]
    follower = next(n for n in cluster.nodes.values() if n is not leader)
    term = follower.current_term + 1
    stale = RequestVoteArgs(term, leader.node_id, 0, 0)
    assert not follower.handle_request_vote(stale).vote_granted
    args = RequestVoteArgs(term, leader.node_id, leader.last_log_index, leader.last_log_term)
    assert follower.handle_request_vote(args).vote_granted
    cluster.kill_node(follower.node_id)
    cluster.restart_node(follower.node_id)
    other = next(n for n in cluster.ids if n not in (follower.node_id, leader.node_id))
    assert (
        not cluster.nodes[follower.node_id]
        .handle_request_vote(
            RequestVoteArgs(term, other, leader.last_log_index, leader.last_log_term)
        )
        .vote_granted
    )


def test_stale_rpc_and_heartbeat_does_not_truncate_suffix(tmp_path: Path) -> None:
    cluster = RaftCluster(tmp_path)
    leader = cluster.elect()
    assert leader.propose("value")[0]
    follower = next(n for n in cluster.nodes.values() if n is not leader)
    saved = list(follower.log)
    reply = follower.handle_append_entries(
        AppendEntriesArgs(leader.current_term, leader.node_id, 0, 0, (), 0)
    )
    assert reply.success and follower.log == saved
    assert not follower.handle_append_entries(
        AppendEntriesArgs(leader.current_term - 1, leader.node_id, 0, 0, (), 0)
    ).success
    assert not follower.handle_append_entries(
        AppendEntriesArgs(leader.current_term, leader.node_id, 999, 1, (), 0)
    ).success


def test_no_quorum_and_input_copy(tmp_path: Path) -> None:
    cluster = RaftCluster(tmp_path)
    leader = cluster.elect()
    for name in cluster.ids:
        if name != leader.node_id:
            cluster.kill_node(name)
    command: Command = {"x": [1]}
    assert not leader.propose(command)[0]
    assert isinstance(command, dict) and isinstance(command["x"], list)
    command["x"].append(2)
    assert leader.log[-1].command == {"x": [1]}
    assert cluster.applied[leader.node_id] == []
    with pytest.raises(ValueError):
        leader.propose(float("nan"))


def test_inherited_entry_commits_via_new_term_noop(tmp_path: Path) -> None:
    cluster = RaftCluster(tmp_path)
    old = cluster.elect()
    # Model leader failure after one follower stores the entry but before the
    # leader receives its reply; no node has marked the new entry committed.
    other = [n for n in cluster.ids if n != old.node_id]
    cluster.partition([old.node_id], other)
    assert not old.propose("inherited")[0]
    receiver = cluster.nodes[other[0]]
    receiver.handle_append_entries(
        AppendEntriesArgs(old.current_term, old.node_id, 0, 0, tuple(old.log), old.commit_index)
    )
    assert receiver.commit_index < receiver.last_log_index
    cluster.kill_node(old.node_id)
    cluster.heal_partitions()
    receiver.start_election()
    assert receiver.role == RaftRole.LEADER
    assert cluster.applied[receiver.node_id] == ["inherited"]
    cluster.tick(4)
    assert cluster.applied[other[1]] == ["inherited"]


@pytest.mark.parametrize("seed", range(12))
def test_adversarial_schedules_preserve_committed_prefix(tmp_path: Path, seed: int) -> None:
    import random

    rng = random.Random(seed)
    cluster = RaftCluster(tmp_path, seed=seed)
    for step in range(60):
        action = rng.randrange(5)
        if action == 0:
            cluster.partition([rng.choice(cluster.ids)], list(cluster.ids))
        elif action == 1:
            cluster.heal_partitions()
        elif action == 2:
            name = rng.choice(cluster.ids)
            if name in cluster.alive:
                cluster.kill_node(name)
            else:
                cluster.restart_node(name)
        elif action == 3:
            for leader in cluster.leaders():
                leader.propose({"sequence": step})
        cluster.tick(rng.randrange(1, 10))
        for a in cluster.nodes.values():
            for b in cluster.nodes.values():
                end = min(a.commit_index, b.commit_index)
                assert a.log[:end] == b.log[:end]
    cluster.heal_partitions()
    for name in cluster.ids:
        if name not in cluster.alive:
            cluster.restart_node(name)
    cluster.tick(80)
    leader = cluster.elect()
    assert leader.propose("final")[0]
    cluster.tick(6)
    assert all(cluster.applied[n] == cluster.applied[leader.node_id] for n in cluster.ids)


def test_table_store_state_machine_callback(tmp_path: Path) -> None:
    from contextlib import ExitStack

    from dbcore.catalog import ColumnDef, TableSchema
    from dbcore.storage import BufferPool, DiskManager, RowLayout, TableStore
    from dbcore.storage.buffer.policies import LRUPolicy
    from dbcore.types import ColumnType

    schema = TableSchema("tickets", (ColumnDef("ticket_id", ColumnType.TEXT),), "ticket_id")
    cluster = RaftCluster(tmp_path / "raft")
    with ExitStack() as stack:
        stores = {}
        for name, node in cluster.nodes.items():
            root = tmp_path / name
            root.mkdir()
            disk = stack.enter_context(DiskManager(root / "pages.db"))
            pool = BufferPool(disk, LRUPolicy(2), capacity=2)
            store = TableStore(schema, pool, RowLayout())
            stores[name] = store

            def apply(command, table=store):
                assert isinstance(command, dict) and isinstance(command["ticket_id"], str)
                key = command["ticket_id"]
                if not any(r["ticket_id"] == key for _, r in table.scan()):
                    table.insert_record({"ticket_id": key})
                    table.flush()

            node.apply_fn = apply
        assert cluster.elect().propose({"ticket_id": "T002701"})[0]
        cluster.tick(4)
        assert all(
            [r for _, r in table.scan()] == [{"ticket_id": "T002701"}] for table in stores.values()
        )
