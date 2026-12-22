"""Deterministic, persistent Raft with a transport-injected consensus node.

Fixed membership, single-threaded event-loop use; no leases or read-index API.
Callbacks must be deterministic and idempotent on replay (e.g. keyed upserts).
A restarted application rebuilds its state by replaying committed entries; an
external durable state machine must deduplicate command IDs itself. The harness
uses logical ticks, synchronous RPCs and no wall-clock sleeps or real networking.
"""

from __future__ import annotations

import json
import os
import random
import tempfile
from collections.abc import Callable, Sequence
from dataclasses import asdict, dataclass
from enum import StrEnum
from pathlib import Path
from typing import Protocol

type Command = str | int | float | bool | None | list[Command] | dict[str, Command]


class RaftRole(StrEnum):
    FOLLOWER = "FOLLOWER"
    CANDIDATE = "CANDIDATE"
    LEADER = "LEADER"


@dataclass(frozen=True)
class RaftLogEntry:
    term: int
    index: int
    command: Command
    internal: bool = False


@dataclass(frozen=True)
class RequestVoteArgs:
    term: int
    candidate_id: str
    last_log_index: int
    last_log_term: int


@dataclass(frozen=True)
class RequestVoteReply:
    term: int
    vote_granted: bool


@dataclass(frozen=True)
class AppendEntriesArgs:
    term: int
    leader_id: str
    prev_log_index: int
    prev_log_term: int
    entries: tuple[RaftLogEntry, ...]
    leader_commit: int


@dataclass(frozen=True)
class AppendEntriesReply:
    term: int
    success: bool
    match_index: int = 0


class RaftTransport(Protocol):
    """#33 adapter returns None for loss/unreachable peers; never imply success.

    Queue-based transports can drive the same handlers and reply handlers from
    their event loop. This interface models one synchronous request/reply RPC.
    """

    def send_request_vote(
        self,
        source: str,
        target: str,
        args: RequestVoteArgs,
    ) -> RequestVoteReply | None: ...

    def send_append_entries(
        self,
        source: str,
        target: str,
        args: AppendEntriesArgs,
    ) -> AppendEntriesReply | None: ...


def _copy_command(command: Command) -> Command:
    return json.loads(json.dumps(command, allow_nan=False))


class RaftNode:
    def __init__(
        self,
        node_id: str,
        peers: Sequence[str],
        node_dir: Path,
        transport: RaftTransport,
        apply_fn: Callable[[Command], None] | None = None,
        *,
        seed: int = 302,
        election_timeout: tuple[int, int] = (8, 16),
        heartbeat_interval: int = 2,
    ) -> None:
        if len(peers) != len(set(peers)) or node_id in peers:
            raise ValueError("Peers must be distinct and exclude self")
        if not 0 < heartbeat_interval < election_timeout[0] <= election_timeout[1]:
            raise ValueError("Require 0 < heartbeat < minimum election timeout <= maximum")
        self.node_id, self.peers = node_id, tuple(peers)
        self.node_dir = Path(node_dir)
        self.node_dir.mkdir(parents=True, exist_ok=True)
        self.path = self.node_dir / "raft_state.json"
        self.transport, self.apply_fn = transport, apply_fn
        self._random = random.Random(seed)
        self._timeout_range = election_timeout
        self.heartbeat_interval = heartbeat_interval
        self.current_term, self.voted_for = 0, None
        self.log: list[RaftLogEntry] = []
        self.commit_index = self.last_applied = 0
        self.role = RaftRole.FOLLOWER
        self.leader_id: str | None = None
        self.next_index: dict[str, int] = {}
        self.match_index: dict[str, int] = {}
        self._elapsed = self._heartbeat = 0
        self._reset_timeout()
        if self.path.exists():
            data = json.loads(self.path.read_text())
            if data.get("node_id") != self.node_id or tuple(data.get("peers", ())) != self.peers:
                raise ValueError("Raft state belongs to different node/membership")
            self.current_term, self.voted_for = data["current_term"], data["voted_for"]
            self.log = [RaftLogEntry(**e) for e in data["log"]]
            self.commit_index = data.get("commit_index", 0)
            if type(self.current_term) is not int or self.current_term < 0:
                raise ValueError("Invalid persisted term")
            if not 0 <= self.commit_index <= len(self.log):
                raise ValueError("Invalid persisted commit index")
            if any(
                e.index != i or not 0 < e.term <= self.current_term
                for i, e in enumerate(self.log, 1)
            ):
                raise ValueError("Invalid persisted log")
            if any(a.term > b.term for a, b in zip(self.log, self.log[1:], strict=False)):
                raise ValueError("Log terms must be monotonic")
            self._apply()
        else:
            self._persist()

    @property
    def last_log_index(self) -> int:
        return len(self.log)

    @property
    def last_log_term(self) -> int:
        return self.log[-1].term if self.log else 0

    @property
    def quorum(self) -> int:
        return (len(self.peers) + 1) // 2 + 1

    def _reset_timeout(self) -> None:
        self._elapsed = 0
        self._timeout = self._random.randint(*self._timeout_range)

    def _persist(self) -> None:
        document = dict(
            node_id=self.node_id,
            peers=self.peers,
            current_term=self.current_term,
            voted_for=self.voted_for,
            log=[asdict(e) for e in self.log],
            commit_index=self.commit_index,
        )
        tmp: Path | None = None
        try:
            with tempfile.NamedTemporaryFile(mode="w", dir=self.node_dir, delete=False) as f:
                tmp = Path(f.name)
                json.dump(document, f, allow_nan=False)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, self.path)
            fd = os.open(self.node_dir, os.O_RDONLY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
        finally:
            if tmp is not None:
                tmp.unlink(missing_ok=True)

    def _step_down(self, term: int) -> None:
        if term > self.current_term:
            self.current_term, self.voted_for = term, None
            self._persist()
        self.role, self.leader_id = RaftRole.FOLLOWER, None
        self._reset_timeout()

    def _apply(self) -> None:
        while self.last_applied < self.commit_index:
            entry = self.log[self.last_applied]
            if not entry.internal and self.apply_fn is not None:
                self.apply_fn(_copy_command(entry.command))
            self.last_applied += 1

    def handle_request_vote(self, args: RequestVoteArgs) -> RequestVoteReply:
        if args.candidate_id not in self.peers or args.term < self.current_term:
            return RequestVoteReply(self.current_term, False)
        if args.term > self.current_term:
            self._step_down(args.term)
        up_to_date = (args.last_log_term, args.last_log_index) >= (
            self.last_log_term,
            self.last_log_index,
        )
        grant = up_to_date and self.voted_for in (None, args.candidate_id)
        if grant:
            self.voted_for = args.candidate_id
            self._reset_timeout()
            self._persist()
        return RequestVoteReply(self.current_term, grant)

    def handle_append_entries(self, args: AppendEntriesArgs) -> AppendEntriesReply:
        if args.leader_id not in self.peers or args.term < self.current_term:
            return AppendEntriesReply(self.current_term, False)
        if args.term > self.current_term or self.role != RaftRole.FOLLOWER:
            self._step_down(args.term)
        self.leader_id = args.leader_id
        self._reset_timeout()
        if not 0 <= args.prev_log_index <= len(self.log):
            return AppendEntriesReply(self.current_term, False)
        if args.prev_log_index and self.log[args.prev_log_index - 1].term != args.prev_log_term:
            return AppendEntriesReply(self.current_term, False)
        if args.prev_log_index == 0 and args.prev_log_term != 0:
            return AppendEntriesReply(self.current_term, False)
        for i, incoming in enumerate(args.entries, args.prev_log_index + 1):
            if incoming.index != i or not 0 < incoming.term <= args.term:
                raise ValueError("Invalid RPC log indices/terms")
        for incoming in args.entries:
            i = incoming.index
            if i <= len(self.log) and self.log[i - 1].term != incoming.term:
                if i <= self.commit_index:
                    raise ValueError("RPC attempted to overwrite committed entry")
                self.log = self.log[: i - 1]
            if i > len(self.log):
                self.log.append(
                    RaftLogEntry(
                        incoming.term, i, _copy_command(incoming.command), incoming.internal
                    )
                )
        # Only the prefix established by this RPC is proven to match the leader.
        matched = args.prev_log_index + len(args.entries)
        self.commit_index = max(self.commit_index, min(args.leader_commit, matched))
        self._persist()
        self._apply()
        return AppendEntriesReply(self.current_term, True, matched)

    def start_election(self) -> None:
        self.current_term += 1
        self.role, self.voted_for, self.leader_id = RaftRole.CANDIDATE, self.node_id, None
        self._reset_timeout()
        self._persist()
        votes = 1
        args = RequestVoteArgs(self.current_term, self.node_id, len(self.log), self.last_log_term)
        for peer in self.peers:
            reply = self.transport.send_request_vote(self.node_id, peer, args)
            if reply is None:
                continue
            if reply.term > self.current_term:
                self._step_down(reply.term)
                return
            if reply.term == self.current_term and reply.vote_granted:
                votes += 1
        if self.role == RaftRole.CANDIDATE and votes >= self.quorum:
            self.role, self.leader_id = RaftRole.LEADER, self.node_id
            self.next_index = {peer: len(self.log) + 1 for peer in self.peers}
            self.match_index = {peer: 0 for peer in self.peers}
            # A current-term no-op commits inherited entries safely, even with no client writes.
            self.log.append(RaftLogEntry(self.current_term, len(self.log) + 1, None, True))
            self._persist()
            self.replicate()

    def _send_peer(self, peer: str) -> None:
        # Bounded synchronous catch-up; a dropped packet waits until the next tick.
        for _ in range(len(self.log) + 1):
            start = self.next_index[peer]
            previous = self.log[start - 2].term if start > 1 else 0
            args = AppendEntriesArgs(
                self.current_term,
                self.node_id,
                start - 1,
                previous,
                tuple(self.log[start - 1 :]),
                self.commit_index,
            )
            reply = self.transport.send_append_entries(self.node_id, peer, args)
            if reply is None:
                return
            if reply.term > self.current_term:
                self._step_down(reply.term)
                return
            if reply.term != self.current_term:
                return
            if reply.success:
                self.match_index[peer] = reply.match_index
                self.next_index[peer] = reply.match_index + 1
                return
            self.next_index[peer] = max(1, start - 1)

    def replicate(self) -> None:
        if self.role != RaftRole.LEADER:
            return
        for peer in self.peers:
            self._send_peer(peer)
            if self.role != RaftRole.LEADER:
                return
        matches = sorted([len(self.log), *self.match_index.values()], reverse=True)
        candidate = matches[self.quorum - 1]
        if candidate > self.commit_index and self.log[candidate - 1].term == self.current_term:
            self.commit_index = candidate
            self._persist()
            self._apply()
            for peer in self.peers:
                self._send_peer(peer)
                if self.role != RaftRole.LEADER:
                    return

    def propose(self, command: Command) -> tuple[bool, int]:
        """False means not confirmed; an uncommitted command may commit later.

        Callers need unique request IDs and state-machine deduplication for retries.
        """
        if self.role != RaftRole.LEADER:
            return False, 0
        index = len(self.log) + 1
        self.log.append(RaftLogEntry(self.current_term, index, _copy_command(command)))
        self._persist()
        self.replicate()
        return self.commit_index >= index, index

    def tick(self) -> None:
        self._apply()
        if self.role == RaftRole.LEADER:
            self._heartbeat += 1
            if self._heartbeat >= self.heartbeat_interval:
                self._heartbeat = 0
                self.replicate()
        else:
            self._elapsed += 1
            if self._elapsed >= self._timeout:
                self.start_election()


class RaftCluster:
    """Deterministic test harness implementing the same public transport protocol."""

    def __init__(
        self, root: Path, node_ids: Sequence[str] = ("n1", "n2", "n3"), *, seed: int = 302
    ) -> None:
        if not node_ids or len(set(node_ids)) != len(node_ids):
            raise ValueError("Distinct nonempty membership required")
        self.root, self.seed = Path(root), seed
        self.ids = tuple(node_ids)
        if any(not name or Path(name).name != name or name in {".", ".."} for name in self.ids):
            raise ValueError("Node IDs must be simple directory names")
        self.nodes: dict[str, RaftNode] = {}
        self.applied: dict[str, list[Command]] = {name: [] for name in self.ids}
        self.alive = set(self.ids)
        self.blocked: set[tuple[str, str]] = set()
        for name in self.ids:
            self._open(name)

    def _open(self, name: str) -> None:
        self.applied[name] = []
        self.nodes[name] = RaftNode(
            name,
            [n for n in self.ids if n != name],
            self.root / name,
            self,
            self.applied[name].append,
            seed=self.seed + self.ids.index(name),
        )

    def _reachable(self, source: str, target: str) -> bool:
        return (
            source in self.alive and target in self.alive and (source, target) not in self.blocked
        )

    def send_request_vote(
        self, source: str, target: str, args: RequestVoteArgs
    ) -> RequestVoteReply | None:
        if not self._reachable(source, target) or not self._reachable(target, source):
            return None
        return self.nodes[target].handle_request_vote(args)

    def send_append_entries(
        self, source: str, target: str, args: AppendEntriesArgs
    ) -> AppendEntriesReply | None:
        if not self._reachable(source, target) or not self._reachable(target, source):
            return None
        return self.nodes[target].handle_append_entries(args)

    def tick(self, count: int = 1) -> None:
        for _ in range(count):
            for name in self.ids:
                if name in self.alive:
                    self.nodes[name].tick()

    def leaders(self) -> list[RaftNode]:
        return [
            self.nodes[n]
            for n in self.ids
            if n in self.alive and self.nodes[n].role == RaftRole.LEADER
        ]

    def elect(self, max_ticks: int = 300) -> RaftNode:
        for _ in range(max_ticks):
            leaders = self.leaders()
            if len(leaders) == 1:
                return leaders[0]
            self.tick()
        raise TimeoutError("No unique live leader; check quorum/partition")

    def partition(self, group_a: Sequence[str], group_b: Sequence[str]) -> None:
        for a in group_a:
            for b in group_b:
                self.blocked.update(((a, b), (b, a)))

    def heal_partitions(self) -> None:
        self.blocked.clear()

    def kill_node(self, name: str) -> None:
        self.alive.remove(name)

    def restart_node(self, name: str) -> None:
        if name in self.alive:
            raise ValueError("Kill node before restarting")
        self._open(name)
        self.alive.add(name)
