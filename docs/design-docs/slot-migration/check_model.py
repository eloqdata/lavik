# Copyright (C) 2026 EloqData Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Exhaustively check finite projections of Lavik's proposed MoveSlots protocol.

Run with Python 3.10+. Every model describes one boundary of the specification.
Each input fault that changes state is a Step. Loss or a duplicate with no
effect is a stutter. Mutants must fail the named property on a reachable edge.
"""

from collections import defaultdict, deque
from dataclasses import dataclass, replace


@dataclass(frozen=True)
class Step:
    label: str
    state: object
    # A crash, a new cancellation or a retry need not decrease the variant.
    disruptive: bool = False


def put(pair, index, value):
    return (pair[0], value) if index else (value, pair[1])


# Exact logical effects for two source flows. The two keys in the first
# transaction share a slot. None is a deletion. A filtered event still advances
# the source cursor. Fragments can arrive in any order and only join at apply.
EVENTS = (
    (((0, 2), (1, 3)), ((0, None),), (), ((0, 4),)),
    ((), ((2, None),)),
)
BASE = (1, 1, 9)
FINAL = (4, 3, None)
CUT = tuple(map(len, EVENTS))


@dataclass(frozen=True)
class Stream:
    received: frozenset = frozenset()
    applied: tuple = (0, 0)
    values: tuple = BASE
    sealed: bool = False

    def moves(self, bug):
        if self.sealed:
            return
        for flow, events in enumerate(EVENTS):
            for pos, event in enumerate(events):
                for fragment in range(max(1, len(event))):
                    part = (flow, pos, fragment)
                    if part not in self.received:
                        yield Step(
                            f"receive {part}",
                            replace(self, received=self.received | {part}),
                        )
            pos = self.applied[flow]
            if pos == len(events):
                continue
            event = events[pos]
            pieces = range(max(1, len(event)))
            got = [i for i in pieces if (flow, pos, i) in self.received]
            if len(got) == len(pieces) or (got and bug == "partial-tx"):
                values = list(self.values)
                if event:
                    for i in got:
                        key, value = event[i]
                        values[key] = value
                yield Step(
                    f"apply flow {flow} event {pos}",
                    replace(
                        self,
                        applied=put(self.applied, flow, pos + 1),
                        values=tuple(values),
                    ),
                )
        if self.applied == CUT or (
            bug == "max-offset" and max(self.applied) == max(CUT)
        ):
            yield Step("certify incoming image", replace(self, sealed=True))

    def violation(self):
        if self.sealed and (self.applied != CUT or self.values != FINAL):
            return "incomplete cut"
        # Reference state depends only on the claimed next-unapplied positions.
        expected = list(BASE)
        for events, end in zip(EVENTS, self.applied):
            for event in events[:end]:
                for key, value in event:
                    expected[key] = value
        if tuple(expected) != self.values:
            return "partial transaction"

    def outcome(self):
        return "sealed" if self.sealed else None


@dataclass(frozen=True)
class Handoff:
    """One flow, two slots, two whole updates per slot and one filtered write.

    An installed version of -1 means no baseline and 0 means just the
    baseline. Split receiver apply from source ACK so publication can race
    an outstanding frame. Allow any eligible slot head, a superset of FIFO.
    """

    published: tuple = ()
    boundary: int = 0
    position: int = 0
    acked: tuple = (0, 0)
    installed: tuple = (-1, -1)
    pending: tuple = ()
    overtook: bool = False

    def moves(self, bug):
        for slot in (-1, 0, 1):
            if self.published.count(slot) < (1 if slot < 0 else 2):
                yield Step(
                    f"publish {slot}",
                    replace(self, published=self.published + (slot,)),
                )
        if self.pending:
            slot, version = self.pending
            after = replace(self, pending=())
            if version == 0:
                after = replace(after, boundary=self.boundary + 1)
            else:
                after = replace(after, position=self.position + 1)
                if slot >= 0:
                    after = replace(after, acked=put(self.acked, slot, version))
            yield Step("ack", after)
            return

        def install(slot, version):
            bypass = (
                slot == 0
                and version > 0
                and self.boundary == 1
                and self.position == 0
                and self.published[0] == 1
            )
            return replace(
                self,
                pending=(slot, version),
                installed=put(self.installed, slot, version),
                overtook=self.overtook or bypass,
            )

        if self.boundary < 2:
            yield Step("baseline", install(self.boundary, 0))
        if bug == "late-baseline" and self.acked[0]:
            yield Step("repeat old baseline", install(0, 0))
        if self.position == len(self.published):
            return
        filtered = self.published[self.position] == -1
        if filtered or bug == "skip-selected":
            yield Step("skip", replace(self, pending=(-1, -1)))
        if filtered:
            return
        for slot in (0, 1):
            if slot >= self.boundary and bug != "premature-delta":
                continue
            version = self.acked[slot] + 1
            if version <= self.published.count(slot):
                yield Step(f"apply {slot}.{version}", install(slot, version))
            if bug == "reverse-slot" and version < self.published.count(slot):
                yield Step("pass same-slot head", install(slot, version + 1))

    def violation(self):
        if sum(self.acked) != sum(s >= 0 for s in self.published[: self.position]):
            return "selected position lost"
        expected = tuple(self.acked[s] if s < self.boundary else -1 for s in (0, 1))
        if self.pending:
            slot, version = self.pending
            if version == 0:
                if slot != self.boundary:
                    return "baseline after handoff"
                expected = put(expected, slot, 0)
            elif slot >= 0:
                if slot >= self.boundary:
                    return "delta before handoff"
                expected = put(expected, slot, self.acked[slot] + 1)
        if expected != self.installed:
            return "non-prefix slot history"

    def outcome(self):
        if self.position == 5 and self.boundary == 2 and not self.pending:
            return "bypass" if self.overtook else "normal"


@dataclass(frozen=True)
class Rolling:
    """Two keys on a rolling slot. Values are source commit versions.

    A baseline in flight precedes later edits, an override stays replaceable
    until ACK, and one transaction can take ownership of either key. Ordered
    events may form a two-frame window. Exact replays are stutters.
    """

    version: int = 0
    source: tuple = (0, 0)
    covered: int = 0
    latest: tuple = (0, 0)
    ready: tuple = ()
    window: tuple = ()
    applied: int = 0
    target: tuple = (-1, -1)
    bad: str = ""

    def moves(self, bug):
        if self.version < 5:
            version = self.version + 1
            if version == 4:
                yield Step(
                    "commit two keys",
                    replace(
                        self, version=4, source=(4, 4), covered=3, latest=(0, 0),
                        ready=self.ready + (("tx", 0, 4),),
                    ),
                )
            else:
                key = int(version <= 2)
                state = replace(
                    self, version=version, source=put(self.source, key, version)
                )
                if self.covered & (1 << key):
                    state = replace(
                        state, ready=self.ready + (("edit", key, version),)
                    )
                else:
                    state = replace(state, latest=put(self.latest, key, version))
                yield Step(f"write k{key} v{version}", state)

        if not self.window:
            for key in range(2):
                if self.covered & (1 << key):
                    continue
                override = self.latest[key]
                event = ("replace" if override else "base", key, self.source[key])
                yield Step(
                    f"read {event}",
                    replace(
                        self, window=(event,),
                        covered=self.covered if override else self.covered | (1 << key),
                    ),
                )
            for count in range(1, min(2, len(self.ready)) + 1):
                yield Step(
                    f"issue {count}",
                    replace(self, window=self.ready[:count], ready=self.ready[count:]),
                )
            return

        if bug == "duplicate-window" and self.applied == 2:
            kind, key, version = self.window[0]
            # The mutant applies an older transaction again after the next
            # edit has already reached the receiver. The original guard
            # instead returns the saved ACK without touching either key.
            if kind == "tx":
                yield Step(
                    "reapply first transaction after ACK loss",
                    replace(self, target=(version, version)),
                    disruptive=True,
                )
        if self.applied < len(self.window):
            kind, key, version = self.window[self.applied]
            target = put(self.target, key, version)
            bad = ""
            if kind == "tx" and bug != "split-rolling-tx":
                target = (version, version)
            elif kind == "edit" and self.target[key] < 0:
                bad = "uncovered edit"
            elif self.target[key] >= version:
                bad = "late image"
            yield Step(
                f"apply {kind} v{version}",
                replace(self, applied=self.applied + 1, target=target, bad=bad),
            )
        if self.applied == len(self.window) or bug == "early-window-ack":
            state = replace(self, window=(), applied=0)
            for kind, key, version in self.window:
                if kind == "replace" and (
                    self.latest[key] == version or bug == "forget-newer-override"
                ):
                    state = replace(
                        state, covered=state.covered | (1 << key),
                        latest=put(state.latest, key, 0),
                    )
            yield Step("ack window", state)

    def violation(self):
        if self.bad:
            return self.bad
        if (self.target[0] >= 4) != (self.target[1] >= 4):
            return "partial rolling transaction"
        # At any prefix, every covered source version can be reconstructed
        # from the receiver plus unconsumed frames and queued effects.
        image = self.target
        for kind, key, version in self.window[self.applied:] + self.ready:
            image = (version, version) if kind == "tx" else put(image, key, version)
        for key in range(2):
            if self.covered & (1 << key) and image[key] != self.source[key]:
                return "covered effect lost"
        if self.outcome() and self.target != self.source:
            return "wrong rolling cut"

    def outcome(self):
        if self.version == 5 and self.covered == 3 and not self.ready and not self.window:
            return "complete"


@dataclass(frozen=True)
class Group:
    version: int = 0
    writing: bool = False
    paused: bool = False
    final: int = -1


@dataclass(frozen=True)
class Cut:
    # A's version describes the incoming slot, B's an existing destination
    # slot. A frontier here abstracts the complete vector checked by Stream.
    phase: str = "copy"
    attempt: int = 1
    a: Group = Group()
    b: Group = Group()
    incoming: tuple = (-1, -1)  # volatile B0 and B1 copies
    images: tuple = (None, None)  # durable (attempt, A cut, B cut)
    late: tuple | None = None
    leases: int = 3  # old A and B authority still possible
    reader: bool = True  # one independently readable old replica
    owner: str = "A"
    manifests_changed: bool = False
    lost_boot: str = ""  # no new authority until the Raft decision

    def proof(self):
        return self.attempt, self.a.final, self.b.final

    def moves(self, bug):
        if self.outcome():
            return
        if self.phase == "aborting":
            # Commit of abort excludes a delayed cutover. Restoring the old
            # projection here abstracts a completed drain and safe regrant.
            yield Step(
                "restore old view and cancel",
                replace(
                    self,
                    phase="cancelled",
                    a=Group(self.a.version),
                    b=Group(self.b.version),
                    leases=3,
                    reader=True,
                    lost_boot="",
                ),
            )
            if self.attempt == 1:
                delayed = self.proof() if self.images == (self.proof(),) * 2 else None
                yield Step(
                    "retry in a fresh attempt",
                    Cut(
                        attempt=2,
                        a=Group(self.a.version),
                        b=Group(self.b.version),
                        late=delayed,
                    ),
                    disruptive=True,
                )
            if bug == "ignore-cancel" and not self.leases and not self.reader:
                yield Step(
                    "deliver stale commit after abort won",
                    replace(self, owner="B", manifests_changed=True),
                )
            return
        # Abort competes with Commit at the same revision. A pending write may
        # settle before this edge. An unresolved one here is discarded.
        yield Step(
            "CAS abort", replace(self, phase="aborting"), disruptive=not self.lost_boot
        )
        if self.lost_boot:
            # A replacement process starts closed. A complete image does
            # not restore a live stop. Only the Abort edge above is legal.
            if bug == "reuse-boot" and self.phase == "fence":
                yield Step(
                    "reuse Prepared after reboot",
                    replace(self, phase="committed", owner="B", manifests_changed=True),
                )
            return
        for name in ("a", "b"):
            # The model retains the last sampled version for comparison.
            # The failed process loses its local pause and in-flight work.
            group = getattr(self, name)
            yield Step(
                f"lose {name} boot",
                replace(
                    self,
                    lost_boot=name,
                    **{name: replace(group, paused=False, writing=False)},
                ),
                disruptive=True,
            )
        if self.phase == "fence":
            for bit in (1, 2):
                if self.leases & bit:
                    yield Step(
                        f"drain old grant {bit}",
                        replace(self, leases=self.leases ^ bit),
                    )
            if self.reader:
                yield Step("retire old read view", replace(self, reader=False))
            if (not self.leases or bug == "skip-lease") and (
                not self.reader or bug == "skip-reader"
            ):
                yield Step(
                    "Raft CommitMove",
                    replace(
                        self,
                        phase="committed",
                        owner="B",
                        manifests_changed=bug != "split-commit",
                    ),
                )
            return
        for name, group in (("a", self.a), ("b", self.b)):
            if not group.paused and not group.writing and group.version == 0:
                yield Step(
                    f"admit {name}",
                    replace(self, **{name: replace(group, writing=True)}),
                )
            if group.writing:
                yield Step(
                    f"finish {name}",
                    replace(self, **{name: replace(group, version=1, writing=False)}),
                )
            if self.phase != "stop-" + name:
                continue
            if not group.paused:
                yield Step(
                    f"install {name} barrier",
                    replace(self, **{name: replace(group, paused=True)}),
                )
            elif not group.writing or bug == "skip-drain":
                phase = "stop-b" if name == "a" else "prepare"
                yield Step(
                    f"seal {name}",
                    replace(
                        self, phase=phase, **{name: replace(group, final=group.version)}
                    ),
                )
        if self.phase == "copy":
            yield Step("record stop intent", replace(self, phase="stop-a"))
        for i, value in enumerate(self.incoming):
            if value < self.a.version:
                yield Step(
                    f"copy prefix to B{i}",
                    replace(self, incoming=put(self.incoming, i, value + 1)),
                )
            if value >= 0 and self.images[i] is None:
                yield Step(
                    f"lose volatile B{i} copy",
                    replace(self, incoming=put(self.incoming, i, -1)),
                    disruptive=True,
                )
                if self.phase == "prepare" and value == self.a.final:
                    proof = self.proof()
                    if i == 1 and bug == "omit-incumbent":
                        proof = (self.attempt, value, 0)
                    yield Step(
                        f"sync data and seal B{i}",
                        replace(self, images=put(self.images, i, proof)),
                    )
        if self.phase != "prepare":
            return
        ready = self.images == (self.proof(),) * 2
        if bug == "volatile-ack":
            ready = self.incoming == (self.a.final,) * 2
        if bug == "omit-incumbent":
            ready = all(p and p[:2] == self.proof()[:2] for p in self.images)
        if ready:
            yield Step(
                "record Prepared and revoke grants", replace(self, phase="fence")
            )
        if self.late and self.late[1:] == self.proof()[1:] and bug == "accept-old-ack":
            yield Step(
                "use old Prepared with equal offsets", replace(self, phase="fence")
            )

    def violation(self):
        if self.lost_boot and self.phase == "committed":
            return "reused expired receipt"
        for name, group in (("a", self.a), ("b", self.b)):
            if name == self.lost_boot:
                continue
            if group.final >= 0 and (
                not group.paused or group.writing or group.final != group.version
            ):
                return "unstable frontier"
        if self.phase in ("fence", "committed"):
            if self.images != (self.proof(),) * 2:
                return "missing current durable image"
        if (self.owner == "B") != (self.phase == "committed"):
            return "wrong decision"
        if self.manifests_changed != (self.owner == "B"):
            return "torn ownership and manifests"
        if self.owner == "B" and self.leases:
            return "old authority at commit"
        if self.owner == "B" and self.reader:
            return "old replica still readable"

    def outcome(self):
        if self.phase in ("committed", "cancelled"):
            return self.phase, self.attempt


@dataclass(frozen=True)
class Decision:
    # At the end of Fence both writers are off. The two possible outcomes of
    # a CommitMove RPC are independent of whether the client saw its reply.
    decision: str = "pending"
    leader_ready: bool = True
    reconciled: bool = False
    stale_read: bool = False
    a_write: bool = False
    b_write: bool = False
    confirmed: bool = False

    def moves(self, bug):
        if self.outcome():
            return
        if self.leader_ready:
            yield Step(
                "lose leader and replies",
                replace(self, leader_ready=False, reconciled=False),
                disruptive=True,
            )
        else:
            yield Step(
                "new leader applies current term", replace(self, leader_ready=True)
            )
        if self.decision == "pending" and self.leader_ready:
            yield Step("commit wins CAS", replace(self, decision="commit"))
            yield Step("abort wins CAS", replace(self, decision="abort"))
        if self.decision == "pending":
            return
        if not self.stale_read:
            yield Step("old follower reports pending", replace(self, stale_read=True))
        if self.leader_ready and not self.reconciled:
            yield Step(
                "read applied decision under barrier", replace(self, reconciled=True)
            )
        if self.leader_ready and self.reconciled:
            if self.decision == "abort" and not self.a_write:
                yield Step("restore A under fresh grant", replace(self, a_write=True))
            if self.decision == "commit" and not self.b_write:
                yield Step("activate B under fresh grant", replace(self, b_write=True))
            if self.a_write or self.b_write:
                yield Step("confirm current grant", replace(self, confirmed=True))
        if bug == "trust-getop" and self.stale_read and self.b_write:
            yield Step("restore A from stale read", replace(self, a_write=True))
        if bug == "old-lease" and self.b_write:
            yield Step(
                "accept delayed pre-fence permission", replace(self, a_write=True)
            )

    def violation(self):
        if self.a_write and self.b_write:
            return "two writable owners"
        if (self.a_write and self.decision != "abort") or (
            self.b_write and self.decision != "commit"
        ):
            return "authority without a decision"

    def outcome(self):
        # Leave an interval after opening for late responses and RPCs. A
        # successful fresh reconciliation after opening closes this interval.
        if self.confirmed:
            return self.decision


@dataclass(frozen=True)
class Activation:
    # Entry is a committed cut with two sealed destination images. Losing a
    # reply does not undo the issuing decision. Recovery after a possible write
    # requires separate current-history evidence, supplied here by the owner.
    old_visible: bool = True
    a_open: bool = False
    installed: int = 0  # bit mask of new B views
    selected: int = -1  # Grant may already have escaped
    consumed: bool = False
    serving: int = -1
    # A readable disk can outlive the proof of its replication frontier.
    # While waiting, a different installed member might still have only the
    # cut image; that member cannot authorize itself for automatic takeover.
    needs_history: bool = False
    versions: tuple = (0, 0)
    durable_write: bool = False
    receipt: bool = False
    rollback: bool = False

    def moves(self, bug):
        if self.outcome():
            return
        if self.old_visible:
            yield Step(
                "exclude transferred slot from A", replace(self, old_visible=False)
            )
        if not self.a_open and (not self.old_visible or bug == "leak-scan"):
            yield Step("reopen remaining A slots", replace(self, a_open=True))
        for i in (0, 1):
            if not self.installed & (1 << i):
                yield Step(
                    f"install union on B{i}",
                    replace(self, installed=self.installed | (1 << i)),
                )
            elif self.selected < 0:
                yield Step(f"commit first grant B{i}", replace(self, selected=i))
        if self.selected < 0:
            return
        i = self.selected
        if self.needs_history:
            yield Step(
                "verify the final history of the fenced writer",
                replace(self, needs_history=False),
            )
            if bug == "promote-stale" and self.installed == 3:
                yield Step(
                    "promote the other readable member without a frontier",
                    replace(self, serving=1 - i),
                )
            return
        if not self.consumed:
            yield Step("persist spent marker", replace(self, consumed=True))
        if self.serving < 0:
            if self.consumed or bug == "skip-spend":
                yield Step(f"open B{i} with current history", replace(self, serving=i))
            if bug == "reuse-prepared":
                yield Step(
                    "restart from sealed base only",
                    replace(self, versions=put(self.versions, i, 0)),
                )
        else:
            if not self.durable_write:
                yield Step(
                    "durable write before activation ACK",
                    replace(
                        self, versions=put(self.versions, i, 1), durable_write=True
                    ),
                )
            yield Step(
                "owner crashes before reply",
                replace(self, serving=-1, receipt=False, needs_history=True),
                disruptive=True,
            )
            if not self.receipt:
                yield Step("receive live activation proof", replace(self, receipt=True))
            if bug == "rollback-on-timeout" and not self.receipt and self.durable_write:
                yield Step("late timeout reopens source", replace(self, rollback=True))

    def violation(self):
        if self.rollback:
            return "post-commit rollback"
        if self.a_open and self.old_visible:
            return "retired keys visible to SCAN"
        if self.serving >= 0 and not self.consumed:
            return "replayable seal after open"
        if self.serving >= 0 and self.needs_history:
            return "promotion without current history"
        if self.durable_write and self.versions[self.selected] != 1:
            return "lost destination suffix"

    def outcome(self):
        if self.a_open and self.receipt:
            return self.selected, self.durable_write


@dataclass(frozen=True)
class InPlace:
    # One existing B key in slot 9000 has durable tags (DB=1, P=7).
    # Slot 8000 uses its own index. One complete, sealed key stands for
    # the imported image. The other models cover delivery and authority.
    state: str = "inactive"
    decision: str = "pending"
    db: int = 1
    p9000: int = 7
    p8000: int = 17
    record: tuple | None = None
    # The installed view and its count are volatile. A cold scan must
    # consult the partition state even if both record epochs match.
    listed: bool = False
    size: int = 1
    down: bool = False
    finished: bool = False

    def moves(self, bug):
        if self.finished:
            return
        if self.down:
            matches = self.record == (self.db, self.p8000)
            listed = matches and (self.state == "active" or bug == "epochs-only")
            yield Step(
                "rebuild view from partition states and disk",
                replace(self, down=False, listed=listed, size=1 + listed),
            )
            return
        yield Step(
            "lose volatile indexes and counts",
            replace(self, down=True, listed=False, size=0),
            disruptive=True,
        )
        if self.state == "inactive" and self.decision == "pending":
            yield Step(
                "claim slot 8000",
                replace(
                    self,
                    state="importing",
                    p8000=18,
                    p9000=8 if bug == "reset-all" else self.p9000,
                ),
            )
        elif self.state == "importing" and self.decision == "pending":
            yield Step(
                "abort and close import",
                replace(self, decision="abort", state="retiring"),
            )
            if self.record is None:
                yield Step(
                    "import and seal one key",
                    replace(
                        self,
                        record=(self.db + (bug == "next-db"), self.p8000),
                        size=self.size + (bug == "count-import"),
                    ),
                )
            else:
                yield Step("commit ownership", replace(self, decision="commit"))
        elif self.state == "importing" and self.decision == "commit":
            yield Step(
                "install complete B view",
                replace(self, state="active", listed=True, size=2),
            )
        elif self.state == "retiring":
            # Old bytes can remain after the conditional epoch change.
            yield Step("retire import", replace(self, state="inactive", p8000=19))
        else:
            yield Step("confirm local completion", replace(self, finished=True))

    def violation(self):
        if (self.db, self.p9000) != (1, 7):
            return "incumbent key invalidated"
        if self.state == "active" and self.decision != "commit":
            return "activation without commit"
        if self.finished:
            if self.decision == "abort" and (self.state, self.p8000) != (
                "inactive",
                19,
            ):
                return "aborted generation not retired"
            if self.decision == "commit" and (self.state, self.p8000) != ("active", 18):
                return "committed generation not installed"
        if self.down:
            return
        installed = self.state == "active" and self.decision == "commit"
        if self.listed and not installed:
            return "hidden key visible after recovery"
        if installed and not self.listed:
            return "installed key lost after recovery"
        if self.size != 1 + installed:
            return "wrong visible key count"

    def outcome(self):
        if self.finished:
            return self.decision


@dataclass(frozen=True)
class Retire:
    # Two slots leave A. Slot 0 can return once, before A is evacuating.
    # Generations 0/2 at A, 1/3 at B. The authority must be checked separately
    # from the local storage incarnation named by a delayed GC message.
    generations: tuple = (0, 0)
    roots: tuple = (0, 0)
    activating: frozenset = frozenset()
    pending_gc: frozenset = frozenset()
    evacuating: bool = False
    retired: bool = False

    def moves(self, bug):
        if self.retired:
            return
        if not self.evacuating:
            yield Step("mark evacuating", replace(self, evacuating=True))
        for i, epoch in enumerate(self.generations):
            if i in self.activating:
                yield Step(
                    f"activate target of {i}",
                    replace(
                        self,
                        activating=self.activating - {i},
                        pending_gc=self.pending_gc | {(i, epoch - 1)},
                    ),
                )
            elif epoch % 2 == 0:
                yield Step(
                    f"move {i} to B",
                    replace(
                        self,
                        generations=put(self.generations, i, epoch + 1),
                        activating=self.activating | {i},
                    ),
                )
            elif i == 0 and epoch == 1 and not self.evacuating:
                yield Step(
                    "return slot 0 to A under a new root",
                    replace(
                        self,
                        generations=put(self.generations, i, 2),
                        roots=put(self.roots, i, 2),
                    ),
                )
        for item in sorted(self.pending_gc):
            i, old = item
            roots = self.roots
            if roots[i] == old or bug == "untagged-gc":
                roots = put(roots, i, -1)
            yield Step(
                f"GC slot {i} generation {old}",
                replace(self, pending_gc=self.pending_gc - {item}, roots=roots),
            )
        empty = all(g % 2 for g in self.generations)
        if (
            self.evacuating
            and (empty or bug == "delete-early")
            and (not self.activating or bug == "ignore-activation")
            and not self.pending_gc
        ):
            yield Step("retire group A", replace(self, retired=True))

    def violation(self):
        if self.retired and self.activating:
            return "target activation still depends on A"
        for i, epoch in enumerate(self.generations):
            if epoch % 2 == 0 and (self.roots[i] != epoch or self.retired):
                return "current owner or root deleted"

    def outcome(self):
        return "retired" if self.retired else None


@dataclass(frozen=True)
class LocalEpoch:
    # Two device mirrors. Intent and Done are common system roots. Page
    # recovery selects max per value. A crash can interrupt either ordering.
    phase: str = "queued"
    pages: tuple = (17, 17)
    crash: bool = False
    target: int = 18
    detached: bool = False

    def moves(self, bug):
        if self.phase == "done":
            return
        if self.crash:
            if bug == "max-means-done" and max(self.pages) == 18:
                yield Step(
                    "skip repair on restart", replace(self, phase="done", crash=False)
                )
            else:
                target = (
                    max(self.pages) + 1 if bug == "increment-on-retry" else self.target
                )
                yield Step(
                    "recover intent, keep gates closed",
                    replace(self, crash=False, detached=False, target=target),
                )
            return
        if self.phase == "queued":
            yield Step("durable GC intent (17 -> 18)", replace(self, phase="intent"))
            return
        yield Step("crash during cleanup", replace(self, crash=True), disruptive=True)
        for i, value in enumerate(self.pages):
            if value < self.target:
                yield Step(
                    f"sync device {i} to {self.target}",
                    replace(self, pages=put(self.pages, i, self.target)),
                )
        if self.pages == (18, 18):
            if not self.detached:
                yield Step("retire local index", replace(self, detached=True))
            else:
                yield Step("commit Done on all devices", replace(self, phase="done"))

    def violation(self):
        if max(self.pages) > 18:
            return "retired a future incarnation"
        if self.phase == "done" and (self.pages != (18, 18) or not self.detached):
            return "incomplete local cleanup"

    def outcome(self):
        return "clean" if self.phase == "done" else None


def trace_to(parent, state, label):
    labels = [label]
    while parent[state] is not None:
        state, label = parent[state]
        labels.append(label)
    return " -> ".join(reversed(labels))


def explore(initial, expected, bug=None):
    """BFS for safety and shortest counterexamples, then rank the stable DAG."""
    queue = deque([initial])
    parent = {initial: None}
    reverse = defaultdict(list)
    degree = defaultdict(int)
    edges = 0
    reached = set()
    while queue:
        before = queue.popleft()
        if before.outcome() is not None:
            reached.add(before.outcome())
        for step in before.moves(bug):
            after = step.state
            if after == before:
                continue
            edges += 1
            problem = after.violation()
            if problem:
                trace = trace_to(parent, before, step.label)
                if not bug or problem != expected:
                    raise AssertionError(f"{problem}: {trace}")
                print(f"  {bug}: {problem} | {trace}")
                return
            if not step.disruptive:
                degree[before] += 1
                reverse[after].append(before)
            if after not in parent:
                parent[after] = (before, step.label)
                queue.append(after)
    if bug:
        raise AssertionError(f"missed mutation {bug}")
    if reached != expected:
        raise AssertionError(f"terminal coverage: {reached} != {expected}")

    # Every nonterminal needs at least one stable successor and all its
    # stable successors must themselves reach a terminal. Cycles cannot rank.
    rank = {s: 0 for s in parent if s.outcome() is not None}
    queue = deque(rank)
    longest_child = defaultdict(int)
    while queue:
        after = queue.popleft()
        for before in reverse[after]:
            longest_child[before] = max(longest_child[before], rank[after])
            degree[before] -= 1
            if degree[before] == 0:
                rank[before] = 1 + longest_child[before]
                queue.append(before)
    if rank.keys() != parent.keys():
        raise AssertionError(
            f"stable dead end or cycle: {next(s for s in parent if s not in rank)}"
        )
    print(
        f"{type(initial).__name__}: {len(parent)} states, {edges} edges, "
        f"maximum stable variant {max(rank.values())}"
    )


def check(initial, outcomes, mutations):
    """Check the intended protocol first. Each broken guard must be observable."""
    if initial.violation():
        raise AssertionError(initial.violation())
    explore(initial, outcomes)
    for bug, expected in mutations.items():
        explore(initial, expected, bug)


if __name__ == "__main__":
    check(
        Stream(),
        {"sealed"},
        {
            "max-offset": "incomplete cut",
            "partial-tx": "partial transaction",
        },
    )
    check(
        Handoff(),
        {"normal", "bypass"},
        {
            "late-baseline": "baseline after handoff",
            "premature-delta": "delta before handoff",
            "skip-selected": "selected position lost",
            "reverse-slot": "non-prefix slot history",
        },
    )
    check(
        Rolling(),
        {"complete"},
        {
            "forget-newer-override": "covered effect lost",
            "early-window-ack": "covered effect lost",
            "duplicate-window": "covered effect lost",
            "split-rolling-tx": "partial rolling transaction",
        },
    )
    check(
        Cut(),
        {(p, n) for p in ("committed", "cancelled") for n in (1, 2)},
        {
            "skip-drain": "unstable frontier",
            "reuse-boot": "reused expired receipt",
            "volatile-ack": "missing current durable image",
            "accept-old-ack": "missing current durable image",
            "omit-incumbent": "missing current durable image",
            "skip-lease": "old authority at commit",
            "skip-reader": "old replica still readable",
            "split-commit": "torn ownership and manifests",
            "ignore-cancel": "wrong decision",
        },
    )
    check(
        Decision(),
        {"abort", "commit"},
        {
            "trust-getop": "two writable owners",
            "old-lease": "two writable owners",
        },
    )
    check(
        Activation(),
        {(i, w) for i in (0, 1) for w in (False, True)},
        {
            "leak-scan": "retired keys visible to SCAN",
            "skip-spend": "replayable seal after open",
            "reuse-prepared": "lost destination suffix",
            "promote-stale": "promotion without current history",
            "rollback-on-timeout": "post-commit rollback",
        },
    )
    check(
        InPlace(),
        {"commit", "abort"},
        {
            "reset-all": "incumbent key invalidated",
            "next-db": "installed key lost after recovery",
            "epochs-only": "hidden key visible after recovery",
            "count-import": "wrong visible key count",
        },
    )
    check(
        Retire(),
        {"retired"},
        {
            "untagged-gc": "current owner or root deleted",
            "delete-early": "current owner or root deleted",
            "ignore-activation": "target activation still depends on A",
        },
    )
    check(
        LocalEpoch(),
        {"clean"},
        {
            "max-means-done": "incomplete local cleanup",
            "increment-on-retry": "retired a future incarnation",
        },
    )
