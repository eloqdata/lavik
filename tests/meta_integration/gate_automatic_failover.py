#!/usr/bin/env python3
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

"""Real-process Automatic Failover Detector fault matrix.

Usage:
  gate_automatic_failover.py META DATA CTL --case=CASE [workdir]

The gate reuses the #41 three-Meta/three-Data fixture, but never submits a
manual failover. Each case proves that current Owner evidence alone drives one
automatic uncontrolled Begin and that the committed fence is safely consumed
by the existing transition executor.
"""

import argparse
import contextlib
import os
import re
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import harness as H  # noqa: E402
import gate_failover as F  # noqa: E402
import gate_cluster_create as C  # noqa: E402


PAUSE_BEFORE_PROPOSE = "LAVIK_TEST_PAUSE_AUTOMATIC_BEFORE_PROPOSE_MS"
PAUSE_AFTER_COMMIT = "LAVIK_TEST_PAUSE_FAILOVER_AFTER_AUTOMATIC_BEGIN_MS"


def group_status(fixture, deadline):
    status = fixture.cluster_status(deadline)
    group = next(
        (item for item in status.get("groups", []) if item.get("group_id") == F.GROUP),
        None,
    )
    if group is None:
        raise H.Failure(f"automatic failover group is absent: {status}")
    return group


def wait_group(fixture, description, predicate, timeout=90):
    deadline = time.monotonic() + timeout
    latest = None
    while time.monotonic() < deadline:
        try:
            group = group_status(fixture, deadline)
            latest = group
            if predicate(group):
                return group
        except (H.Failure, OSError):
            pass
        time.sleep(0.05)
    raise H.Failure(f"timeout ({timeout}s) waiting for: {description}; group={latest}")


def configure_fast_policies(fixture, suspect_after_ms=1000, lease_duration_ms=1000):
    fixture.rediscover_leader(time.monotonic() + 5)
    # The lease Policy is projected asynchronously into every Data FDS. A
    # transient READY result from the pre-update projection is not sufficient:
    # cutting the Owner at that point can strand both replicas midway through
    # adopting the final FDS, leaving the deliberately candidate-less Begin
    # with no completed population to select. Observe one post-commit FDS on
    # every member before accepting readiness for the fault cut.
    fds_metric = "lavik_cluster_control_full_states_applied_total"
    fds_before = {data.node_id: data.metric(fds_metric) for data in fixture.data_nodes}
    lease_reply = fixture.leader.put_authority_lease_policy(
        2, duration_ms=lease_duration_ms
    )
    if re.fullmatch(r"OK [1-9][0-9]*", lease_reply) is None:
        raise H.Failure(f"fast Authority Lease Policy update failed: {lease_reply}")
    for data in fixture.data_nodes:
        data.wait_metric(
            fds_metric,
            lambda value, node_id=data.node_id: value > fds_before[node_id],
            f"Data node {data.node_id[:8]} applies the lease Policy FDS",
            timeout=30,
        )
    F.wait_ready(fixture, "fast Policy projection reaches READY")

    threshold_reply = fixture.leader.put_automatic_uncontrolled_failover_policy(
        2, suspect_after_ms=suspect_after_ms
    )
    if re.fullmatch(r"OK [1-9][0-9]*", threshold_reply) is None:
        raise H.Failure(
            "automatic-failover Policy threshold update failed: " + threshold_reply
        )

    def healthy(group):
        elapsed = int(group.get("suspect_elapsed_ms", "0"))
        return (
            group.get("automatic_failover_state") == "healthy"
            and elapsed == 0
            and int(group.get("effective_threshold_ms", "0")) == suspect_after_ms
        )

    wait_group(
        fixture, "automatic detector observes healthy Owner", healthy, timeout=30
    )


def wait_suspect(fixture, *, reason=None, timeout=20):
    def suspect(group):
        return (
            group.get("automatic_failover_state") == "suspect"
            and int(group.get("suspect_elapsed_ms", "0"))
            < int(group.get("effective_threshold_ms", "0"))
            and (reason is None or group.get("current_reason") == reason)
        )

    return wait_group(
        fixture, "automatic detector enters SUSPECT", suspect, timeout=timeout
    )


def wait_successor(fixture, timeout=90):
    def serving(group):
        return (
            group.get("term") == "2"
            and group.get("owner_node_id") in (F.CANDIDATE, F.FOLLOWER)
            and group.get("serving_ready")
        )

    group = wait_group(
        fixture, "automatic transition reaches serving term 2", serving, timeout=timeout
    )
    return group["owner_node_id"]


def wait_first_write(fixture, successor, key, value):
    # Meta reports a lease when it sends the grant. The successor may not have
    # received it yet, and on a busy machine a lease of one second can run out
    # between two renewals.
    H.wait_until(
        "successor accepts a write",
        10,
        lambda: F.redis_call(fixture.by_id[successor], ["SET", key, value]) == "OK",
    )


def require_successor_write(fixture, successor, scenario):
    key = f"{{automatic-{scenario}}}post-meta-failover"
    wait_first_write(fixture, successor, key, "served")


def require_automatic_begin(fixture, expected_reason=None):
    begin = F.require_unique_failover_event(fixture.metas, "begin", "uncontrolled")
    if begin["reason"] not in (
        "session_missing",
        "heartbeat_expired",
        "storage_unready",
    ):
        raise H.Failure(f"automatic Begin has wrong trigger audit: {begin}")
    if expected_reason is not None and begin["reason"] != expected_reason:
        raise H.Failure(
            f"automatic Begin reason {begin['reason']!r}, want {expected_reason!r}"
        )
    if begin["suspect_ms"] is None or begin["suspect_ms"] < 1000:
        raise H.Failure(f"automatic Begin lacks suspect duration: {begin}")
    return begin


def run_owner_loss(meta, data, ctl, workdir, mode, require_fault_hook):
    del require_fault_hook
    fixture = F.FailoverFixture(meta, data, ctl, os.path.join(workdir, mode), False)
    hold = os.path.join(workdir, mode, "device-sync.hold")
    if mode == "owner-stall":
        owner = fixture.by_id[F.OWNER]
        owner.environment = {**os.environ, "LAVIK_DEVICE_SYNC_HOLD_FILE": hold}
        owner.extra_args = ("--storage-stall-unready-ms", "6000")
    try:
        fixture.start_created()
        configure_fast_policies(fixture)
        key = f"{{automatic-{mode}}}key"
        fixture.seed_and_wait_for_replicas(
            key, "before-owner-loss", (F.CANDIDATE, F.FOLLOWER)
        )

        if mode == "owner-kill":
            fixture.by_id[F.OWNER].force_kill()
            expected_reason = "session_missing"
        elif mode == "owner-stall":
            open(hold, "w").close()
            F.redis_call(fixture.by_id[F.OWNER], ["SET", f"{key}-stalled", "x"])
            # The stall is visible before it changes any role.
            H.wait_until(
                "cluster-status names the stalled device",
                20,
                lambda: any(
                    blocker["code"] == "node_storage_stalled"
                    and blocker["scope"] == f"node:{F.OWNER}"
                    for blocker in fixture.cluster_status(time.monotonic() + 5)[
                        "blockers"
                    ]
                ),
            )
            if group_status(fixture, time.monotonic() + 5)["term"] != "1":
                raise H.Failure("a stall below its limit already moved the Owner")
            expected_reason = "storage_unready"
        else:
            fixture.by_id[F.OWNER].pause()
            expected_reason = "heartbeat_expired"
        if mode != "owner-stall":
            wait_suspect(fixture, reason=expected_reason)
        successor = wait_successor(fixture)
        # The reason heartbeat_expired follows once the last lease ends, so a
        # poll of the status can miss it. The log keeps every change.
        if mode == "owner-stall" and not any(
            node.count_log_lines(f"state=suspect reason={expected_reason} ")
            for node in fixture.metas
        ):
            raise H.Failure("the stall did not begin the suspicion")
        if mode == "owner-pause":
            fixture.by_id[F.OWNER].resume()
            F.wait_owner(fixture, successor, fixture.data_nodes)
        elif mode == "owner-stall":
            os.unlink(hold)

        after = "after-automatic-cutover"
        wait_first_write(fixture, successor, key, after)
        if mode == "owner-pause":
            rejection = F.redis_error(
                fixture.by_id[F.OWNER], ["SET", key, "stale-owner-write"]
            )
            if not rejection.startswith(
                ("CLUSTERDOWN", "TRYAGAIN", "MOVED", "READONLY")
            ):
                raise H.Failure(f"resumed old Owner was not fenced: {rejection}")
            # Projection convergence and replication delivery are separate
            # asynchronous cuts. The old Owner must remain write-fenced while
            # it eventually catches the successor's post-cutover value.
            H.wait_until(
                "resumed old Owner follows successor",
                30,
                lambda: F.readonly_get(fixture.by_id[F.OWNER], key) == after,
            )

        with open(fixture.by_id[successor].log_path, encoding="utf-8") as log:
            if "candidate recovery completed" not in log.read():
                raise H.Failure(
                    "uncontrolled successor prepared without bounded recovery"
                )
        remaining_replica = next(
            node_id for node_id in (F.CANDIDATE, F.FOLLOWER) if node_id != successor
        )
        H.wait_until(
            "remaining replica follows the recovered child history",
            30,
            lambda: F.readonly_get(fixture.by_id[remaining_replica], key) == after,
        )
        if mode == "owner-stall":
            H.wait_until(
                "former Owner rejoins once its device answers",
                60,
                lambda: F.readonly_get(fixture.by_id[F.OWNER], key) == after,
            )
        begin = require_automatic_begin(fixture)
        reasons = {expected_reason}
        if mode == "owner-stall":
            # Meta grants no lease while the storage is not ready. Once the last
            # lease is over, that becomes the reported reason.
            reasons.add("heartbeat_expired")
        if begin["reason"] not in reasons:
            raise H.Failure(
                f"{mode} committed reason {begin['reason']!r}, want {expected_reason!r}"
            )
        fixture.require_expected_processes_alive(
            dead_data_ids=(F.OWNER,) if mode == "owner-kill" else ()
        )
        H.log(
            f"{mode}: automatic Begin fenced term 1 and successor "
            f"{successor[:8]} served term 2"
        )
        fixture.clean_shutdown()
    except Exception:
        fixture.dump_logs()
        raise
    finally:
        fixture.force_kill()


def run_candidate_timeout(meta, data, ctl, workdir, *, spare):
    """Stop the prepared process before cutover, leaving its socket open."""
    hold = os.path.join(workdir, "prepared.hold")
    fixture = F.FailoverFixture(
        meta,
        data,
        ctl,
        os.path.join(workdir, "candidate"),
        True,
        pause_after_begin_ms=None,
        hold_after_prepared_file=hold,
    )
    if not spare:
        fixture.data_nodes = fixture.data_nodes[:2]
    replicas = [node.node_id for node in fixture.data_nodes[1:]]
    try:
        fixture.start_created(automatic_uncontrolled_failover_suspect_after_ms=1000)
        key = "{candidate-timeout}key"
        fixture.seed_and_wait_for_replicas(key, "before", replicas)
        for node_id in replicas:
            F.wait_candidate_source(fixture, F.OWNER, 1, [node_id])
        open(hold, "x").close()
        fixture.by_id[F.OWNER].force_kill()
        H.wait_until(
            "planner holds the prepared action before cutover",
            30,
            lambda: any(
                f"fault pause reached: {F.HOLD_PREPARED_HOOK.decode()}"
                in meta.log_tail(lines=500)
                for meta in fixture.metas
            ),
        )
        first = F.require_unique_failover_event(
            fixture.metas, "candidate-selected", "uncontrolled"
        )
        stalled = fixture.by_id[first["candidate"]]

        def candidate_status():
            status = fixture.cluster_status(time.monotonic() + 5)
            return next(
                node
                for node in status["data_nodes"]
                if node["node_id"] == stalled.node_id
            )

        stalled.pause()
        H.wait_until(
            "kernel reports the candidate stopped",
            5,
            lambda: os.waitid(os.P_PID, stalled.proc.pid, os.WSTOPPED | os.WNOHANG),
        )
        # Observe the actual expiry on Meta. The test runner may have been
        # descheduled for longer than the TTL before it sent SIGSTOP.
        H.wait_until(
            "prepared candidate heartbeat expires",
            15,
            lambda: not candidate_status()["health_fresh"],
        )
        os.unlink(hold)
        event = "candidate-replaced" if spare else "candidate-cleared"
        H.wait_until(
            f"Meta commits {event} for the silent candidate",
            30,
            lambda: any(
                record["event"] == event
                for record in F.failover_log_records(fixture.metas)[1]
            ),
        )

        if spare:
            # Service must resume while the first candidate is still stopped.
            successor = next(node for node in replicas if node != stalled.node_id)
            F.wait_serving_owner(fixture, successor, [fixture.by_id[successor]])
        else:
            # Exercise reconnection with a new session and the same Data boot.
            H.wait_until(
                "candidate loses its control session",
                30,
                lambda: not candidate_status()["current_session"],
            )
            successor = stalled.node_id
        stalled.resume()
        F.wait_serving_owner(fixture, successor, fixture.data_nodes[1:])
        cutover = F.require_unique_failover_event(
            fixture.metas, "cutover", "uncontrolled"
        )
        if (
            first["transition"] != cutover["transition"]
            or first["action"] == cutover["action"]
            or cutover["candidate"] != successor
        ):
            raise H.Failure(
                f"expected a new action in the same failover: {first} {cutover}"
            )
        owner = fixture.by_id[successor]
        if F.redis_call(owner, ["GET", key]) != "before":
            raise H.Failure("successor lost the replicated value")
        if F.redis_call(owner, ["SET", key, "after"]) != "OK":
            raise H.Failure("successor rejected the post-cutover write")
        if spare:
            H.wait_until(
                "cancelled candidate follows the new Owner",
                30,
                lambda: F.readonly_get(stalled, key) == "after",
            )
            F.wait_candidate_source(fixture, successor, 2, [stalled.node_id])
            rejection = F.redis_error(stalled, ["SET", key, "stale"])
            if not rejection.startswith(("MOVED", "READONLY")):
                raise H.Failure(f"old candidate was not fenced: {rejection}")
        fixture.require_expected_processes_alive(dead_data_ids=(F.OWNER,))
        fixture.clean_shutdown()
    except Exception:
        fixture.dump_logs()
        raise
    finally:
        fixture.force_kill()


@contextlib.contextmanager
def group_without_replicas(
    meta_binary,
    data_binary,
    ctl,
    workdir,
    *,
    suspect_after_ms=1000,
    environment=None,
    extra_args=(),
):
    meta_dir = os.path.join(workdir, "meta")
    os.makedirs(meta_dir)
    meta = H.Node(meta_binary, meta_dir, 1, args=C.creation_raft_args())
    owner = C.DataProcess(
        data_binary,
        os.path.join(workdir, "data"),
        C.DATA_NODE,
        meta.data_control_endpoint,
        environment={**os.environ, **(environment or {})},
        extra_args=extra_args,
    )
    manifest = os.path.join(workdir, "cluster.toml")
    C.write_manifest(manifest, owner.advertised_endpoint, meta)
    try:
        meta.start(initial_cluster_manifest=manifest)
        meta.wait_leader()
        owner.start()
        create = [ctl, "cluster-create", "--manifest", manifest]
        C.command(os.environ.copy(), [*create, "--socket", meta.ctl_path, "--yes"])
        C.CTL = ctl
        C.wait_cluster_ready(meta, "Group without replicas created", 40)
        reply = meta.put_automatic_uncontrolled_failover_policy(
            2, suspect_after_ms=suspect_after_ms
        )
        if re.fullmatch(r"OK [1-9][0-9]*", reply) is None:
            raise H.Failure(f"automatic Policy update failed: {reply}")
        yield meta, owner
    except Exception:
        H.dump_node_logs([meta])
        print(owner.log_tail(lines=60), file=sys.stderr)
        raise
    finally:
        owner.force_kill()
        meta.force_kill()


def run_stall_without_replicas(meta_binary, data_binary, ctl, workdir):
    """Nobody can take over, so the Owner must keep its role past the limit."""
    hold = os.path.join(workdir, "device-sync.hold")
    with group_without_replicas(
        meta_binary,
        data_binary,
        ctl,
        workdir,
        environment={"LAVIK_DEVICE_SYNC_HOLD_FILE": hold},
        extra_args=("--storage-stall-unready-ms", "3000"),
    ) as (meta, owner):
        if C.redis_call(owner, ["SET", "key", "before"]) != "OK":
            raise H.Failure("the Owner rejected a write")

        open(hold, "w").close()
        C.redis_call(owner, ["SET", "key", "stalled"])

        def stalled_ms():
            for blocker in C.cluster_status(meta)["blockers"]:
                if blocker["code"] == "node_storage_stalled":
                    return int(blocker["detail"].partition("=")[2])
            return 0

        # Limit, lease and suspicion time are all over by then.
        H.wait_until("a stall far beyond the limit", 40, lambda: stalled_ms() > 15000)
        os.unlink(hold)
        H.wait_until("the stall is over", 20, lambda: stalled_ms() == 0)
        if C.redis_call(owner, ["SET", "key", "after"]) != "OK":
            raise H.Failure("the Owner did not keep its role")
        [group] = C.cluster_status(meta)["groups"]
        if group["term"] != "1":
            raise H.Failure(f"a failover began without a successor: {group}")


def run_pause_without_replicas(meta_binary, data_binary, ctl, workdir):
    """A fenced Owner that keeps running is the only Candidate and returns."""
    # Promotion rotates the history and reconnects the Meta session. A shorter
    # suspicion time could count that as another failure.
    with group_without_replicas(
        meta_binary, data_binary, ctl, workdir, suspect_after_ms=5000
    ) as (meta, owner):
        process = owner.proc
        written = 0
        # The second round starts from the history that the first one promoted.
        for term in (2, 3):
            for _ in range(100):
                if C.redis_call(owner, ["SET", f"key-{written}", "x"]) != "OK":
                    raise H.Failure("the Owner rejected a write")
                written += 1

            def group():
                [current] = C.cluster_status(meta)["groups"]
                return current

            owner.pause()
            H.wait_until(
                "the paused Owner is fenced", 40, lambda: group()["term"] == str(term)
            )
            owner.resume()
            H.wait_until(
                "the fenced Owner serves again",
                40,
                lambda: group()["serving_ready"]
                and group()["owner_node_id"] == C.DATA_NODE,
            )
            if group()["term"] != str(term):
                raise H.Failure(f"unexpected further failover: {group()}")
            keys = C.redis_call(owner, ["DBSIZE"])
            if keys != written:
                raise H.Failure(f"the returned Owner has {keys} of {written} keys")
        if owner.proc is not process or process.poll() is not None:
            raise H.Failure("the Owner did not return as the same process")


def run_multi_group(meta_binary, data_binary, ctl, workdir):
    """Lose two independent Owners and track both fences and serving cutovers."""
    C.CTL = ctl
    meta_dir = os.path.join(workdir, "meta")
    os.makedirs(meta_dir)
    meta = H.Node(meta_binary, meta_dir, 1, args=C.creation_raft_args())
    nodes = [
        C.DataProcess(
            data_binary,
            os.path.join(workdir, node_id[:8]),
            node_id,
            meta.data_control_endpoint,
        )
        for node_id in (C.PRIMARY_1, C.REPLICA_1, C.PRIMARY_2, C.REPLICA_2)
    ]
    by_id = {node.node_id: node for node in nodes}
    manifest = os.path.join(workdir, "cluster.toml")
    C.write_multi_manifest(manifest, nodes, False, meta)
    keys = {}
    try:
        meta.start(initial_cluster_manifest=manifest)
        meta.wait_leader()
        for node in nodes:
            node.start()
        C.command(
            os.environ.copy(),
            [
                ctl,
                "cluster-create",
                "--manifest",
                manifest,
                "--socket",
                meta.ctl_path,
                "--yes",
            ],
        )
        C.wait_cluster_ready(meta, "both Groups created", 40)
        reply = meta.put_automatic_uncontrolled_failover_policy(
            2, suspect_after_ms=1000
        )
        if re.fullmatch(r"OK [1-9][0-9]*", reply) is None:
            raise H.Failure(f"automatic Policy update failed: {reply}")
        H.wait_until(
            "both Owners healthy",
            40,
            lambda: all(
                group["automatic_failover_state"] == "healthy"
                and int(group["effective_threshold_ms"]) == 1000
                for group in C.cluster_status(meta)["groups"]
            ),
        )
        for group_id, (owner, replica, first, last) in C.GROUPS.items():
            key = C.key_in_range("multi-failover-" + group_id, first, last)
            keys[group_id] = key
            if C.redis_call(by_id[owner], ["SET", key, group_id]) != "OK":
                raise H.Failure("failed to seed Group")
            H.wait_until(
                "Group replica caught up",
                20,
                lambda: C.readonly_get(by_id[replica], key) == group_id,
            )
        started = time.monotonic()
        by_id[C.PRIMARY_1].force_kill()
        by_id[C.PRIMARY_2].force_kill()
        fenced, serving = {}, {}

        def both_recovered():
            for group in C.cluster_status(meta)["groups"]:
                name = group["group_id"]
                elapsed = time.monotonic() - started
                if group["term"] == "2":
                    fenced.setdefault(name, elapsed)
                if (
                    group["term"] == "2"
                    and group["serving_ready"]
                    and group["owner_node_id"] == C.GROUPS[name][1]
                ):
                    serving.setdefault(name, elapsed)
            return len(serving) == 2

        H.wait_until(
            "both Groups recover after simultaneous Owner loss", 100, both_recovered
        )
        for group_id, (_, replica, _, _) in C.GROUPS.items():
            if C.redis_call(by_id[replica], ["GET", keys[group_id]]) != group_id:
                raise H.Failure("successor lost pre-fault data")
            if C.redis_call(by_id[replica], ["SET", keys[group_id], "after"]) != "OK":
                raise H.Failure("successor rejected writes")
            H.log(
                f"{group_id}: fence={fenced[group_id]:.3f}s serving={serving[group_id]:.3f}s"
            )
        for node in nodes:
            node.terminate()
        meta.terminate()
    except Exception:
        H.dump_node_logs([meta])
        for node in nodes:
            print(node.log_tail(), file=sys.stderr)
        raise
    finally:
        for node in nodes:
            node.force_kill()
        meta.force_kill()


def assert_non_overlapping_writes(old_probe, replica_probes, successor):
    old_probe.stop_and_assert()
    for probe in replica_probes.values():
        probe.stop_and_assert()
    old_successes = old_probe.successes()
    new_successes = replica_probes[successor].successes()
    if not old_successes or not new_successes:
        raise H.Failure("partition probes missed a serving epoch")
    first_new_started = min(started for started, _ in new_successes)
    late_old = [
        interval for interval in old_successes if interval[1] >= first_new_started
    ]
    if late_old:
        raise H.Failure(
            "old and automatic successor write successes overlapped: "
            f"first_new_started={first_new_started} late_old={late_old[-3:]}"
        )
    losing = {
        node_id: probe.successes()
        for node_id, probe in replica_probes.items()
        if node_id != successor and probe.successes()
    }
    if losing:
        raise H.Failure(f"non-selected replicas accepted writes: {losing}")


def run_partition(meta, data, ctl, workdir, direction, require_fault_hook):
    del require_fault_hook
    name = "one-way-partition" if direction == "downstream" else "two-way-partition"
    fixture = F.FailoverFixture(
        meta, data, ctl, os.path.join(workdir, name), False, proxy_data_control=True
    )
    old_probe = None
    replica_probes = {}
    try:
        fixture.start_created()
        configure_fast_policies(fixture)
        key = f"{{automatic-{name}}}key"
        fixture.seed_and_wait_for_replicas(
            key, "before-partition", (F.CANDIDATE, F.FOLLOWER)
        )
        old_probe = F.ContinuousSetProbe(
            fixture.by_id[F.OWNER], f"{{automatic-{name}}}old", "old"
        )
        replica_probes = {
            node_id: F.ContinuousSetProbe(
                fixture.by_id[node_id],
                f"{{automatic-{name}}}{node_id[:8]}",
                node_id[:8],
            )
            for node_id in (F.CANDIDATE, F.FOLLOWER)
        }
        old_probe.start()
        for probe in replica_probes.values():
            probe.start()
        old_probe.wait_for_success("old Owner serves before partition", 5)
        lease_metric = "lavik_cluster_control_lease_expirations_total"
        expirations_before = fixture.by_id[F.OWNER].metric(lease_metric)

        # The explicit partition can revoke authority while a SET is in
        # flight. As in the controlled lease-fence gate, an uncertain command
        # may close without a reply; keep it out of successful-write intervals.
        # Transport surprises before the fault cut remain failures.
        old_probe.assert_healthy()
        old_probe.allow_fence_disconnects()
        for probe in replica_probes.values():
            probe.assert_healthy()
            probe.allow_fence_disconnects()
        fixture.partition_owner_control(direction)
        expected_reason = "heartbeat_expired" if direction == "downstream" else None
        wait_suspect(fixture, reason=expected_reason, timeout=20)
        successor = wait_successor(fixture)
        replica_probes[successor].wait_for_success(
            "automatic successor serves writes", 10
        )
        fixture.by_id[F.OWNER].wait_metric(
            lease_metric,
            lambda value: value > expirations_before,
            "partitioned Owner self-fences on finite lease expiry",
            timeout=15,
        )
        time.sleep(1.0)
        assert_non_overlapping_writes(old_probe, replica_probes, successor)

        post_cutover = "automatic-successor-only"
        wait_first_write(fixture, successor, key, post_cutover)
        rejection = F.redis_error(
            fixture.by_id[F.OWNER], ["SET", key, "stale-owner-write"]
        )
        if not rejection.startswith(("CLUSTERDOWN", "TRYAGAIN", "MOVED")):
            raise H.Failure(f"partitioned old Owner was not fenced: {rejection}")

        require_automatic_begin(fixture, expected_reason)
        fixture.heal_owner_control()
        F.wait_owner(fixture, successor, fixture.data_nodes)
        if F.readonly_get(fixture.by_id[F.OWNER], key) != post_cutover:
            raise H.Failure("healed old Owner did not follow successor")
        fixture.require_expected_processes_alive()
        H.log(
            f"{name}: old Owner self-fenced, writes never overlapped, "
            f"and successor {successor[:8]} served term 2"
        )
        fixture.clean_shutdown()
    except Exception:
        fixture.dump_logs()
        raise
    finally:
        if old_probe is not None:
            old_probe.stop()
        for probe in replica_probes.values():
            probe.stop()
        fixture.force_kill()


def kill_logged_meta(fixture, marker, timeout=40):
    paused = None

    def observed():
        nonlocal paused
        paused = next(
            (node for node in fixture.metas if marker in node.log_tail(lines=1000)),
            None,
        )
        return paused is not None

    H.wait_until(marker, timeout, observed)
    paused.kill9()
    # rediscover_leader is an election-race helper for an already elected
    # cluster and intentionally probes each seed once. Here the old leader was
    # just killed, so wait through Raft's failure detector and election.
    fixture.leader = H.find_leader(
        [meta for meta in fixture.metas if meta.id != paused.id], timeout=20
    )
    return paused


def run_leader_threshold(meta, data, ctl, workdir, require_fault_hook):
    del require_fault_hook
    fixture = F.FailoverFixture(
        meta, data, ctl, os.path.join(workdir, "leader-threshold"), False
    )
    try:
        fixture.start_created()
        configure_fast_policies(fixture, suspect_after_ms=3000)
        fixture.by_id[F.OWNER].force_kill()
        old_suspect = wait_group(
            fixture,
            "old leader accumulates a material SUSPECT interval",
            lambda group: group.get("automatic_failover_state") == "suspect"
            and group.get("current_reason") == "session_missing"
            and int(group.get("suspect_elapsed_ms", "0")) >= 1500
            and int(group.get("suspect_elapsed_ms", "0"))
            < int(group.get("effective_threshold_ms", "0")),
            timeout=20,
        )
        old_elapsed_ms = int(old_suspect["suspect_elapsed_ms"])
        old_leader = fixture.leader
        old_leader.kill9()
        fixture.leader = H.find_leader(
            [meta for meta in fixture.metas if meta.id != old_leader.id], timeout=20
        )
        wait_group(
            fixture,
            "replacement leader reports observation warmup",
            lambda group: group.get("automatic_failover_state") == "blocked"
            and group.get("blocked_reason") == "leadership_warmup",
            timeout=10,
        )
        wait_suspect(fixture, reason="session_missing", timeout=20)
        # A replacement Leader must not inherit the old Leader's elapsed
        # suspicion. Stay inside the fresh 3s interval and prove term 1 holds.
        time.sleep(2.0)
        before = group_status(fixture, time.monotonic() + 5)
        if before.get("term") != "1" or before.get("owner_node_id") != F.OWNER:
            raise H.Failure(f"replacement leader reused prior debounce: {before}")
        successor = wait_successor(fixture)
        require_successor_write(fixture, successor, "leader-threshold")
        require_automatic_begin(fixture)
        fixture.require_expected_processes_alive(
            dead_meta_ids=(old_leader.id,), dead_data_ids=(F.OWNER,)
        )
        H.log(
            "leader-threshold: replacement discarded "
            f"{old_elapsed_ms}ms of prior suspicion; warmup and full "
            f"debounce preceded successor {successor[:8]}"
        )
        fixture.clean_shutdown()
    except Exception:
        fixture.dump_logs()
        raise
    finally:
        fixture.force_kill()


def run_leader_freeze(meta, data, ctl, workdir, require_fault_hook):
    """A frozen Meta leader must not cost a healthy Owner its authority for long."""
    del require_fault_hook
    fixture = F.FailoverFixture(
        meta, data, ctl, os.path.join(workdir, "leader-freeze"), False
    )
    try:
        fixture.start_created()
        configure_fast_policies(fixture, suspect_after_ms=5000)
        owner = fixture.by_id[F.OWNER]
        key = "{automatic-leader-freeze}key"
        fixture.seed_and_wait_for_replicas(
            key, "before-freeze", (F.CANDIDATE, F.FOLLOWER)
        )

        # The disconnected state lasts for about 0.1 s and a poll can miss it.
        # The counter of connection attempts keeps the evidence.
        reconnects_metric = "lavik_cluster_control_reconnects_total"
        reconnects_before = owner.metric(reconnects_metric)

        # The kernel of the paused process keeps its connections open and
        # accepts new ones, unlike that of a killed process.
        frozen = fixture.leader
        started = time.monotonic()
        frozen.pause()
        # Discovering the new leader can block through the entire reconnect.
        # Measure the first successful write before waiting for discovery.
        owner.wait_metric(
            reconnects_metric,
            lambda value: value > reconnects_before,
            "Owner gives up the frozen Meta leader",
            timeout=20,
        )
        lost = time.monotonic()
        H.wait_until(
            "Owner serves again through the new Meta leader",
            30,
            lambda: F.redis_call(owner, ["SET", key, "after-freeze"]) == "OK",
        )
        gap = time.monotonic() - lost
        # One handshake deadline (10s) spent on the frozen member exceeds this.
        if gap > 8:
            raise H.Failure(f"Owner needed {gap:.1f}s to find the new Meta leader")
        fixture.leader = H.find_leader(
            [node for node in fixture.metas if node.id != frozen.id], timeout=20
        )
        time.sleep(8)
        group = group_status(fixture, time.monotonic() + 5)
        if group.get("term") != "1" or group.get("owner_node_id") != F.OWNER:
            raise H.Failure(f"healthy Owner was replaced: {group}")
        frozen.resume()
        fixture.require_expected_processes_alive()
        H.log(
            f"leader-freeze: Owner left the frozen leader after "
            f"{lost - started:.1f}s and served again {gap:.1f}s later"
        )
        fixture.clean_shutdown()
    except Exception:
        fixture.dump_logs()
        raise
    finally:
        fixture.force_kill()


def run_leader_cut(meta, data, ctl, workdir, phase, require_fault_hook):
    variable = PAUSE_BEFORE_PROPOSE if phase == "proposal" else PAUSE_AFTER_COMMIT
    marker = (
        "automatic failover paused before Begin proposal"
        if phase == "proposal"
        else "failover reconciliation paused after automatic uncontrolled Begin group="
    )
    if require_fault_hook and not F.binary_contains(meta, variable.encode()):
        raise H.Failure(f"automatic failover gate requires {variable}")
    previous = os.environ.get(variable)
    os.environ[variable] = "15000"
    fixture = F.FailoverFixture(
        meta, data, ctl, os.path.join(workdir, f"leader-{phase}"), require_fault_hook
    )
    try:
        fixture.start_created()
        # This gate requires exactly one Begin across Meta recovery. Promotion
        # rotates replication history and reconnects the new Owner's session;
        # a 1s debounce can legitimately declare that reconnect a second Owner
        # failure. Use the bootstrap-default debounce for this recovery gate,
        # retaining the exact term/unique-Begin assertions below. The dedicated
        # Owner-loss and partition gates still exercise the 1s threshold.
        configure_fast_policies(fixture, suspect_after_ms=5000)
        fixture.by_id[F.OWNER].force_kill()
        paused = kill_logged_meta(fixture, marker, timeout=30)
        if phase == "proposal":
            cut = group_status(fixture, time.monotonic() + 5)
            if cut.get("term") != "1":
                raise H.Failure(f"pre-proposal leader appended before its cut: {cut}")
        successor = wait_successor(fixture, timeout=120)
        require_successor_write(fixture, successor, f"leader-{phase}")
        require_automatic_begin(fixture)
        fixture.require_expected_processes_alive(
            dead_meta_ids=(paused.id,), dead_data_ids=(F.OWNER,)
        )
        if phase == "commit":
            H.log(
                "leader-commit: durable transition resumed on replacement "
                f"leader and successor {successor[:8]} served"
            )
        else:
            H.log(
                "leader-proposal: replacement leader performed a fresh "
                f"detection and successor {successor[:8]} served"
            )
        fixture.clean_shutdown()
    except Exception:
        fixture.dump_logs()
        raise
    finally:
        fixture.force_kill()
        if previous is None:
            os.environ.pop(variable, None)
        else:
            os.environ[variable] = previous


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("meta")
    parser.add_argument("data")
    parser.add_argument("ctl")
    parser.add_argument("workdir", nargs="?")
    parser.add_argument(
        "--case",
        choices=(
            "owner-kill",
            "multi-group",
            "owner-pause",
            "owner-pause-alone",
            "owner-stall",
            "owner-stall-alone",
            "candidate-retry",
            "candidate-replace",
            "one-way-partition",
            "two-way-partition",
            "leader-threshold",
            "leader-freeze",
            "leader-proposal",
            "leader-commit",
        ),
        required=True,
    )
    parser.add_argument("--require-fault-hook", action="store_true")
    return parser.parse_args()


def main():
    args = parse_args()
    binaries = {
        name: os.path.abspath(getattr(args, name)) for name in ("meta", "data", "ctl")
    }
    work_argv = [sys.argv[0], binaries["meta"]]
    if args.workdir is not None:
        work_argv.append(os.path.abspath(args.workdir))
    workdir, keep = H.make_workdir(work_argv, "meta_automatic_failover_")
    started = time.monotonic()
    try:
        common = (binaries["meta"], binaries["data"], binaries["ctl"], workdir)
        if args.case == "multi-group":
            run_multi_group(*common)
        elif args.case in ("owner-kill", "owner-pause", "owner-stall"):
            run_owner_loss(*common, args.case, args.require_fault_hook)
        elif args.case == "owner-pause-alone":
            run_pause_without_replicas(*common)
        elif args.case in ("candidate-retry", "candidate-replace"):
            run_candidate_timeout(*common, spare=args.case == "candidate-replace")
        elif args.case == "owner-stall-alone":
            run_stall_without_replicas(*common)
        elif args.case == "one-way-partition":
            run_partition(*common, "downstream", args.require_fault_hook)
        elif args.case == "two-way-partition":
            run_partition(*common, "both", args.require_fault_hook)
        elif args.case == "leader-threshold":
            run_leader_threshold(*common, args.require_fault_hook)
        elif args.case == "leader-freeze":
            run_leader_freeze(*common, args.require_fault_hook)
        elif args.case == "leader-proposal":
            run_leader_cut(*common, "proposal", args.require_fault_hook)
        elif args.case == "leader-commit":
            run_leader_cut(*common, "commit", args.require_fault_hook)
        H.log(f"PASS case={args.case} in {time.monotonic() - started:.1f}s")
        return 0
    except Exception as error:  # noqa: BLE001 - retain process evidence
        H.log(f"FAIL case={args.case}: {error}")
        keep = True
        H.log(f"retained workdir: {workdir}")
        return 1
    finally:
        H.cleanup(workdir, keep)


if __name__ == "__main__":
    H.set_tag("gate-automatic-failover")
    sys.exit(main())
