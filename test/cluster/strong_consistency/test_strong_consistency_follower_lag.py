#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

"""
Reproducers for SCYLLADB-7542: a follower of a strongly consistent tablet which
falls a little behind is cut off for good, and then keeps the commitlog from
being freed.

A tablet's raft leader snapshots once its in-memory log reaches
snapshot_threshold_log_size, 10MB, and keeps only snapshot_trailing entries of
it, 200 by default.  A follower further behind than that needs a snapshot
transfer, which strongly consistent tables do not have yet (SCYLLADB-2565), so
it never catches up.  Under load 200 entries are tens of milliseconds of
writes.

The follower keeps the last commitlog segment it wrote entries of that group
to: a segment is released only once its entries are committed, and the
follower never learns that they are.  Segments are deleted in id order, so
that segment holds back every newer one on its shard, which then fills up with
the writes of the groups the follower still takes part in.

Both tests assert what should happen, so their main cases fail until
SCYLLADB-7542 is fixed, and pass after that with no change.  Each has a
control case which passes today and shows that the main case fails only
because of the bug:

  - A follower which lags ~1MB behind its leader across the leader's snapshot
    has to catch up.  The control bounds the trailing part of the snapshot by
    4MB rather than by 200 entries, the way a fix could.
  - A lost follower must not keep the commitlog from being freed.  The control
    writes and flushes the same without losing a follower.
"""

from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass, field
from typing import Any

import pytest
from cassandra.query import PreparedStatement

from test.cluster.strong_consistency.config import boot_sc_cluster, sc_keyspace_opts
from test.cluster.strong_consistency.test_strong_consistency_follower_log_full import (
    AVOID_LEADERSHIP_INJECTION,
    DEFAULT_LIMITS,
    LOG_SIZE_INJECTION,
    LogLimits,
    RaftGroup,
)
from test.cluster.test_strong_consistency import get_table_raft_group_id, wait_for_leader
from test.cluster.util import new_test_keyspace
from test.pylib.internal_types import ServerInfo
from test.pylib.rest_client import wait_for_apply_committed
from test.pylib.scylla_cluster_manager import ScyllaClusterManager

logger = logging.getLogger(__name__)

MiB = 1024 * 1024
ROW = bytes(1024)
CONCURRENCY = 64
# A writer stops after this many failed writes: the rest would only wait out
# their timeouts too.
MAX_ERRORS = 10

# The limits of a tablet group with no injection: raft_max_log_size and the
# threshold from groups_manager.cc, the trailing size is raft's default.
PRODUCTION_LIMITS = LogLimits(max_log_size=20 * MiB, snapshot_threshold_log_size=10 * MiB,
                              snapshot_trailing_size=1 * MiB)
# raft::server::configuration::snapshot_trailing, which the injection lifts.
SNAPSHOT_TRAILING_ENTRIES = 200
# What a fix could do: the same log and threshold, and the trailing part bounded
# by bytes only.
TRAILING_BY_BYTES_LIMITS = LogLimits(max_log_size=20 * MiB, snapshot_threshold_log_size=10 * MiB,
                                     snapshot_trailing_size=4 * MiB)

# How far behind the leader's snapshot the paused follower gets, in rows: far
# more than SNAPSHOT_TRAILING_ENTRIES, and ~1MB, a quarter of the trailing part
# of the control.
LAG_ROWS = 1000
FILL_CHUNK = 500
PAUSED_CHUNK = 50
POST_RESUME_ROWS = 300

# A small commitlog, so that a few times its size is written quickly.  With one
# shard it is the whole limit of that shard.
COMMITLOG_MB = 32
COMMITLOG_CONFIG = {"commitlog_segment_size_in_mb": 1, "commitlog_total_space_in_mb": COMMITLOG_MB}
BULK_ROWS = 3 * COMMITLOG_MB * MiB // len(ROW)
# Writes to the table the follower is lost in.  With DEFAULT_LIMITS its leader
# snapshots past a paused follower within a few hundred of them.
CUT_ROWS = 1000
# After flushing every memtable, a node may still hold the segment with the
# last entries of each group and the active one.
RECLAIMED_BELOW = COMMITLOG_MB * MiB // 4

SNAPSHOT_TRANSFER_LINE = "Transferring snapshot to"


@dataclass
class Writer:
    """Writes 1KB rows to a table, sent to the leader: the driver would send
    some to a paused replica, where they wait until it is back."""

    cql: Any
    table: str
    stmt: PreparedStatement
    host: Any
    next_key: int = 0
    written: int = 0
    errors: list[Exception] = field(default_factory=list)

    @classmethod
    async def create(cls, cql, table: str, leader: ServerInfo) -> Writer:
        await cql.run_async(f"CREATE TABLE {table} (pk int PRIMARY KEY, v blob)")
        stmt = cql.prepare(f"INSERT INTO {table} (pk, v) VALUES (?, ?)")
        host = cql.cluster.metadata.get_host(leader.ip_addr)
        assert host is not None, f"the driver does not know {leader.ip_addr}"
        return cls(cql, table, stmt, host)

    async def write(self, rows: int) -> None:
        """Write `rows` new rows, CONCURRENCY at a time.  A failed write goes
        to `errors`, which the caller checks."""
        end = self.next_key + rows

        async def worker() -> None:
            while self.next_key < end and len(self.errors) < MAX_ERRORS:
                key = self.next_key
                self.next_key += 1
                try:
                    await self.cql.run_async(self.stmt.bind([key, ROW]), host=self.host)
                    self.written += 1
                except Exception as exc:
                    logger.warning("Write of %d to %s failed: %r", key, self.table, exc)
                    self.errors.append(exc)
        await asyncio.gather(*(worker() for _ in range(CONCURRENCY)))

    def check(self, what: str) -> None:
        assert not self.errors, (
            f"precondition not met: {what}: {len(self.errors)} writes to {self.table} failed, "
            f"the first with {self.errors[0]!r}")


async def pin_leader(manager: ScyllaClusterManager, leader: ServerInfo, followers: list[ServerInfo],
                     limits: LogLimits | None) -> None:
    """Make `leader` the only node which may lead, and with `limits`, set the
    log limits of every node.  Before any table exists: a group reads them when
    it starts, and its first election must not pick a follower."""
    for server in [leader, *followers]:
        if limits:
            await manager.api.enable_injection(
                server.ip_addr, LOG_SIZE_INJECTION, one_shot=False, parameters=limits.parameters)
        if server is not leader:
            await manager.api.enable_injection(server.ip_addr, AVOID_LEADERSHIP_INJECTION, one_shot=False)


async def raft_group(manager: ScyllaClusterManager, ks: str, table: str, leader: ServerInfo,
                     followers: list[ServerInfo], limits: LogLimits, timeout: float) -> RaftGroup:
    """Wait for the one raft group of `table` to elect `leader`."""
    group_id = await get_table_raft_group_id(manager, ks, table)
    await wait_for_leader(manager, leader, group_id,
                          expected_host_id=await manager.get_host_id(leader.server_id), timeout=timeout)
    return RaftGroup(manager, ks, table, group_id, leader, followers, limits)


@pytest.mark.asyncio
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
@pytest.mark.parametrize("limits", [None, TRAILING_BY_BYTES_LIMITS], ids=["production", "trailing_by_bytes"])
async def test_sc_follower_lagging_across_leader_snapshot_is_not_lost(
    manager: ScyllaClusterManager, scale_timeout, limits: LogLimits | None,
):
    """A follower paused while the leader writes the last ~1MB before its
    snapshot, of a 10MB log, has to catch up once it is back."""
    servers, cql = await boot_sc_cluster(manager, num_nodes=3)
    leader, followers = servers[0], servers[1:]
    lagging = followers[0]
    await pin_leader(manager, leader, followers, limits)
    async with new_test_keyspace(manager, sc_keyspace_opts(replication_factor=3, initial_tablets=1)) as ks:
        writer = await Writer.create(cql, f"{ks}.t", leader)
        group = await raft_group(manager, ks, "t", leader, followers, limits or PRODUCTION_LIMITS, scale_timeout(60))
        threshold = group.leader_limits.snapshot_threshold_log_size

        async def leader_usage() -> float:
            return (await group.state(leader)).log_memory_usage

        # How many bytes of the leader's log a row takes.
        usage = await leader_usage()
        await writer.write(FILL_CHUNK)
        writer.check("filling the leader's log")
        row_bytes = (await leader_usage() - usage) / FILL_CHUNK
        assert row_bytes >= len(ROW), (
            f"precondition not met: the leader's log grew by {row_bytes} bytes per {len(ROW)} bytes row")

        # Fill the log until LAG_ROWS short of the threshold.  Should the leader
        # snapshot on the way, its log shrinks, and this goes on in the next window.
        deadline = time.monotonic() + scale_timeout(120)
        while (rows_left := int((threshold - await leader_usage()) / row_bytes)) > LAG_ROWS:
            assert time.monotonic() < deadline, (
                f"precondition not met: the leader's log did not get close to {threshold} bytes, "
                f"{rows_left} rows short")
            await writer.write(min(FILL_CHUNK, rows_left - LAG_ROWS))
            writer.check("filling the leader's log")
        usage = await leader_usage()
        logger.info("The leader's log is at %d bytes, %d rows of %.0f bytes short of the threshold %d",
                    usage, rows_left, row_bytes, threshold)

        # Pause the follower, and write until the leader snapshots.
        leader_log = await manager.server_open_log(leader.server_id)
        mark = await leader_log.mark()
        await manager.server_pause(lagging.server_id)
        paused_rows = 0
        try:
            while True:
                await writer.write(PAUSED_CHUNK)
                writer.check(f"writes with {lagging.ip_addr} paused, the leader has a quorum with the other follower")
                paused_rows += PAUSED_CHUNK
                # Only a snapshot shrinks the leader's log, by however much a
                # fix keeps of it.
                if (new_usage := await leader_usage()) < usage:
                    break
                usage = new_usage
                assert paused_rows < 3 * LAG_ROWS, (
                    f"precondition not met: the leader did not snapshot after {paused_rows} rows "
                    f"with {lagging.ip_addr} paused, its log is at {new_usage} bytes")
        finally:
            await manager.server_unpause(lagging.server_id)

        # The leader snapshotted while it wrote the last chunk.
        lag_rows = paused_rows - PAUSED_CHUNK
        lag_bytes = paused_rows * row_bytes
        logger.info("The leader snapshotted %d to %d rows after %s was paused", lag_rows, paused_rows, lagging.ip_addr)
        assert lag_rows > 2 * SNAPSHOT_TRAILING_ENTRIES and lag_bytes < TRAILING_BY_BYTES_LIMITS.snapshot_trailing_size / 2, (
            f"precondition not met: {lagging.ip_addr} lags {lag_rows} to {paused_rows} entries, ~{lag_bytes:.0f} bytes, "
            f"behind the leader's snapshot")
        lag = (f"{lagging.ip_addr} lagged ~{paused_rows} entries, ~{lag_bytes / MiB:.1f}MB, behind the leader when it "
               f"snapshotted its {threshold / MiB:.0f}MB log")

        await writer.write(POST_RESUME_ROWS)
        writer.check(f"writes after {lagging.ip_addr} was resumed")
        committed = await wait_for_apply_committed(manager.api, leader.ip_addr, group.group_id,
                                                   timeout=int(scale_timeout(30)))

        # Until the follower applied everything the leader committed.
        deadline = time.monotonic() + scale_timeout(60)
        while True:
            transfers = await leader_log.grep(rf"\[sc-{group.group_id}\] {SNAPSHOT_TRANSFER_LINE}",
                                              from_mark=mark, max_count=1)
            assert not transfers, (
                f"{lag}, and the leader needs a snapshot transfer to it, which strongly consistent tables "
                f"do not have, so it is lost (SCYLLADB-7542): {transfers[0][0].strip()}")
            state = await group.state(leader)
            assert not state.blocked_snapshot, (
                f"{lag}, and the leader waits for a snapshot transfer to it, which strongly consistent tables "
                f"do not have, so it is lost (SCYLLADB-7542): {state}")
            applied = await wait_for_apply_committed(manager.api, lagging.ip_addr, group.group_id,
                                                     timeout=int(scale_timeout(30)))
            if applied >= committed:
                break
            assert time.monotonic() < deadline, (
                f"{lag}, and it did not catch up: it applied up to index {applied}, the leader committed "
                f"{committed} (SCYLLADB-7542). Leader: {state}, follower: {await group.state(lagging)}")
            await asyncio.sleep(0.1)
        logger.info("%s caught up with the leader at index %d", lagging.ip_addr, applied)


def in_mb(usage: dict[str, tuple[float, float]]) -> dict[str, str]:
    return {ip: f"{active / MiB:.1f}MB in use, {total / MiB:.1f}MB of files" for ip, (active, total) in usage.items()}


async def commitlog_usage(manager: ScyllaClusterManager, server: ServerInfo) -> tuple[float, float]:
    """The bytes in use in the node's commitlog, and those of its files.  Not
    the files: a segment which is freed may be kept as a recycled file."""
    metrics = await manager.metrics.query(server.ip_addr, names=["scylla_commitlog_disk_*"])
    active = metrics.get("scylla_commitlog_disk_active_bytes")
    total = metrics.get("scylla_commitlog_disk_total_bytes")
    assert active is not None and total is not None, f"no commitlog metrics on {server.ip_addr}"
    return active, total


@pytest.mark.asyncio
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
@pytest.mark.parametrize("lose_follower", [True, False], ids=["lost_follower", "no_lost_follower"])
async def test_sc_lost_follower_does_not_hold_commitlog(
    manager: ScyllaClusterManager, scale_timeout, lose_follower: bool,
):
    """A follower which is cut off from one tablet and takes part in another
    has its commitlog freed like any other node, once every memtable is flushed.

    Two tables of one tablet each, on the same three nodes and the same shard:
    the follower is lost in `cut`, and `bulk` takes writes of three times the
    commitlog size, which all three nodes log."""
    servers, cql = await boot_sc_cluster(manager, num_nodes=3, cmdline=["--smp", "1"], config=COMMITLOG_CONFIG)
    leader, followers = servers[0], servers[1:]
    lost = followers[0]
    # Small log limits for `cut`, so that a few hundred writes take its leader
    # past the follower.
    await pin_leader(manager, leader, followers, DEFAULT_LIMITS)
    async with new_test_keyspace(manager, sc_keyspace_opts(replication_factor=3, initial_tablets=1)) as ks:
        cut = await Writer.create(cql, f"{ks}.cut", leader)
        cut_group = await raft_group(manager, ks, "cut", leader, followers, DEFAULT_LIMITS, scale_timeout(60))
        # `bulk` keeps the production limits: a group reads them as it starts.
        for server in servers:
            await manager.api.disable_injection(server.ip_addr, LOG_SIZE_INJECTION)
        bulk = await Writer.create(cql, f"{ks}.bulk", leader)
        await raft_group(manager, ks, "bulk", leader, followers, PRODUCTION_LIMITS, scale_timeout(60))

        leader_log = await manager.server_open_log(leader.server_id)
        mark = await leader_log.mark()
        writing = asyncio.create_task(cut.write(CUT_ROWS))
        if lose_follower:
            # Paused while writes are on their way, so that the follower is cut
            # off holding entries it does not know are committed.
            while cut.written < CUT_ROWS // 4 and not writing.done():
                await asyncio.sleep(0.01)
            await manager.server_pause(lost.server_id)
            try:
                await writing
            finally:
                await manager.server_unpause(lost.server_id)
        else:
            await writing
        cut.check(f"writes to {cut.table}")

        if lose_follower:
            # blocked_followers{reason="snapshot"} counts the follower only
            # while a transfer is on its way, a moment for each one that fails;
            # each of them leaves a line in the leader's log.
            try:
                await leader_log.wait_for(rf"\[sc-{cut_group.group_id}\] {SNAPSHOT_TRANSFER_LINE}",
                                          from_mark=mark, timeout=scale_timeout(30))
            except TimeoutError:
                pytest.fail(f"precondition not met: the leader did not try to transfer a snapshot of {cut.table} "
                            f"to {lost.ip_addr}: {await cut_group.state(leader)}")
            state = await cut_group.state(lost)
            assert state.uncommitted_entries > 0, (
                f"precondition not met: {lost.ip_addr} was cut off from {cut.table} holding no entry it does not "
                f"know is committed, so it keeps no commitlog segment for it: {state}")
            logger.info("%s is lost in %s: %s", lost.ip_addr, cut.table, state)

        before = {s.ip_addr: await commitlog_usage(manager, s) for s in servers}
        logger.info("Commitlog before the writes: %s", in_mb(before))
        await bulk.write(BULK_ROWS)
        logger.info("Wrote %d rows to %s, %d failed", bulk.written, bulk.table, len(bulk.errors))

        # Freed segments go in the background after the flush, and a group
        # releases its last one only once the commitlog moved past it, which
        # may dirty system.raft_groups again: so flush again until then.
        deadline = time.monotonic() + scale_timeout(30)
        while True:
            for server in servers:
                await manager.api.flush_all_keyspaces(server.ip_addr)
            after = {s.ip_addr: await commitlog_usage(manager, s) for s in servers}
            held = {ip: usage for ip, usage in after.items() if usage[0] >= RECLAIMED_BELOW}
            if not held or time.monotonic() >= deadline:
                break
            await asyncio.sleep(1)
        logger.info("Commitlog after the flush: %s", in_mb(after))

        cause = (f"{lost.ip_addr} was lost in {cut.table}, and keeps the commitlog segment of its last entries; "
                 f"segments are deleted in order (SCYLLADB-7542)" if lose_follower else "no follower was lost")
        assert not bulk.errors, (
            f"{len(bulk.errors)} writes to {bulk.table} failed, the first with {bulk.errors[0]!r}: the commitlog of "
            f"a node is full and its segments are not deleted; {cause}. Commitlog after the flush: {in_mb(after)}")
        assert not held, (
            f"the commitlog of {sorted(held)} is not freed by flushing every memtable, of a {COMMITLOG_MB}MB limit: "
            f"{cause}. Before the writes: {in_mb(before)}, after the flush: {in_mb(after)}")
