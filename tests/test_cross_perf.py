"""Offline unit tests for tests/cross_perf.py (stdlib only, no live cluster)."""
from __future__ import annotations

import copy
import io
import json
from pathlib import Path
from typing import Mapping, Sequence
import subprocess as sp
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout

TESTS_DIR = Path(__file__).resolve().parent
if str(TESTS_DIR) not in sys.path:
    sys.path.insert(0, str(TESTS_DIR))

import cross_perf  # noqa: E402


def _explain_json(exec_ms: float = 420.5, shared_hit: int = 24500, shared_read: int = 0) -> str:
    return json.dumps([
        {
            "Plan": {
                "Node Type": "Aggregate",
                "Shared Hit Blocks": shared_hit,
                "Shared Read Blocks": shared_read,
                "Plans": [
                    {
                        "Node Type": "Nested Loop",
                        "Plans": [
                            {
                                "Node Type": "Index Scan",
                                "Relation Name": "pgbench_accounts",
                                "Index Cond": "(aid = ((g * 2654435761) % 1500000 + 1))",
                                "Actual Rows": 1,
                                "Actual Loops": 5000,
                            }
                        ],
                    }
                ],
            },
            "Planning Time": 0.4,
            "Execution Time": exec_ms,
        }
    ])


def _meminfo_text(total_kib: int, avail_kib: int) -> str:
    return (
        f"MemTotal:       {total_kib} kB\n"
        f"MemFree:         {avail_kib // 2} kB\n"
        f"MemAvailable:   {avail_kib} kB\n"
        "SwapTotal:             0 kB\n"
    )


class FakeCluster:
    """In-memory deterministic simulator for warmbranch, vx, psql, and ssh."""

    def __init__(
        self,
        *,
        source_worker: str = "worker-0",
        vx_as_object: bool = False,
        vx_phase_value: object = "PHASE_RUNNING",
        negative_other_delta: bool = False,
    ) -> None:
        self.source_worker = source_worker
        self.vx_as_object = vx_as_object
        self.vx_phase_value = vx_phase_value
        self.negative_other_delta = negative_other_delta

        self.src_name = "main"
        self.src_mid = "mch_src0001"
        self.src_port = 15432
        self.src_pm = "2026-12-20 10:00:00+00"
        self.src_sql_pm = "2026-12-20 10:00:00+00"
        self.working_pages = 28717
        self.src_buffers = 28717
        self.next_port = 15433
        self.next_seq = 1

        self.snapshots: dict[str, dict] = {}
        self.branches: dict[str, dict] = {}
        self.incomplete_ops: list[dict] = []
        self.balances: dict[int, int] = {self.src_port: 0}
        self.vx_machines: dict[str, dict] = {
            self.src_mid: {
                "id": self.src_mid,
                "on": self.source_worker,
                "phase": self.vx_phase_value,
                "wanted": self.vx_phase_value,
            }
        }

        self.worker_totals = {"worker-0": 32_768_000, "worker-1": 32_768_000}
        self.base_avail = {"worker-0": 28_000_000, "worker-1": 29_500_000}

        # Fault injection hooks (synthetic offline scenarios).
        self.lie_vx_worker_for_opposite: bool = False
        self.mark_child_moving_in_vx: bool = False
        self.whois_mismatch: bool = False
        self.reuse_source_mid: bool = False
        self.restart_postmaster: bool = False
        self.leak_write_to_source: bool = False
        self.corrupt_child_readback: bool = False
        self.fail_branch_with_wal_op: bool = False
        self.fail_branch_timeout: bool = False
        self.fail_ssh_with_diagnostics: bool = False
        self.inject_unrelated_op_on_branch: bool = False

        # Recorded audit trails.
        self.calls: list[tuple[list[str], dict[str, str]]] = []
        self.reconcile_calls: int = 0
        self.rm_calls: list[str] = []
        self.max_concurrent_children: int = 0
        self.created_snapshots: list[str] = []
        self.created_branches: list[str] = []
        self.branch_arm_seq: int = 0

        self._clock_ns = 1_000_000_000

    def clock_ns(self) -> int:
        self._clock_ns += 50_000_000
        return self._clock_ns

    def base_env(self) -> dict[str, str]:
        return {
            "WARMBRANCH_DB": "/private/lab/state.db",
            "PGPASSWORD": "super-secret-pg-password-999",
            "VIRTAX_API_KEY": "secret-virtax-token-abc",
            "PSQL": "/opt/private/bin/psql",
            "VX": "/opt/private/bin/vx",
            "WB_WORKER_0": "alias-worker-zero",
            "WB_WORKER_1": "alias-worker-one",
        }

    def exec_proc(
        self, argv: Sequence[str], env: Mapping[str, str], timeout_s: float
    ) -> tuple[int, str, str]:
        argv, env = list(argv), dict(env)
        self.calls.append((list(argv), dict(env)))
        exe = argv[0]
        if exe == "/opt/private/bin/warmbranch":
            return self._handle_wb(argv[1:], env, timeout_s)
        if exe == "/opt/private/bin/vx":
            return self._handle_vx(argv[1:])
        if exe == "/opt/private/bin/psql":
            return self._handle_psql(argv[1:])
        if exe == "ssh":
            return self._handle_ssh(argv[1:])
        return 127, "", "unknown binary"

    def _source_record(self) -> dict:
        return {
            "name": self.src_name,
            "machine_id": self.src_mid,
            "network_id": "net_src01",
            "boot_disk_id": "dsk_boot01",
            "data_disk_id": "dsk_data01",
            "database": "bench",
            "target_relation": "pgbench_accounts",
            "pg_user": "postgres",
            "pg_password": "super-secret-pg-password-999",
            "postmaster_start_time": self.src_pm,
            "proxy_port": self.src_port,
            "state": "SERVING",
            "created_at_ms": 1_700_000_000_000,
        }

    def _handle_wb(
        self, args: list[str], _env: dict[str, str], timeout_s: float
    ) -> tuple[int, str, str]:
        sub = args[0]
        if sub == "status":
            return 0, json.dumps({
                "cluster_build": "0.1.18",
                "cluster_machines": len(self.vx_machines),
                "cluster_memory_used_bytes": 4_000_000_000,
                "sources": [self._source_record()],
                "snapshots": list(self.snapshots.values()),
                "branches": [b["record"] for b in self.branches.values()],
                "incomplete_ops": list(self.incomplete_ops),
            }), ""

        if sub == "inspect":
            name = args[1]
            if name == self.src_name:
                return 0, json.dumps({
                    "ok": True,
                    "machine_id": self.src_mid,
                    "branch_name": self.src_name,
                    "state": "serving",
                    "pg_version": "17.2",
                    "postmaster_start_time": self.src_pm,
                    "current_wal_lsn": "0/1000000",
                    "in_recovery": False,
                    "database_size_bytes": 268_435_456,
                    "shared_buffers": "512MB",
                    "active_client_backends": 0,
                    "resident_buffers_total": 30000,
                    "resident_buffers_target": self.src_buffers,
                    "hooks_seen": [],
                }), ""
            if name in self.branches:
                br = self.branches[name]
                return 0, json.dumps({
                    "ok": True,
                    "machine_id": br["attested_mid"],
                    "branch_name": name,
                    "state": "published",
                    "pg_version": "17.2",
                    "postmaster_start_time": br["record"]["postmaster_start_time"],
                    "current_wal_lsn": "0/1000000",
                    "in_recovery": False,
                    "database_size_bytes": 268_435_456,
                    "shared_buffers": "512MB",
                    "active_client_backends": 0,
                    "resident_buffers_total": 30000,
                    "resident_buffers_target": br["record"]["resident_buffers_target"],
                    "hooks_seen": ["HOOK_AFTER_START_FROM_POINT"],
                }), ""
            return 1, "", "unknown target"

        if sub == "snapshot":
            snap_name = args[args.index("--name") + 1]
            self.next_seq += 1
            rec = {
                "name": snap_name,
                "source_name": self.src_name,
                "point_id": f"pt_{self.next_seq:04d}",
                "boot_disk_id": f"dsk_pboot_{self.next_seq:04d}",
                "data_disk_id": f"dsk_pdata_{self.next_seq:04d}",
                "postmaster_start_time": self.src_pm,
                "wal_lsn": "0/1000000",
                "resident_buffers_target": self.src_buffers,
                "pinned": True,
                "state": "READY",
                "created_at_ms": 1_700_000_000_000 + self.next_seq,
            }
            self.snapshots[snap_name] = rec
            self.created_snapshots.append(snap_name)
            return 0, json.dumps({
                "snapshot": rec,
                "prepare_ms": 110,
                "checkpoint_ms": 85,
                "capture_ms": 620,
                "pin_ms": 40,
                "total_ms": 790,
                "proxy_drained": True,
            }), ""

        if sub == "branch":
            snap_name = args[1]
            branch_name = args[args.index("--as") + 1]
            target_worker = args[args.index("--on") + 1]
            self.branch_arm_seq += 1
            if self.fail_branch_timeout:
                raise sp.TimeoutExpired(
                    cmd=["/opt/private/bin/warmbranch", "branch"],
                    timeout=timeout_s,
                    output="10.20.30.40 mch_leak_timeout",
                    stderr="secret-host.internal 550e8400-e29b-41d4-a716-446655440000",
                )
            if self.fail_branch_with_wal_op:
                self.incomplete_ops.append({
                    "op_id": "op-branch-1",
                    "kind": "branch",
                    "target_name": branch_name,
                    "state": "MACHINE_CREATED",
                    "resources": {
                        "machine_ids": ["mch_orphan_99"],
                        "point_ids": [],
                        "disk_ids": ["dsk_orphan_1", "dsk_orphan_2"],
                        "network_ids": [],
                        "source_to_restore": None,
                    },
                    "error": None,
                    "updated_at_ms": 1_700_000_000_500,
                })
                self.vx_machines["mch_orphan_99"] = {
                    "id": "mch_orphan_99",
                    "on": target_worker,
                    "phase": self.vx_phase_value,
                    "wanted": self.vx_phase_value,
                }
                return (
                    1,
                    "",
                    "ERROR host.example.com 192.168.1.99 /home/secret/db "
                    "550e8400-e29b-41d4-a716-446655440000",
                )

            if self.inject_unrelated_op_on_branch:
                self.incomplete_ops.append({
                    "op_id": "op-unrelated-7",
                    "kind": "branch",
                    "target_name": "foreign-branch",
                    "state": "DISK_ALLOCATED",
                    "resources": {
                        "machine_ids": [],
                        "point_ids": [],
                        "disk_ids": ["dsk_foreign_1"],
                        "network_ids": [],
                        "source_to_restore": None,
                    },
                    "error": None,
                    "updated_at_ms": 1_700_000_000_600,
                })

            self.next_seq += 1
            child_mid = self.src_mid if self.reuse_source_mid else f"mch_br{self.next_seq:04d}"
            attested_mid = "mch_wrong_attested" if self.whois_mismatch else child_mid
            child_port = self.next_port
            self.next_port += 1
            child_pm = "2026-12-20 10:05:00+00" if self.restart_postmaster else self.src_pm
            is_opp = target_worker != self.source_worker
            # Advance clock extra for opposite arms so same vs opposite differ cleanly.
            self._clock_ns += (350_000_000 if is_opp else 120_000_000) + self.branch_arm_seq * 1_000_000

            rec = {
                "name": branch_name,
                "source_name": self.src_name,
                "snapshot_name": snap_name,
                "machine_id": child_mid,
                "network_id": "net_src01",
                "boot_disk_id": f"dsk_bboot_{self.next_seq:04d}",
                "data_disk_id": f"dsk_bdata_{self.next_seq:04d}",
                "proxy_port": child_port,
                "state": "PUBLISHED",
                "postmaster_start_time": child_pm,
                "resident_buffers_target": self.src_buffers,
                "created_at_ms": 1_700_000_000_000 + self.next_seq,
            }
            actual_vx_worker = (
                self.source_worker
                if (self.lie_vx_worker_for_opposite and is_opp)
                else target_worker
            )
            self.branches[branch_name] = {
                "record": rec,
                "attested_mid": attested_mid,
                "worker": actual_vx_worker,
                "is_opp": is_opp,
            }
            self.created_branches.append(branch_name)
            self.max_concurrent_children = max(self.max_concurrent_children, len(self.branches))
            self.balances[child_port] = self.balances[self.src_port]
            vx_entry: dict = {
                "id": child_mid,
                "on": actual_vx_worker,
                "phase": self.vx_phase_value,
                "wanted": self.vx_phase_value,
            }
            if self.mark_child_moving_in_vx:
                vx_entry["moving"] = "worker-1"
            self.vx_machines[child_mid] = vx_entry

            return 0, json.dumps({
                "branch": rec,
                "source_worker": self.source_worker,
                "branch_worker": target_worker,
                "pin_wait_ms": 420 if is_opp else 0,
                "copy_to_sql_ms": 1100 if is_opp else 650,
                "after_sql_ms": 120,
                "implicit_snapshot_ms": 0,
                "disk_copy_ms": 190,
                "machine_create_ms": 820 if is_opp else 410,
                "verify_ms": 110,
                "total_ms": 1650 if is_opp else 780,
                "attested_machine_id": attested_mid,
                "postmaster_preserved": True,
                "writable": True,
                "terminated_stale_backends": 0,
                "hooks_seen": ["HOOK_AFTER_START_FROM_POINT"],
            }), ""

        if sub == "rm":
            name = args[1]
            self.rm_calls.append(name)
            if name in self.branches:
                br = self.branches.pop(name)
                mid = br["record"]["machine_id"]
                if mid != self.src_mid:
                    self.vx_machines.pop(mid, None)
                self.balances.pop(br["record"]["proxy_port"], None)
                return 0, f"removed branch {name}", ""
            if name in self.snapshots:
                if any(b["record"]["snapshot_name"] == name for b in self.branches.values()):
                    return 1, "", "snapshot has dependent branches"
                self.snapshots.pop(name)
                return 0, f"removed snapshot {name}", ""
            return 1, "", "not found"

        if sub == "reconcile":
            self.reconcile_calls += 1
            cleaned_m: list[str] = []
            for op in self.incomplete_ops:
                for mid in op["resources"]["machine_ids"]:
                    if mid != self.src_mid and mid in self.vx_machines:
                        self.vx_machines.pop(mid)
                        cleaned_m.append(mid)
            count = len(self.incomplete_ops)
            self.incomplete_ops.clear()
            return 0, json.dumps({
                "incomplete_ops_found": count,
                "dry_run": False,
                "cleaned_machines": cleaned_m,
                "cleaned_points": [],
                "cleaned_disks": [],
                "cleaned_networks": [],
                "restored_sources": [],
            }), ""

        return 1, "", "unsupported subcommand"

    def _handle_vx(self, args: list[str]) -> tuple[int, str, str]:
        if args == ["node", "list", "--json"]:
            return 0, json.dumps({"members": [
                {"name": w, "disk": str(80 << 30), "diskUsed": str(17 << 30), "poolFree": "65536"}
                for w in cross_perf.WORKERS
            ]}), ""
        if args == ["point", "list", "--json"]:
            return 0, json.dumps({"points": [
                {"id": s["point_id"], "of": self.src_mid, "ready": True,
                 "pinned": {"workers": 2, "on": list(cross_perf.WORKERS)}}
                for s in self.snapshots.values()
            ]}), ""
        if args == ["machine", "list", "--json"]:
            items = list(self.vx_machines.values())
            payload: object = {"machines": items} if self.vx_as_object else items
            return 0, json.dumps(payload), ""
        return 1, "", "unsupported vx command"

    def _handle_psql(self, args: list[str]) -> tuple[int, str, str]:
        port = int(args[args.index("-p") + 1])
        sql = args[args.index("-c") + 1]
        if "json_build_object('has_accounts'" in sql:
            return 0, json.dumps({
                "has_accounts": True,
                "has_branches": True,
                "has_buffercache": True,
                "branches_count": 15,
                "accounts_count": 1_500_000,
                "indexed_aid": True,
                "working_pages": self.working_pages,
                "min_aid": 1,
                "max_aid": 1_500_000,
                "aid1_balance": self.balances[port],
                "postmaster_start_time": self.src_sql_pm,
                "in_recovery": False,
            }), ""
        if sql.startswith("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)"):
            is_opp = any(
                b["record"]["proxy_port"] == port and b["is_opp"] for b in self.branches.values()
            )
            pg_ms = 510.25 if is_opp else 470.50
            self._clock_ns += int((pg_ms + 35.0) * 1_000_000)
            return 0, _explain_json(exec_ms=pg_ms, shared_hit=24500, shared_read=0), ""
        if "pg_postmaster_start_time" in sql:
            pm = self.src_sql_pm
            if port != self.src_port and self.restart_postmaster:
                pm = "2026-12-20 10:05:00+00"
            return 0, json.dumps({
                "postmaster_start_time": pm,
                "in_recovery": False,
            }), ""
        if sql.startswith("UPDATE pgbench_accounts SET abalance = "):
            val = int(sql.split("=")[1].split("WHERE")[0].strip())
            self.balances[port] = val
            if self.leak_write_to_source:
                self.balances[self.src_port] = val
            return 0, "", ""
        if sql == "SELECT abalance FROM pgbench_accounts WHERE aid = 1;":
            if port != self.src_port and self.corrupt_child_readback:
                return 0, "99999999", ""
            return 0, str(self.balances[port]), ""
        return 1, "", "unexpected sql"

    def _handle_ssh(self, args: list[str]) -> tuple[int, str, str]:
        if self.fail_ssh_with_diagnostics:
            return (
                255,
                "",
                "ssh: connect to host alias-worker-zero (198.51.100.7) port 22: "
                "Permission denied (/home/private/.ssh/id_ed25519)",
            )
        sep = args.index("--")
        alias = args[sep + 1]
        remote_cmd = args[sep + 2]
        if remote_cmd != "cat /proc/meminfo":
            return 1, "", "unexpected remote command"
        worker = "worker-0" if alias == "alias-worker-zero" else "worker-1"
        avail = self.base_avail[worker]
        # Reflect active child branch memory consumption on whichever worker runs it.
        if self.branches:
            child = next(iter(self.branches.values()))
            if child["worker"] == worker:
                avail -= 262_144
            elif self.negative_other_delta:
                avail += 16_384  # Higher MemAvailable -> negative used_kib delta.
        return 0, _meminfo_text(self.worker_totals[worker], avail), ""


def _build_valid_report(
    pairs: int = 6, *, source_worker: str = "worker-0", negative_other_delta: bool = False
) -> dict:
    cluster = FakeCluster(
        source_worker=source_worker, negative_other_delta=negative_other_delta
    )
    with tempfile.TemporaryDirectory() as tmp:
        out_path = Path(tmp) / "report.json"
        runner = cross_perf.CrossPerfRunner(
            "/opt/private/bin/warmbranch",
            out_path,
            pairs,
            env=cluster.base_env(),
            exec_proc=cluster.exec_proc,
            clock_ns=cluster.clock_ns,
            run_tag="testrun",
        )
        return runner.run()


class CrossPerfPositiveTests(unittest.TestCase):
    def test_six_pair_synthetic_run_and_offline_cli_verify(self) -> None:
        cluster = FakeCluster(
            source_worker="worker-0",
            vx_as_object=False,
            vx_phase_value="PHASE_RUNNING",
            negative_other_delta=True,
        )
        with tempfile.TemporaryDirectory() as tmp:
            out_path = Path(tmp) / "nested" / "cross_perf.json"
            runner = cross_perf.CrossPerfRunner(
                "/opt/private/bin/warmbranch",
                out_path,
                6,
                env=cluster.base_env(),
                exec_proc=cluster.exec_proc,
                clock_ns=cluster.clock_ns,
                run_tag="pos6",
            )
            report = runner.run()

            self.assertTrue(report["complete"])
            self.assertIsNone(report["incomplete_reason"])
            self.assertEqual(report["requested_pairs"], 6)
            self.assertEqual(report["completed_pairs"], 6)
            self.assertEqual(len(cluster.created_snapshots), 6)
            self.assertEqual(len(set(cluster.created_snapshots)), 6)
            self.assertEqual(len(cluster.created_branches), 12)
            self.assertEqual(len(set(cluster.created_branches)), 12)
            self.assertEqual(cluster.max_concurrent_children, 1)
            self.assertEqual(cluster.reconcile_calls, 0)
            self.assertEqual(len(cluster.snapshots), 0)
            self.assertEqual(len(cluster.branches), 0)

            orders = [p["order"] for p in report["pairs"]]
            self.assertEqual(
                orders,
                [
                    "same_first",
                    "opposite_first",
                    "same_first",
                    "opposite_first",
                    "same_first",
                    "opposite_first",
                ],
            )
            # Negative delta preserved without clamping on idle worker.
            other_deltas = [
                arm["memory_kib"]["worker-1" if arm["child_worker"] == "worker-0" else "worker-0"][
                    "delta_used_kib"
                ]
                for p in report["pairs"]
                for arm in p["arms"]
            ]
            self.assertTrue(all(d < 0 for d in other_deltas))

            # Ensure no secrets, aliases, paths, or IDs appear anywhere in saved JSON.
            raw = out_path.read_text(encoding="utf-8")
            for forbidden in (
                "alias-worker-zero",
                "alias-worker-one",
                "super-secret-pg-password-999",
                "secret-virtax-token-abc",
                "/private/lab",
                "/opt/private",
                "mch_",
                "pt_",
                "dsk_",
                "net_",
                "pos6",
            ):
                self.assertNotIn(forbidden, raw)

            # Check env hygiene for subprocess invocations.
            for argv, env in cluster.calls:
                if argv[0] == "ssh":
                    self.assertNotIn("PGPASSWORD", env)
                    self.assertNotIn("VIRTAX_API_KEY", env)
                if argv[0] == "/opt/private/bin/vx":
                    self.assertNotIn("PGPASSWORD", env)
                if argv[0] == "/opt/private/bin/psql":
                    self.assertNotIn("super-secret-pg-password-999", " ".join(argv))

            # Verify via CLI --verify PATH.
            buf_out = io.StringIO()
            buf_err = io.StringIO()
            with redirect_stdout(buf_out), redirect_stderr(buf_err):
                rc = cross_perf.main(["--verify", str(out_path)])
            self.assertEqual(rc, 0)
            self.assertIn("PASS: pairs=6", buf_out.getvalue())
            self.assertEqual(buf_err.getvalue(), "")

    def test_source_on_worker_1_and_vx_object_shape(self) -> None:
        cluster = FakeCluster(
            source_worker="worker-1",
            vx_as_object=True,
            vx_phase_value=1,
        )
        with tempfile.TemporaryDirectory() as tmp:
            out_path = Path(tmp) / "w1.json"
            runner = cross_perf.CrossPerfRunner(
                "/opt/private/bin/warmbranch",
                out_path,
                2,
                env=cluster.base_env(),
                exec_proc=cluster.exec_proc,
                clock_ns=cluster.clock_ns,
                run_tag="w1",
            )
            report = runner.run()
            self.assertEqual(report["topology"]["source_worker"], "worker-1")
            self.assertEqual(report["topology"]["opposite_worker"], "worker-0")
            verified = cross_perf.verify_file(out_path)
            self.assertEqual(verified["source_worker"], "worker-1")
            self.assertEqual(verified["opposite_worker"], "worker-0")


class CrossPerfVerifierCorruptionTests(unittest.TestCase):
    def setUp(self) -> None:
        self.base = _build_valid_report(pairs=6, source_worker="worker-0")

    def _assert_rejected(self, mutated: dict, label: str) -> None:
        with self.assertRaises(cross_perf.VerificationError, msg=f"should reject {label}"):
            cross_perf.verify_report(mutated)

    def test_positive_baseline_passes(self) -> None:
        summary = cross_perf.verify_report(copy.deepcopy(self.base))
        self.assertEqual(summary["pairs"], 6)

    def test_incomplete_corruption_rejected(self) -> None:
        cases = []

        d = copy.deepcopy(self.base)
        d["complete"] = False
        cases.append(("complete_false", d))

        d = copy.deepcopy(self.base)
        d["incomplete_reason"] = "branch_failed"
        cases.append(("incomplete_reason_set", d))

        d = copy.deepcopy(self.base)
        d["completed_pairs"] = 5
        cases.append(("completed_pairs_mismatch", d))

        d = copy.deepcopy(self.base)
        d["pairs"].pop()
        cases.append(("truncated_pairs", d))

        d = copy.deepcopy(self.base)
        d["pairs"] = d["pairs"][:3]
        d["requested_pairs"] = 3
        d["completed_pairs"] = 3
        d["summary"] = cross_perf.compute_summary(d["pairs"])
        cases.append(("odd_pairs", d))

        for field in (
            "journal_primary_only",
            "primary_unchanged",
            "vx_single_running_primary",
        ):
            d = copy.deepcopy(self.base)
            d["post_run"][field] = False
            cases.append((f"post_run_{field}", d))

        d = copy.deepcopy(self.base)
        d["post_run"]["cleanup_errors_count"] = 1
        cases.append(("cleanup_errors_nonzero", d))

        d = copy.deepcopy(self.base)
        d["pairs"][0]["arms"][0]["post_remove_verified"] = False
        cases.append(("post_remove_verified_false", d))

        for label, doc in cases:
            with self.subTest(label=label):
                self._assert_rejected(doc, label)

    def test_placement_corruption_rejected(self) -> None:
        cases = []

        d = copy.deepcopy(self.base)
        d["pairs"][0]["arms"][0]["child_worker"] = "worker-1"  # same arm on opposite worker
        cases.append(("same_on_opposite", d))

        d = copy.deepcopy(self.base)
        d["pairs"][0]["arms"][1]["child_worker"] = "worker-0"  # opposite arm on source worker
        cases.append(("opposite_on_source", d))

        d = copy.deepcopy(self.base)
        d["pairs"][0]["arms"][0]["distinct_workers"] = 2
        cases.append(("same_distinct_2", d))

        d = copy.deepcopy(self.base)
        d["pairs"][0]["arms"][1]["distinct_workers"] = 1
        cases.append(("opposite_distinct_1", d))

        d = copy.deepcopy(self.base)
        d["pairs"][0]["arms"][1]["placement_verified"] = False
        cases.append(("placement_verified_false", d))

        d = copy.deepcopy(self.base)
        d["pairs"][0]["arms"][1]["source_running"] = False
        cases.append(("source_not_running", d))

        d = copy.deepcopy(self.base)
        d["pairs"][0]["arms"][1]["child_running"] = False
        cases.append(("child_not_running", d))

        d = copy.deepcopy(self.base)
        d["pairs"][0]["arms"][1]["cluster_running_machines"] = 3
        cases.append(("extra_running_machine", d))

        d = copy.deepcopy(self.base)
        d["pairs"][0]["arms"][1]["requested_worker"] = "worker-0"
        cases.append(("requested_worker_wrong", d))

        d = copy.deepcopy(self.base)
        d["topology"]["opposite_worker"] = "worker-0"
        cases.append(("same_topology_workers", d))

        for label, doc in cases:
            with self.subTest(label=label):
                self._assert_rejected(doc, label)

    def test_order_corruption_rejected(self) -> None:
        cases = []

        # Swap pair 1 and pair 2 orders.
        d = copy.deepcopy(self.base)
        d["pairs"][0]["order"] = "opposite_first"
        d["pairs"][1]["order"] = "same_first"
        cases.append(("swapped_pair_order_labels", d))

        # Swap arm order inside pair 1 (still labeled same_first).
        d = copy.deepcopy(self.base)
        a0, a1 = d["pairs"][0]["arms"]
        a0["arm_index"], a1["arm_index"] = 1, 0
        d["pairs"][0]["arms"] = [a1, a0]
        cases.append(("swapped_arm_order", d))

        # Duplicate placement within a pair.
        d = copy.deepcopy(self.base)
        d["pairs"][0]["arms"][1] = copy.deepcopy(d["pairs"][0]["arms"][0])
        d["pairs"][0]["arms"][1]["arm_index"] = 1
        d["pairs"][0]["arms"][1]["isolation"]["write_marker"] = 999001
        cases.append(("duplicate_placement_in_pair", d))

        # Non-sequential pair numbers.
        d = copy.deepcopy(self.base)
        d["pairs"][0]["pair"], d["pairs"][1]["pair"] = 2, 1
        cases.append(("non_sequential_pair_numbers", d))

        # Reused Point sequence across pairs.
        d = copy.deepcopy(self.base)
        d["pairs"][1]["snapshot"]["fresh_point_seq"] = 1
        cases.append(("reused_point_seq", d))

        for label, doc in cases:
            with self.subTest(label=label):
                self._assert_rejected(doc, label)

    def test_identity_postmaster_isolation_corruption_rejected(self) -> None:
        cases = []

        for field in (
            "machine_ids_distinct",
            "whois_verified",
            "postmaster_preserved",
            "writable",
        ):
            d = copy.deepcopy(self.base)
            d["pairs"][0]["arms"][0][field] = False
            cases.append((field, d))

        d = copy.deepcopy(self.base)
        d["pairs"][0]["snapshot"]["postmaster_matches_source"] = False
        cases.append(("snapshot_postmaster_mismatch", d))

        d = copy.deepcopy(self.base)
        d["pairs"][0]["snapshot"]["pinned"] = False
        cases.append(("snapshot_unpinned", d))

        d = copy.deepcopy(self.base)
        d["pairs"][0]["arms"][0]["isolation"]["child_readback_matched"] = False
        cases.append(("child_readback_false", d))

        d = copy.deepcopy(self.base)
        d["pairs"][0]["arms"][0]["isolation"]["source_unchanged"] = False
        cases.append(("source_changed", d))

        d = copy.deepcopy(self.base)
        marker0 = d["pairs"][0]["arms"][0]["isolation"]["write_marker"]
        d["pairs"][1]["arms"][0]["isolation"]["write_marker"] = marker0
        cases.append(("duplicate_write_marker", d))

        d = copy.deepcopy(self.base)
        d["pairs"][0]["arms"][0]["first_sql"]["plan_verified"] = False
        cases.append(("plan_unverified", d))

        d = copy.deepcopy(self.base)
        d["pairs"][0]["arms"][0]["resident_buffers_target"] = 100
        cases.append(("buffers_not_prewarmed", d))

        for label, doc in cases:
            with self.subTest(label=label):
                self._assert_rejected(doc, label)

    def test_timing_memory_summary_and_privacy_corruption_rejected(self) -> None:
        cases = []

        d = copy.deepcopy(self.base)
        d["pairs"][0]["arms"][0]["branch_wall_ms"] = 0
        cases.append(("zero_branch_wall_ms", d))

        d = copy.deepcopy(self.base)
        d["pairs"][0]["arms"][0]["first_sql"]["wall_ms"] = -1.0
        cases.append(("negative_first_sql_wall", d))

        d = copy.deepcopy(self.base)
        d["pairs"][0]["arms"][0]["branch_timings_ms"]["pin_wait_ms"] = True
        cases.append(("bool_as_int", d))

        d = copy.deepcopy(self.base)
        d["pairs"][0]["arms"][0]["memory_kib"]["worker-0"]["before"]["used_kib"] += 1
        cases.append(("bad_used_kib_math", d))

        d = copy.deepcopy(self.base)
        d["pairs"][0]["arms"][0]["memory_kib"]["worker-0"]["delta_used_kib"] += 1
        cases.append(("bad_delta_used_kib", d))

        d = copy.deepcopy(self.base)
        d["pairs"][0]["arms"][0]["memory_kib"]["worker-0"]["alive"]["mem_total_kib"] += 1024
        d["pairs"][0]["arms"][0]["memory_kib"]["worker-0"]["alive"]["used_kib"] += 1024
        d["pairs"][0]["arms"][0]["memory_kib"]["worker-0"]["delta_used_kib"] += 1024
        cases.append(("mem_total_changed_mid_arm", d))

        d = copy.deepcopy(self.base)
        del d["pairs"][0]["arms"][0]["memory_kib"]["worker-1"]
        cases.append(("missing_worker_memory", d))

        d = copy.deepcopy(self.base)
        d["summary"]["same"]["branch_wall_ms"]["median"] += 10.0
        cases.append(("tampered_summary_median", d))

        # Privacy / leakage injections.
        d = copy.deepcopy(self.base)
        d["extra_host"] = "worker0.internal"
        cases.append(("extra_key_hostname", d))

        d = copy.deepcopy(self.base)
        d["timing_scope"]["clock"] = "550e8400-e29b-41d4-a716-446655440000"
        cases.append(("uuid_leak", d))

        d = copy.deepcopy(self.base)
        d["timing_scope"]["clock"] = "192.0.2.10"
        cases.append(("ipv4_leak", d))

        d = copy.deepcopy(self.base)
        d["timing_scope"]["clock"] = "/home/private/state.db"
        cases.append(("path_leak", d))

        d = copy.deepcopy(self.base)
        d["timing_scope"]["clock"] = "mch_123456"
        cases.append(("machine_id_leak", d))

        for label, doc in cases:
            with self.subTest(label=label):
                self._assert_rejected(doc, label)

    def test_nonfinite_json_rejected_by_verify_file(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            bad = Path(tmp) / "nan.json"
            bad.write_text('{"schema_version": 1, "x": NaN}\n', encoding="utf-8")
            with self.assertRaises(cross_perf.VerificationError):
                cross_perf.verify_file(bad)

            buf_out = io.StringIO()
            buf_err = io.StringIO()
            with redirect_stdout(buf_out), redirect_stderr(buf_err):
                rc = cross_perf.main(["--verify", str(bad)])
            self.assertEqual(rc, 1)
            self.assertIn("FAIL:", buf_err.getvalue())


class CrossPerfRunnerFailureAndCleanupTests(unittest.TestCase):
    def test_refuses_to_overwrite_existing_output(self) -> None:
        cluster = FakeCluster()
        with tempfile.TemporaryDirectory() as tmp:
            out_path = Path(tmp) / "existing.json"
            out_path.write_text("sentinel-preserve\n", encoding="utf-8")
            runner = cross_perf.CrossPerfRunner(
                "/opt/private/bin/warmbranch",
                out_path,
                2,
                env=cluster.base_env(),
                exec_proc=cluster.exec_proc,
                clock_ns=cluster.clock_ns,
            )
            with self.assertRaises(cross_perf.CrossPerfError) as ctx:
                runner.run()
            self.assertEqual(ctx.exception.code, "output_exists")
            self.assertEqual(out_path.read_text(encoding="utf-8"), "sentinel-preserve\n")
            self.assertEqual(len(cluster.calls), 0)

    def test_rejects_invalid_pairs_and_env(self) -> None:
        cluster = FakeCluster()
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "r.json"
            for bad_pairs in (0, 1, 3, -2, True):
                with self.assertRaises(cross_perf.CrossPerfError):
                    cross_perf.CrossPerfRunner(
                        "/opt/private/bin/warmbranch",
                        out,
                        bad_pairs,  # type: ignore[arg-type]
                        env=cluster.base_env(),
                    )

            bad_env = cluster.base_env()
            bad_env["WB_WORKER_0"] = "-oProxyCommand=bad"
            with self.assertRaises(cross_perf.CrossPerfError):
                cross_perf.CrossPerfRunner("/opt/private/bin/warmbranch", out, 2, env=bad_env)

            dup_env = cluster.base_env()
            dup_env["WB_WORKER_1"] = dup_env["WB_WORKER_0"]
            with self.assertRaises(cross_perf.CrossPerfError):
                cross_perf.CrossPerfRunner("/opt/private/bin/warmbranch", out, 2, env=dup_env)

            no_pw = cluster.base_env()
            no_pw.pop("PGPASSWORD")
            with self.assertRaises(cross_perf.CrossPerfError):
                cross_perf.CrossPerfRunner("/opt/private/bin/warmbranch", out, 2, env=no_pw)

    def test_detects_vx_placement_lie_and_cleans_up_own_resources(self) -> None:
        cluster = FakeCluster(source_worker="worker-0")
        cluster.lie_vx_worker_for_opposite = True
        with tempfile.TemporaryDirectory() as tmp:
            out_path = Path(tmp) / "lie.json"
            runner = cross_perf.CrossPerfRunner(
                "/opt/private/bin/warmbranch",
                out_path,
                2,
                env=cluster.base_env(),
                exec_proc=cluster.exec_proc,
                clock_ns=cluster.clock_ns,
                run_tag="lie",
            )
            with self.assertRaises(cross_perf.CrossPerfError) as ctx:
                runner.run()
            self.assertEqual(ctx.exception.code, "vx_placement_mismatch")
            self.assertEqual(len(cluster.branches), 0)
            self.assertEqual(len(cluster.snapshots), 0)
            self.assertEqual(list(cluster.vx_machines.keys()), [cluster.src_mid])
            saved = json.loads(out_path.read_text(encoding="utf-8"))
            self.assertFalse(saved["complete"])
            self.assertEqual(saved["incomplete_reason"], "vx_placement_mismatch")
            self.assertTrue(saved["post_run"]["journal_primary_only"])
            self.assertTrue(saved["post_run"]["primary_unchanged"])

    def test_detects_moving_whois_postmaster_and_isolation_failures(self) -> None:
        scenarios = [
            ("mark_child_moving_in_vx", "vx_not_running"),
            ("whois_mismatch", "branch_identity_mismatch"),
            ("reuse_source_mid", "branch_identity_mismatch"),
            ("restart_postmaster", "branch_identity_mismatch"),
            ("leak_write_to_source", "source_isolation_failed"),
            ("corrupt_child_readback", "child_readback_mismatch"),
        ]
        for attr, expected_code in scenarios:
            with self.subTest(scenario=attr):
                cluster = FakeCluster()
                setattr(cluster, attr, True)
                with tempfile.TemporaryDirectory() as tmp:
                    out_path = Path(tmp) / f"{attr}.json"
                    runner = cross_perf.CrossPerfRunner(
                        "/opt/private/bin/warmbranch",
                        out_path,
                        2,
                        env=cluster.base_env(),
                        exec_proc=cluster.exec_proc,
                        clock_ns=cluster.clock_ns,
                        run_tag="fail",
                    )
                    with self.assertRaises(cross_perf.CrossPerfError) as ctx:
                        runner.run()
                    self.assertEqual(ctx.exception.code, expected_code)
                    self.assertEqual(len(cluster.branches), 0)
                    self.assertEqual(len(cluster.snapshots), 0)
                    self.assertEqual(list(cluster.vx_machines.keys()), [cluster.src_mid])
                    self.assertNotIn(cluster.src_name, cluster.rm_calls)

    def test_timeout_and_failure_do_not_leak_subprocess_diagnostics(self) -> None:
        for mode in ("timeout", "wal_fail", "ssh_fail"):
            with self.subTest(mode=mode):
                cluster = FakeCluster()
                if mode == "timeout":
                    cluster.fail_branch_timeout = True
                elif mode == "wal_fail":
                    cluster.fail_branch_with_wal_op = True
                else:
                    cluster.fail_ssh_with_diagnostics = True

                with tempfile.TemporaryDirectory() as tmp:
                    out_path = Path(tmp) / f"{mode}.json"
                    runner = cross_perf.CrossPerfRunner(
                        "/opt/private/bin/warmbranch",
                        out_path,
                        2,
                        env=cluster.base_env(),
                        exec_proc=cluster.exec_proc,
                        clock_ns=cluster.clock_ns,
                        run_tag="diag",
                    )
                    with self.assertRaises(cross_perf.CrossPerfError) as ctx:
                        runner.run()

                    msg = str(ctx.exception)
                    report_text = out_path.read_text(encoding="utf-8") if out_path.exists() else ""
                    combined = msg + "\n" + report_text
                    for sensitive in (
                        "10.20.30.40",
                        "192.168.1.99",
                        "198.51.100.7",
                        "550e8400-e29b-41d4-a716-446655440000",
                        "secret-host.internal",
                        "host.example.com",
                        "alias-worker-zero",
                        "/home/secret",
                        "/home/private",
                        "mch_leak_timeout",
                    ):
                        self.assertNotIn(sensitive, combined)

                    if mode == "wal_fail":
                        self.assertEqual(cluster.reconcile_calls, 1)
                        self.assertEqual(len(cluster.incomplete_ops), 0)
                        self.assertEqual(len(cluster.snapshots), 0)
                        self.assertEqual(list(cluster.vx_machines.keys()), [cluster.src_mid])

    def test_refuses_global_reconcile_when_unrelated_op_present(self) -> None:
        cluster = FakeCluster()
        cluster.inject_unrelated_op_on_branch = True
        cluster.corrupt_child_readback = True
        with tempfile.TemporaryDirectory() as tmp:
            out_path = Path(tmp) / "unrelated.json"
            runner = cross_perf.CrossPerfRunner(
                "/opt/private/bin/warmbranch",
                out_path,
                2,
                env=cluster.base_env(),
                exec_proc=cluster.exec_proc,
                clock_ns=cluster.clock_ns,
                run_tag="ownonly",
            )
            with self.assertRaises(cross_perf.CrossPerfError) as ctx:
                runner.run()
            self.assertEqual(ctx.exception.code, "child_readback_mismatch")

            # Must NEVER invoke reconcile when an unrelated pending op exists.
            self.assertEqual(cluster.reconcile_calls, 0)
            # Own live branch and snapshot still removed; primary and foreign op untouched.
            self.assertEqual(len(cluster.branches), 0)
            self.assertEqual(len(cluster.snapshots), 0)
            self.assertEqual(len(cluster.incomplete_ops), 1)
            self.assertEqual(cluster.incomplete_ops[0]["target_name"], "foreign-branch")
            self.assertEqual(len(cluster.rm_calls), 2)
            self.assertNotIn(cluster.src_name, cluster.rm_calls)
            saved = json.loads(out_path.read_text(encoding="utf-8"))
            self.assertFalse(saved["complete"])
            self.assertEqual(saved["incomplete_reason"], "child_readback_mismatch")
            self.assertFalse(saved["post_run"]["journal_primary_only"])
            self.assertGreater(saved["post_run"]["cleanup_errors_count"], 0)


class CrossPerfParserAndCliTests(unittest.TestCase):
    def test_parse_vx_machines_variants(self) -> None:
        parsed_list = cross_perf.parse_vx_machines(json.dumps([
            {"id": "m1", "on": "worker-0", "phase": "running"},
            {"id": "m2", "on": "worker-1", "phase": 1, "wanted": 1},
            {"id": "m3", "on": "worker-1", "phase": "PHASE_RUNNING", "moving": "worker-0"},
            {"id": "m4", "on": "worker-0", "phase": "PHASE_STOPPED"},
        ]))
        self.assertTrue(parsed_list["m1"]["running"])
        self.assertTrue(parsed_list["m2"]["running"])
        self.assertFalse(parsed_list["m3"]["running"])
        self.assertFalse(parsed_list["m4"]["running"])

        parsed_obj = cross_perf.parse_vx_machines(json.dumps({
            "machines": [{"id": "m1", "on": "worker-0", "phase": "PHASE_RUNNING"}]
        }))
        self.assertTrue(parsed_obj["m1"]["running"])

        with self.assertRaises(cross_perf.CrossPerfError):
            cross_perf.parse_vx_machines(json.dumps([
                {"id": "m1", "on": "worker-0", "phase": "running"},
                {"id": "m1", "on": "worker-1", "phase": "running"},
            ]))

    def test_parse_meminfo_kib(self) -> None:
        sample = cross_perf.parse_meminfo_kib(_meminfo_text(1000, 400))
        self.assertEqual(sample, {"mem_total_kib": 1000, "mem_available_kib": 400, "used_kib": 600})
        for bad in (
            "MemTotal: 1000 kB\n",
            "MemTotal: 1000 MB\nMemAvailable: 500 kB\n",
            "MemTotal: 400 kB\nMemAvailable: 500 kB\n",
        ):
            with self.assertRaises(cross_perf.CrossPerfError):
                cross_perf.parse_meminfo_kib(bad)

    def test_parse_explain_validation(self) -> None:
        ok = cross_perf.parse_and_validate_explain_json(_explain_json(321.5, 19000, 0))
        self.assertEqual(ok["pg_execution_ms"], 321.5)
        self.assertEqual(ok["shared_hit"], 19000)
        self.assertEqual(ok["shared_read"], 0)
        self.assertTrue(ok["plan_verified"])

        wrong_loops = _explain_json().replace("5000", "100")
        with self.assertRaises(cross_perf.CrossPerfError):
            cross_perf.parse_and_validate_explain_json(wrong_loops)

    def test_cli_flag_validation(self) -> None:
        buf_err = io.StringIO()
        with redirect_stderr(buf_err):
            with self.assertRaises(SystemExit) as ctx:
                cross_perf.main(["--verify", "a.json", "--binary", "wb"])
            self.assertEqual(ctx.exception.code, 2)

        buf_err = io.StringIO()
        with redirect_stderr(buf_err):
            with self.assertRaises(SystemExit) as ctx:
                cross_perf.main(["--pairs", "6"])
            self.assertEqual(ctx.exception.code, 2)


if __name__ == "__main__":
    unittest.main()