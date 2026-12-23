"""Compare same-worker vs opposite-worker WarmBranch performance in balanced pairs.

Offline verification mode (`--verify PATH`) validates a saved JSON report without
subprocesses, network access, or cluster credentials. Live benchmark mode requires
a parent-supplied `warmbranch serve`, a dedicated prewarmed pgbench scale-15
primary in `WARMBRANCH_DB`, `PSQL`, `PGPASSWORD`, `vx` CLI environment, and two
worker SSH aliases in `WB_WORKER_0` (worker-0) and `WB_WORKER_1` (worker-1).
No hostnames, addresses, UUIDs, credentials, or private paths are written to the
public report.
"""
from __future__ import annotations

import argparse
import json
import math
import os
from pathlib import Path
import re
import statistics
import subprocess as sp
import sys
import time
from typing import Any, Callable, Mapping, Sequence

SCHEMA_VERSION = 2
EXPECTED_SCALE = 15
EXPECTED_ACCOUNTS = EXPECTED_SCALE * 100_000
WORKERS = ("worker-0", "worker-1")
PLACEMENTS = ("same", "opposite")
PAIR_ORDERS = ("same_first", "opposite_first")

TIMING_SCOPE = {
    "clock": "monotonic_ns",
    "replication_wait_ms": "after_snapshot_until_both_workers_resident_before_arms",
    "branch_wall_ms": "warmbranch_branch_cli_wall_ms",
    "first_sql_wall_ms": "psql_process_and_first_query_wall_ms",
    "memory_metric": "linux_proc_meminfo_memtotal_minus_memavailable_kib",
}

TIMEOUT_STATUS_S = 60
TIMEOUT_INSPECT_S = 60
TIMEOUT_SNAPSHOT_S = 300
TIMEOUT_BRANCH_S = 420
TIMEOUT_RM_S = 190
TIMEOUT_RECONCILE_S = 190
TIMEOUT_VX_S = 30
RESIDENCY_TIMEOUT_S = 120
# Conservative experiment policy, not a minimum required by Virtax.
MIN_LOCAL_FREE_BYTES = 32 * 1024**3
TIMEOUT_PSQL_S = 60
TIMEOUT_SSH_S = 20

PRIMARY_PROBE_SQL = (
    "SELECT json_build_object("
    "'has_accounts', to_regclass('pgbench_accounts') IS NOT NULL, "
    "'has_branches', to_regclass('pgbench_branches') IS NOT NULL, "
    "'has_buffercache', EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'pg_buffercache'), "
    "'branches_count', CASE WHEN to_regclass('pgbench_branches') IS NULL THEN 0 "
    "ELSE (SELECT count(*) FROM pgbench_branches) END, "
    "'accounts_count', CASE WHEN to_regclass('pgbench_accounts') IS NULL THEN 0 "
    "ELSE (SELECT count(*) FROM pgbench_accounts) END, "
    "'indexed_aid', EXISTS ("
    "SELECT 1 FROM pg_index i "
    "JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = i.indkey[0] "
    "WHERE i.indrelid = 'pgbench_accounts'::regclass "
    "AND i.indisprimary AND i.indisvalid AND i.indnkeyatts = 1 AND a.attname = 'aid'"
    "), "
    "'working_pages', CASE WHEN to_regclass('pgbench_accounts') IS NULL THEN 0 ELSE ("
    "pg_relation_size('pgbench_accounts') + "
    "(SELECT coalesce(sum(pg_relation_size(indexrelid)), 0)::bigint "
    "FROM pg_index WHERE indrelid = 'pgbench_accounts'::regclass)"
    ") / current_setting('block_size')::bigint END, "
    "'min_aid', CASE WHEN to_regclass('pgbench_accounts') IS NULL THEN NULL "
    "ELSE (SELECT min(aid) FROM pgbench_accounts) END, "
    "'max_aid', CASE WHEN to_regclass('pgbench_accounts') IS NULL THEN NULL "
    "ELSE (SELECT max(aid) FROM pgbench_accounts) END, "
    "'aid1_balance', CASE WHEN to_regclass('pgbench_accounts') IS NULL THEN NULL "
    "ELSE (SELECT abalance FROM pgbench_accounts WHERE aid = 1) END, "
    "'postmaster_start_time', pg_postmaster_start_time()::text, "
    "'in_recovery', pg_is_in_recovery()"
    ")::text;"
)

FIRST_LOOKUP_SQL = (
    "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) "
    "SELECT sum(abalance) FROM pgbench_accounts "
    f"WHERE aid IN (SELECT ((g * 2654435761) % {EXPECTED_ACCOUNTS}) + 1 "
    "FROM generate_series(1, 5000) AS g);"
)

POSTMASTER_SQL = (
    "SELECT json_build_object("
    "'postmaster_start_time', pg_postmaster_start_time()::text, "
    "'in_recovery', pg_is_in_recovery()"
    ")::text;"
)

_ALIAS_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
_REASON_RE = re.compile(r"^[a-z][a-z0-9_]{0,63}$")
_UUID_RE = re.compile(
    r"\b[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\b"
)
_IPV4_RE = re.compile(r"\b(?:\d{1,3}\.){3}\d{1,3}\b")
_IPV6_RE = re.compile(r"\b(?:[0-9a-fA-F]{1,4}:){2,7}[0-9a-fA-F]{1,4}\b|::1\b|fe80:", re.IGNORECASE)
_RESOURCE_ID_RE = re.compile(r"\b(?:mch|pt|dsk|net)_[A-Za-z0-9_-]+\b")
_SECRET_WORD_RE = re.compile(
    r"(?:password|secret|bearer|api_key|credential|ssh_alias|private_key)",
    re.IGNORECASE,
)
_DOMAIN_RE = re.compile(r"\b[A-Za-z0-9-]+\.[A-Za-z]{2,}\b")

_TOP_KEYS = frozenset({
    "schema_version",
    "complete",
    "incomplete_reason",
    "requested_pairs",
    "completed_pairs",
    "workload",
    "topology",
    "timing_scope",
    "pairs",
    "post_run",
    "summary",
})
_WORKLOAD_KEYS = frozenset({
    "scale",
    "accounts_count",
    "branches_count",
    "working_pages",
    "source_resident_buffers_target",
})
_TOPOLOGY_KEYS = frozenset({"workers", "source_worker", "opposite_worker"})
_TIMING_SCOPE_KEYS = frozenset(TIMING_SCOPE.keys())
_PAIR_KEYS = frozenset({"pair", "order", "snapshot", "arms"})
_SNAPSHOT_KEYS = frozenset({
    "fresh_point_seq",
    "resident_workers",
    "replication_wait_ms",
    "wall_ms",
    "prepare_ms",
    "checkpoint_ms",
    "capture_ms",
    "pin_ms",
    "total_ms",
    "pinned",
    "resident_buffers_target",
    "postmaster_matches_source",
})
_ARM_KEYS = frozenset({
    "arm_index",
    "placement",
    "requested_worker",
    "source_worker",
    "child_worker",
    "distinct_workers",
    "placement_verified",
    "source_running",
    "child_running",
    "cluster_running_machines",
    "machine_ids_distinct",
    "whois_verified",
    "postmaster_preserved",
    "writable",
    "resident_buffers_target",
    "terminated_stale_backends",
    "branch_wall_ms",
    "branch_timings_ms",
    "first_sql",
    "isolation",
    "memory_kib",
    "remove_wall_ms",
    "post_remove_verified",
})
_BRANCH_TIMING_KEYS = frozenset({
    "pin_wait_ms",
    "copy_to_sql_ms",
    "after_sql_ms",
    "disk_copy_ms",
    "machine_create_ms",
    "verify_ms",
    "total_ms",
})
_FIRST_SQL_KEYS = frozenset({
    "wall_ms",
    "pg_execution_ms",
    "shared_hit",
    "shared_read",
    "plan_verified",
})
_ISOLATION_KEYS = frozenset({
    "write_marker",
    "child_readback_matched",
    "source_unchanged",
})
_MEM_WORKER_KEYS = frozenset({"before", "alive", "delta_used_kib"})
_MEM_SAMPLE_KEYS = frozenset({"mem_total_kib", "mem_available_kib", "used_kib"})
_POST_RUN_KEYS = frozenset({
    "journal_primary_only",
    "primary_unchanged",
    "vx_single_running_primary",
    "cleanup_errors_count",
})
_SUMMARY_KEYS = frozenset({"same", "opposite", "paired_deltas", "by_order"})
_ARM_SUMMARY_KEYS = frozenset({
    "count",
    "branch_wall_ms",
    "first_sql_wall_ms",
    "first_sql_pg_execution_ms",
    "pin_wait_ms",
    "target_worker_delta_kib",
    "other_worker_delta_kib",
})
_STAT_KEYS = frozenset({"count", "min", "median", "p95", "max"})
_PAIRED_DELTA_KEYS = frozenset({
    "branch_wall_ms_diff",
    "branch_wall_ms_ratio",
    "first_sql_wall_ms_diff",
    "first_sql_wall_ms_ratio",
    "first_sql_pg_execution_ms_diff",
    "first_sql_pg_execution_ms_ratio",
})
_BY_ORDER_KEYS = frozenset({"same_first", "opposite_first"})
_ORDER_GROUP_KEYS = frozenset({
    "pair_count",
    "same_branch_wall_ms_median",
    "opposite_branch_wall_ms_median",
    "same_first_sql_wall_ms_median",
    "opposite_first_sql_wall_ms_median",
    "same_first_sql_pg_execution_ms_median",
    "opposite_first_sql_pg_execution_ms_median",
})


class CrossPerfError(RuntimeError):
    """Sanitized runtime failure carrying a fixed categorical error code."""

    def __init__(self, code: str, message: str) -> None:
        clean_code = code if _REASON_RE.match(code) else "runtime_error"
        super().__init__(message)
        self.code = clean_code


class VerificationError(ValueError):
    """Raised when an offline report fails structural, numeric, or privacy checks."""


def _is_exact_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _is_finite_number(value: Any) -> bool:
    return (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(value)
    )


def _require(condition: bool, message: str, *, code: str = "invariant_failed") -> None:
    if not condition:
        raise CrossPerfError(code, message)


def _vrequire(condition: bool, message: str) -> None:
    if not condition:
        raise VerificationError(message)


def _reject_nonfinite_constant(token: str) -> Any:
    raise VerificationError(f"non-finite JSON constant: {token}")


def validate_pairs(pairs: int) -> int:
    if not _is_exact_int(pairs) or pairs < 2 or pairs % 2 != 0:
        raise CrossPerfError("invalid_pairs", "pairs must be a positive even integer")
    return pairs


def order_for_pair(pair_index: int) -> str:
    return "same_first" if pair_index % 2 == 1 else "opposite_first"


def _check_worker_storage(doc: Any) -> None:
    """Shared pool allocation does not guarantee room for a local Point copy."""
    def count(value: Any) -> int:
        if isinstance(value, str) and re.fullmatch(r"[0-9]{1,20}", value):
            value = int(value)
        _require(_is_exact_int(value) and 0 <= value < 2**64,
                 "invalid worker storage counters", code="worker_storage_invalid")
        return value

    members = doc.get("members") if isinstance(doc, dict) else None
    if not isinstance(members, list):
        raise CrossPerfError("worker_storage_invalid", "no node list")
    seen = set()
    for item in members:
        _require(isinstance(item, dict), "bad member", code="worker_storage_invalid")
        node = item.get("node", item)
        _require(isinstance(node, dict), "bad node", code="worker_storage_invalid")
        worker = node.get("worker", node)
        if not isinstance(worker, dict) or not ("worker" in node or "memoryGiven" in worker
                                                or worker.get("name") in WORKERS):
            continue
        name = worker.get("name")
        _require(name in WORKERS and name not in seen,
                 "unexpected worker set", code="worker_storage_invalid")
        seen.add(name)
        # The protobuf Member owns the counters. vx flattens worker identity into it.
        _require(count(item.get("poolFree")) > 0,
                 "no shared pool allocation", code="worker_pool_empty")
        _require(count(item.get("disk")) - count(item.get("diskUsed")) >= MIN_LOCAL_FREE_BYTES,
                 "insufficient local disk reserve for this experiment", code="worker_disk_reserve")
    _require(seen == set(WORKERS), "workers missing", code="worker_storage_invalid")


def _point_state(doc: Any, point_id: str, source_id: str) -> str:
    """Return only a safe category. Never persist vendor free text or Point IDs."""
    points = doc.get("points") if isinstance(doc, dict) else doc
    _require(isinstance(points, list), "invalid Point inventory", code="point_inventory_invalid")
    matches = [p for p in points if isinstance(p, dict) and p.get("id") == point_id]
    _require(len(matches) == 1 and matches[0].get("of") == source_id,
             "Point identity mismatch", code="point_identity_mismatch")
    point = matches[0]
    pin = point.get("pinned")
    _require(point.get("ready") is True and not point.get("failed") and not point.get("doubtful")
             and isinstance(pin, dict), "Point is not ready and pinned", code="point_not_usable")
    workers, on, targets = pin.get("workers"), pin.get("on", []), pin.get("to", [])
    _require(_is_exact_int(workers) and workers == len(WORKERS)
             and isinstance(targets, list) and (not targets or _both_workers(targets))
             and isinstance(on, list) and all(w in WORKERS for w in on) and len(set(on)) == len(on),
             "Point target or replica mismatch", code="point_worker_mismatch")
    if len(on) == len(WORKERS):
        return "ready"
    waiting = pin.get("waiting")
    if isinstance(waiting, str):
        text = waiting.lower()
        if "own disk" in text and ("no room" in text or "short of" in text):
            return "disk_shortage"
    return "pending"


def _both_workers(names: list[Any]) -> bool:
    return len(names) == len(WORKERS) and all(w in names for w in WORKERS)


def placements_for_order(order: str) -> tuple[str, str]:
    if order == "same_first":
        return ("same", "opposite")
    if order == "opposite_first":
        return ("opposite", "same")
    raise CrossPerfError("invalid_order", "unknown pair order")


def validate_ssh_alias(alias: str | None, worker_name: str) -> str:
    if not isinstance(alias, str) or not _ALIAS_RE.match(alias):
        raise CrossPerfError(
            "invalid_ssh_alias",
            f"invalid SSH alias configuration for {worker_name}",
        )
    return alias


def is_running_phase(value: Any) -> bool:
    if isinstance(value, bool):
        return False
    if isinstance(value, int):
        return value == 1
    if isinstance(value, str):
        return value.strip().upper() in ("RUNNING", "PHASE_RUNNING")
    return False


def parse_vx_machines(raw_json: str) -> dict[str, dict[str, Any]]:
    """Parse `vx machine list --json` accepting either a list or `{'machines': [...]}`."""
    try:
        payload = json.loads(raw_json, parse_constant=_reject_nonfinite_constant)
    except (json.JSONDecodeError, VerificationError) as exc:
        raise CrossPerfError("vx_bad_json", "vx machine list returned invalid JSON") from exc

    if isinstance(payload, list):
        items = payload
    elif isinstance(payload, dict) and isinstance(payload.get("machines"), list):
        items = payload["machines"]
    else:
        raise CrossPerfError("vx_bad_shape", "vx machine list JSON has unexpected shape")

    machines: dict[str, dict[str, Any]] = {}
    for item in items:
        if not isinstance(item, dict):
            raise CrossPerfError("vx_bad_item", "vx machine list entry is not an object")
        mid = item.get("id")
        if not isinstance(mid, str) or not mid:
            raise CrossPerfError("vx_missing_id", "vx machine entry missing id")
        if mid in machines:
            raise CrossPerfError("vx_duplicate_id", "vx machine list contains duplicate machine id")
        worker = item.get("on")
        if worker is not None and not isinstance(worker, str):
            raise CrossPerfError("vx_bad_worker", "vx machine entry has non-string worker")
        in_transit = bool(item.get("moving")) or bool(item.get("arriving"))
        wanted = item.get("wanted")
        wanted_ok = wanted is None or is_running_phase(wanted)
        running = is_running_phase(item.get("phase")) and wanted_ok and not in_transit
        machines[mid] = {"worker": worker, "running": running}
    return machines


def parse_meminfo_kib(text: str) -> dict[str, int]:
    """Parse MemTotal and MemAvailable (KiB) from Linux `/proc/meminfo`."""
    found: dict[str, int] = {}
    for line in text.splitlines():
        for key in ("MemTotal:", "MemAvailable:"):
            if line.startswith(key):
                if key in found:
                    raise CrossPerfError("meminfo_duplicate", "duplicate meminfo counter")
                rest = line[len(key):].strip().split()
                if len(rest) != 2 or rest[1] != "kB" or not rest[0].isdigit():
                    raise CrossPerfError("meminfo_bad_line", "malformed meminfo counter")
                found[key] = int(rest[0])
    if "MemTotal:" not in found or "MemAvailable:" not in found:
        raise CrossPerfError("meminfo_missing", "missing MemTotal or MemAvailable counter")
    total = found["MemTotal:"]
    avail = found["MemAvailable:"]
    if total <= 0 or avail < 0 or avail > total:
        raise CrossPerfError("meminfo_range", "meminfo counters out of range")
    return {
        "mem_total_kib": total,
        "mem_available_kib": avail,
        "used_kib": total - avail,
    }


def parse_and_validate_explain_json(raw_json: str) -> dict[str, Any]:
    """Validate the 5,000-probe pgbench_accounts EXPLAIN JSON and return metrics."""
    try:
        payload = json.loads(raw_json, parse_constant=_reject_nonfinite_constant)
    except (json.JSONDecodeError, VerificationError) as exc:
        raise CrossPerfError("explain_bad_json", "EXPLAIN output is not valid JSON") from exc

    if not isinstance(payload, list) or not payload or not isinstance(payload[0], dict):
        raise CrossPerfError("explain_bad_shape", "EXPLAIN JSON array is empty or malformed")

    root = payload[0]
    exec_ms = root.get("Execution Time")
    if not _is_finite_number(exec_ms) or exec_ms <= 0:
        raise CrossPerfError("explain_bad_time", "EXPLAIN Execution Time is invalid")

    plan = root.get("Plan")
    if not isinstance(plan, dict):
        raise CrossPerfError("explain_missing_plan", "EXPLAIN Plan node missing")

    shared_hit = plan.get("Shared Hit Blocks")
    shared_read = plan.get("Shared Read Blocks")
    if not _is_exact_int(shared_hit) or shared_hit < 0:
        raise CrossPerfError("explain_bad_hit", "EXPLAIN Shared Hit Blocks invalid")
    if not _is_exact_int(shared_read) or shared_read < 0:
        raise CrossPerfError("explain_bad_read", "EXPLAIN Shared Read Blocks invalid")

    stack: list[dict[str, Any]] = [plan]
    scans = 0
    while stack:
        node = stack.pop()
        children = node.get("Plans")
        if isinstance(children, list):
            for child in children:
                if isinstance(child, dict):
                    stack.append(child)
        if node.get("Relation Name") != "pgbench_accounts":
            continue
        loops = node.get("Actual Loops")
        rows = node.get("Actual Rows")
        cond = node.get("Index Cond")
        if (
            node.get("Node Type") != "Index Scan"
            or not _is_finite_number(loops)
            or float(loops) != 5000.0
            or not _is_finite_number(rows)
            or float(rows) != 1.0
            or not isinstance(cond, str)
            or "aid" not in cond
        ):
            raise CrossPerfError(
                "explain_bad_plan",
                "EXPLAIN did not execute 5,000 one-row pgbench_accounts index probes",
            )
        scans += 1

    if scans != 1:
        raise CrossPerfError(
            "explain_scan_count",
            "EXPLAIN must contain exactly one pgbench_accounts index scan node",
        )

    return {
        "pg_execution_ms": float(exec_ms),
        "shared_hit": shared_hit,
        "shared_read": shared_read,
        "plan_verified": True,
    }


def _elapsed_ms(start_ns: int, end_ns: int, label: str) -> float:
    if not (_is_exact_int(start_ns) and _is_exact_int(end_ns)) or end_ns <= start_ns:
        raise CrossPerfError("non_monotonic_clock", f"non-monotonic timing for {label}")
    return (end_ns - start_ns) / 1_000_000.0


def _summarize_numbers(values: Sequence[int | float]) -> dict[str, int | float]:
    if not values:
        raise VerificationError("cannot summarize empty series")
    ordered = sorted(float(v) for v in values)
    n = len(ordered)
    med = float(statistics.median(ordered))
    p95_idx = min(max((95 * n + 99) // 100 - 1, 0), n - 1)
    return {
        "count": n,
        "min": ordered[0],
        "median": med,
        "p95": ordered[p95_idx],
        "max": ordered[-1],
    }


def _arm_by_placement(pair: Mapping[str, Any], placement: str) -> Mapping[str, Any]:
    matches = [a for a in pair["arms"] if a["placement"] == placement]
    if len(matches) != 1:
        raise VerificationError(f"expected one {placement} arm per pair")
    return matches[0]


def compute_summary(pairs: Sequence[Mapping[str, Any]]) -> dict[str, Any] | None:
    if not pairs:
        return None

    same_arms = [_arm_by_placement(p, "same") for p in pairs]
    opp_arms = [_arm_by_placement(p, "opposite") for p in pairs]

    def summarize_arm_group(arms: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
        target_deltas = [a["memory_kib"][a["child_worker"]]["delta_used_kib"] for a in arms]
        other_deltas = [
            a["memory_kib"]["worker-1" if a["child_worker"] == "worker-0" else "worker-0"]["delta_used_kib"]
            for a in arms
        ]
        return {
            "count": len(arms),
            "branch_wall_ms": _summarize_numbers([a["branch_wall_ms"] for a in arms]),
            "first_sql_wall_ms": _summarize_numbers([a["first_sql"]["wall_ms"] for a in arms]),
            "first_sql_pg_execution_ms": _summarize_numbers(
                [a["first_sql"]["pg_execution_ms"] for a in arms]
            ),
            "pin_wait_ms": _summarize_numbers([a["branch_timings_ms"]["pin_wait_ms"] for a in arms]),
            "target_worker_delta_kib": _summarize_numbers(target_deltas),
            "other_worker_delta_kib": _summarize_numbers(other_deltas),
        }

    branch_diffs: list[float] = []
    branch_ratios: list[float] = []
    sql_wall_diffs: list[float] = []
    sql_wall_ratios: list[float] = []
    sql_pg_diffs: list[float] = []
    sql_pg_ratios: list[float] = []

    for s_arm, o_arm in zip(same_arms, opp_arms):
        branch_diffs.append(float(o_arm["branch_wall_ms"]) - float(s_arm["branch_wall_ms"]))
        branch_ratios.append(float(o_arm["branch_wall_ms"]) / float(s_arm["branch_wall_ms"]))
        sql_wall_diffs.append(
            float(o_arm["first_sql"]["wall_ms"]) - float(s_arm["first_sql"]["wall_ms"])
        )
        sql_wall_ratios.append(
            float(o_arm["first_sql"]["wall_ms"]) / float(s_arm["first_sql"]["wall_ms"])
        )
        sql_pg_diffs.append(
            float(o_arm["first_sql"]["pg_execution_ms"])
            - float(s_arm["first_sql"]["pg_execution_ms"])
        )
        sql_pg_ratios.append(
            float(o_arm["first_sql"]["pg_execution_ms"])
            / float(s_arm["first_sql"]["pg_execution_ms"])
        )

    def summarize_order(order_name: str) -> dict[str, Any] | None:
        subset = [p for p in pairs if p["order"] == order_name]
        if not subset:
            return None
        s_sub = [_arm_by_placement(p, "same") for p in subset]
        o_sub = [_arm_by_placement(p, "opposite") for p in subset]
        return {
            "pair_count": len(subset),
            "same_branch_wall_ms_median": float(
                statistics.median([float(a["branch_wall_ms"]) for a in s_sub])
            ),
            "opposite_branch_wall_ms_median": float(
                statistics.median([float(a["branch_wall_ms"]) for a in o_sub])
            ),
            "same_first_sql_wall_ms_median": float(
                statistics.median([float(a["first_sql"]["wall_ms"]) for a in s_sub])
            ),
            "opposite_first_sql_wall_ms_median": float(
                statistics.median([float(a["first_sql"]["wall_ms"]) for a in o_sub])
            ),
            "same_first_sql_pg_execution_ms_median": float(
                statistics.median([float(a["first_sql"]["pg_execution_ms"]) for a in s_sub])
            ),
            "opposite_first_sql_pg_execution_ms_median": float(
                statistics.median([float(a["first_sql"]["pg_execution_ms"]) for a in o_sub])
            ),
        }

    return {
        "same": summarize_arm_group(same_arms),
        "opposite": summarize_arm_group(opp_arms),
        "paired_deltas": {
            "branch_wall_ms_diff": _summarize_numbers(branch_diffs),
            "branch_wall_ms_ratio": _summarize_numbers(branch_ratios),
            "first_sql_wall_ms_diff": _summarize_numbers(sql_wall_diffs),
            "first_sql_wall_ms_ratio": _summarize_numbers(sql_wall_ratios),
            "first_sql_pg_execution_ms_diff": _summarize_numbers(sql_pg_diffs),
            "first_sql_pg_execution_ms_ratio": _summarize_numbers(sql_pg_ratios),
        },
        "by_order": {
            "same_first": summarize_order("same_first"),
            "opposite_first": summarize_order("opposite_first"),
        },
    }


def _scan_string_for_leaks(text: str, location: str) -> None:
    if any(ch in text for ch in ("/", "\\", "@", ":")):
        raise VerificationError(f"disallowed path, address, or URI character in {location}")
    if _UUID_RE.search(text):
        raise VerificationError(f"disallowed UUID pattern in {location}")
    if _IPV4_RE.search(text) or _IPV6_RE.search(text):
        raise VerificationError(f"disallowed IP address pattern in {location}")
    if _RESOURCE_ID_RE.search(text):
        raise VerificationError(f"disallowed resource identifier in {location}")
    if _SECRET_WORD_RE.search(text):
        raise VerificationError(f"disallowed credential-like token in {location}")
    if _DOMAIN_RE.search(text):
        raise VerificationError(f"disallowed hostname pattern in {location}")


def _scan_tree_for_leaks(obj: Any, location: str = "root") -> None:
    if isinstance(obj, dict):
        for k, v in obj.items():
            if not isinstance(k, str):
                raise VerificationError(f"non-string key at {location}")
            _scan_string_for_leaks(k, f"{location}.{k}")
            _scan_tree_for_leaks(v, f"{location}.{k}")
    elif isinstance(obj, list):
        for idx, item in enumerate(obj):
            _scan_tree_for_leaks(item, f"{location}[{idx}]")
    elif isinstance(obj, str):
        _scan_string_for_leaks(obj, location)


def _check_exact_keys(obj: Any, expected: frozenset[str], label: str) -> Mapping[str, Any]:
    _vrequire(isinstance(obj, dict), f"{label} must be an object")
    actual = frozenset(obj.keys())
    if actual != expected:
        raise VerificationError(f"{label} keys mismatch")
    return obj


def _check_stat_close(actual: Any, expected: Mapping[str, Any], label: str) -> None:
    obj = _check_exact_keys(actual, _STAT_KEYS, label)
    _vrequire(_is_exact_int(obj["count"]) and obj["count"] == expected["count"], f"{label}.count")
    for key in ("min", "median", "p95", "max"):
        val = obj[key]
        _vrequire(_is_finite_number(val), f"{label}.{key} must be finite")
        _vrequire(
            math.isclose(float(val), float(expected[key]), rel_tol=1e-9, abs_tol=1e-9),
            f"{label}.{key} mismatch",
        )


def _check_summary_match(actual: Any, expected: Mapping[str, Any]) -> None:
    root = _check_exact_keys(actual, _SUMMARY_KEYS, "summary")
    for arm_name in ("same", "opposite"):
        arm_obj = _check_exact_keys(root[arm_name], _ARM_SUMMARY_KEYS, f"summary.{arm_name}")
        exp_arm = expected[arm_name]
        _vrequire(
            _is_exact_int(arm_obj["count"]) and arm_obj["count"] == exp_arm["count"],
            f"summary.{arm_name}.count",
        )
        for metric in (
            "branch_wall_ms",
            "first_sql_wall_ms",
            "first_sql_pg_execution_ms",
            "pin_wait_ms",
            "target_worker_delta_kib",
            "other_worker_delta_kib",
        ):
            _check_stat_close(arm_obj[metric], exp_arm[metric], f"summary.{arm_name}.{metric}")

    deltas = _check_exact_keys(root["paired_deltas"], _PAIRED_DELTA_KEYS, "summary.paired_deltas")
    for metric in _PAIRED_DELTA_KEYS:
        _check_stat_close(
            deltas[metric],
            expected["paired_deltas"][metric],
            f"summary.paired_deltas.{metric}",
        )

    by_order = _check_exact_keys(root["by_order"], _BY_ORDER_KEYS, "summary.by_order")
    for order_name in PAIR_ORDERS:
        exp_group = expected["by_order"][order_name]
        _vrequire(exp_group is not None, f"missing expected summary.by_order.{order_name}")
        grp = _check_exact_keys(
            by_order[order_name], _ORDER_GROUP_KEYS, f"summary.by_order.{order_name}"
        )
        _vrequire(
            _is_exact_int(grp["pair_count"]) and grp["pair_count"] == exp_group["pair_count"],
            f"summary.by_order.{order_name}.pair_count",
        )
        for key in _ORDER_GROUP_KEYS - {"pair_count"}:
            val = grp[key]
            _vrequire(_is_finite_number(val), f"summary.by_order.{order_name}.{key} not finite")
            _vrequire(
                math.isclose(float(val), float(exp_group[key]), rel_tol=1e-9, abs_tol=1e-9),
                f"summary.by_order.{order_name}.{key} mismatch",
            )


def verify_report(doc: Any) -> dict[str, Any]:
    """Strictly verify a parsed cross-worker performance report offline."""
    root = _check_exact_keys(doc, _TOP_KEYS, "report")
    _scan_tree_for_leaks(root)

    _vrequire(
        _is_exact_int(root["schema_version"]) and root["schema_version"] == SCHEMA_VERSION,
        "unsupported schema_version",
    )
    _vrequire(root["complete"] is True, "report is incomplete")
    _vrequire(root["incomplete_reason"] is None, "incomplete_reason must be null")

    requested_pairs = root["requested_pairs"]
    completed_pairs = root["completed_pairs"]
    _vrequire(
        _is_exact_int(requested_pairs) and requested_pairs >= 2 and requested_pairs % 2 == 0,
        "requested_pairs must be a positive even integer",
    )
    _vrequire(
        _is_exact_int(completed_pairs) and completed_pairs == requested_pairs,
        "completed_pairs must match requested_pairs",
    )

    workload = _check_exact_keys(root["workload"], _WORKLOAD_KEYS, "workload")
    _vrequire(
        _is_exact_int(workload["scale"]) and workload["scale"] == EXPECTED_SCALE,
        "workload.scale must be 15",
    )
    _vrequire(
        _is_exact_int(workload["branches_count"]) and workload["branches_count"] == EXPECTED_SCALE,
        "workload.branches_count must be 15",
    )
    _vrequire(
        _is_exact_int(workload["accounts_count"])
        and workload["accounts_count"] == EXPECTED_ACCOUNTS,
        "workload.accounts_count must be 1500000",
    )
    working_pages = workload["working_pages"]
    src_bufs = workload["source_resident_buffers_target"]
    _vrequire(_is_exact_int(working_pages) and working_pages > 0, "workload.working_pages")
    _vrequire(
        _is_exact_int(src_bufs) and src_bufs >= working_pages,
        "source is not prewarmed to working_pages",
    )

    topology = _check_exact_keys(root["topology"], _TOPOLOGY_KEYS, "topology")
    _vrequire(topology["workers"] == list(WORKERS), "topology.workers must be worker-0, worker-1")
    source_worker = topology["source_worker"]
    opposite_worker = topology["opposite_worker"]
    _vrequire(source_worker in WORKERS and opposite_worker in WORKERS, "invalid topology workers")
    _vrequire(source_worker != opposite_worker, "source_worker and opposite_worker must differ")

    timing_scope = _check_exact_keys(root["timing_scope"], _TIMING_SCOPE_KEYS, "timing_scope")
    _vrequire(dict(timing_scope) == TIMING_SCOPE, "timing_scope mismatch")

    post_run = _check_exact_keys(root["post_run"], _POST_RUN_KEYS, "post_run")
    _vrequire(post_run["journal_primary_only"] is True, "journal not clean after run")
    _vrequire(post_run["primary_unchanged"] is True, "primary changed after run")
    _vrequire(post_run["vx_single_running_primary"] is True, "vx state not single running primary")
    _vrequire(
        _is_exact_int(post_run["cleanup_errors_count"]) and post_run["cleanup_errors_count"] == 0,
        "non-zero cleanup_errors_count",
    )

    pairs = root["pairs"]
    _vrequire(isinstance(pairs, list) and len(pairs) == requested_pairs, "pair count mismatch")

    seen_markers: set[int] = set()
    seen_point_seqs: set[int] = set()
    worker_totals: dict[str, int] = {}
    order_counts = {"same_first": 0, "opposite_first": 0}

    for idx, raw_pair in enumerate(pairs, 1):
        pair = _check_exact_keys(raw_pair, _PAIR_KEYS, f"pairs[{idx}]")
        _vrequire(_is_exact_int(pair["pair"]) and pair["pair"] == idx, f"pair index at {idx}")
        expected_order = order_for_pair(idx)
        _vrequire(pair["order"] == expected_order, f"pair order mismatch at {idx}")
        order_counts[expected_order] += 1

        snap = _check_exact_keys(pair["snapshot"], _SNAPSHOT_KEYS, f"pairs[{idx}].snapshot")
        seq = snap["fresh_point_seq"]
        _vrequire(
            _is_exact_int(seq) and seq == idx and seq not in seen_point_seqs,
            f"fresh_point_seq invalid at pair {idx}",
        )
        seen_point_seqs.add(seq)
        _vrequire(snap["resident_workers"] == list(WORKERS), f"Point residency mismatch at pair {idx}")
        _vrequire(_is_finite_number(snap["replication_wait_ms"])
                  and 0 < snap["replication_wait_ms"] <= RESIDENCY_TIMEOUT_S * 1000,
                  f"invalid replication wait at pair {idx}")
        _vrequire(
            _is_finite_number(snap["wall_ms"]) and snap["wall_ms"] > 0,
            f"snapshot wall_ms invalid at pair {idx}",
        )
        for tkey in ("prepare_ms", "checkpoint_ms", "capture_ms", "pin_ms", "total_ms"):
            _vrequire(
                _is_exact_int(snap[tkey]) and snap[tkey] >= 0,
                f"snapshot.{tkey} invalid at pair {idx}",
            )
        _vrequire(snap["pinned"] is True, f"snapshot not pinned at pair {idx}")
        _vrequire(
            snap["postmaster_matches_source"] is True,
            f"snapshot postmaster mismatch at pair {idx}",
        )
        _vrequire(
            _is_exact_int(snap["resident_buffers_target"])
            and snap["resident_buffers_target"] >= working_pages,
            f"snapshot buffers below working_pages at pair {idx}",
        )

        arms = pair["arms"]
        _vrequire(isinstance(arms, list) and len(arms) == 2, f"expected 2 arms at pair {idx}")
        expected_placements = placements_for_order(expected_order)

        for arm_pos, (raw_arm, exp_placement) in enumerate(zip(arms, expected_placements)):
            label = f"pairs[{idx}].arms[{arm_pos}]"
            arm = _check_exact_keys(raw_arm, _ARM_KEYS, label)
            _vrequire(
                _is_exact_int(arm["arm_index"]) and arm["arm_index"] == arm_pos,
                f"{label}.arm_index mismatch",
            )
            _vrequire(arm["placement"] == exp_placement, f"{label}.placement order mismatch")

            exp_target = source_worker if exp_placement == "same" else opposite_worker
            exp_distinct = 1 if exp_placement == "same" else 2
            _vrequire(arm["source_worker"] == source_worker, f"{label}.source_worker mismatch")
            _vrequire(arm["requested_worker"] == exp_target, f"{label}.requested_worker mismatch")
            _vrequire(arm["child_worker"] == exp_target, f"{label}.child_worker mismatch")
            if exp_placement == "same":
                _vrequire(
                    arm["child_worker"] == arm["source_worker"],
                    f"{label} same placement must coincide with source worker",
                )
            else:
                _vrequire(
                    arm["child_worker"] != arm["source_worker"],
                    f"{label} opposite placement must differ from source worker",
                )
            _vrequire(
                _is_exact_int(arm["distinct_workers"]) and arm["distinct_workers"] == exp_distinct,
                f"{label}.distinct_workers mismatch",
            )
            _vrequire(arm["placement_verified"] is True, f"{label}.placement_verified false")
            _vrequire(arm["source_running"] is True, f"{label}.source_running false")
            _vrequire(arm["child_running"] is True, f"{label}.child_running false")
            _vrequire(
                _is_exact_int(arm["cluster_running_machines"])
                and arm["cluster_running_machines"] == 2,
                f"{label}.cluster_running_machines must be 2",
            )
            _vrequire(arm["machine_ids_distinct"] is True, f"{label}.machine_ids_distinct false")
            _vrequire(arm["whois_verified"] is True, f"{label}.whois_verified false")
            _vrequire(arm["postmaster_preserved"] is True, f"{label}.postmaster_preserved false")
            _vrequire(arm["writable"] is True, f"{label}.writable false")
            _vrequire(
                _is_exact_int(arm["resident_buffers_target"])
                and arm["resident_buffers_target"] >= working_pages,
                f"{label}.resident_buffers_target below working_pages",
            )
            _vrequire(
                _is_exact_int(arm["terminated_stale_backends"])
                and arm["terminated_stale_backends"] >= 0,
                f"{label}.terminated_stale_backends invalid",
            )
            _vrequire(
                _is_finite_number(arm["branch_wall_ms"]) and arm["branch_wall_ms"] > 0,
                f"{label}.branch_wall_ms invalid",
            )
            _vrequire(
                _is_finite_number(arm["remove_wall_ms"]) and arm["remove_wall_ms"] > 0,
                f"{label}.remove_wall_ms invalid",
            )
            _vrequire(arm["post_remove_verified"] is True, f"{label}.post_remove_verified false")

            bt = _check_exact_keys(
                arm["branch_timings_ms"], _BRANCH_TIMING_KEYS, f"{label}.branch_timings_ms"
            )
            for tkey in _BRANCH_TIMING_KEYS:
                _vrequire(_is_exact_int(bt[tkey]) and bt[tkey] >= 0, f"{label}.branch_timings.{tkey}")

            fsql = _check_exact_keys(arm["first_sql"], _FIRST_SQL_KEYS, f"{label}.first_sql")
            _vrequire(
                _is_finite_number(fsql["wall_ms"]) and fsql["wall_ms"] > 0,
                f"{label}.first_sql.wall_ms invalid",
            )
            _vrequire(
                _is_finite_number(fsql["pg_execution_ms"]) and fsql["pg_execution_ms"] > 0,
                f"{label}.first_sql.pg_execution_ms invalid",
            )
            _vrequire(
                _is_exact_int(fsql["shared_hit"]) and fsql["shared_hit"] >= 0,
                f"{label}.first_sql.shared_hit invalid",
            )
            _vrequire(
                _is_exact_int(fsql["shared_read"]) and fsql["shared_read"] >= 0,
                f"{label}.first_sql.shared_read invalid",
            )
            _vrequire(fsql["plan_verified"] is True, f"{label}.first_sql.plan_verified false")

            iso = _check_exact_keys(arm["isolation"], _ISOLATION_KEYS, f"{label}.isolation")
            marker = iso["write_marker"]
            _vrequire(_is_exact_int(marker), f"{label}.isolation.write_marker must be int")
            _vrequire(marker not in seen_markers, f"duplicate write_marker at {label}")
            seen_markers.add(marker)
            _vrequire(iso["child_readback_matched"] is True, f"{label} child readback failed")
            _vrequire(iso["source_unchanged"] is True, f"{label} source changed")

            mem = _check_exact_keys(arm["memory_kib"], frozenset(WORKERS), f"{label}.memory_kib")
            for wname in WORKERS:
                wmem = _check_exact_keys(mem[wname], _MEM_WORKER_KEYS, f"{label}.memory_kib.{wname}")
                parsed_phases: dict[str, Mapping[str, Any]] = {}
                for phase_name in ("before", "alive"):
                    sample = _check_exact_keys(
                        wmem[phase_name],
                        _MEM_SAMPLE_KEYS,
                        f"{label}.memory_kib.{wname}.{phase_name}",
                    )
                    total_k = sample["mem_total_kib"]
                    avail_k = sample["mem_available_kib"]
                    used_k = sample["used_kib"]
                    _vrequire(
                        _is_exact_int(total_k) and total_k > 0,
                        f"{label}.memory_kib.{wname}.{phase_name}.mem_total_kib",
                    )
                    _vrequire(
                        _is_exact_int(avail_k) and 0 <= avail_k <= total_k,
                        f"{label}.memory_kib.{wname}.{phase_name}.mem_available_kib",
                    )
                    _vrequire(
                        _is_exact_int(used_k) and used_k == total_k - avail_k,
                        f"{label}.memory_kib.{wname}.{phase_name}.used_kib mismatch",
                    )
                    parsed_phases[phase_name] = sample
                before_total = parsed_phases["before"]["mem_total_kib"]
                alive_total = parsed_phases["alive"]["mem_total_kib"]
                _vrequire(
                    before_total == alive_total,
                    f"{label}.memory_kib.{wname} mem_total_kib changed mid-arm",
                )
                prev_total = worker_totals.setdefault(wname, before_total)
                _vrequire(
                    prev_total == before_total,
                    f"inconsistent mem_total_kib for {wname} across run",
                )
                exp_delta = parsed_phases["alive"]["used_kib"] - parsed_phases["before"]["used_kib"]
                _vrequire(
                    _is_exact_int(wmem["delta_used_kib"]) and wmem["delta_used_kib"] == exp_delta,
                    f"{label}.memory_kib.{wname}.delta_used_kib mismatch",
                )

    _vrequire(
        order_counts["same_first"] == order_counts["opposite_first"] == requested_pairs // 2,
        "pair orders are not balanced",
    )

    recomputed = compute_summary(pairs)
    _vrequire(recomputed is not None, "unable to recompute summary")
    _check_summary_match(root["summary"], recomputed)
    return {
        "pairs": requested_pairs,
        "source_worker": source_worker,
        "opposite_worker": opposite_worker,
        "same_branch_median_ms": recomputed["same"]["branch_wall_ms"]["median"],
        "opposite_branch_median_ms": recomputed["opposite"]["branch_wall_ms"]["median"],
        "same_first_sql_median_ms": recomputed["same"]["first_sql_wall_ms"]["median"],
        "opposite_first_sql_median_ms": recomputed["opposite"]["first_sql_wall_ms"]["median"],
    }


def verify_file(path: Path | str) -> dict[str, Any]:
    try:
        raw_text = Path(path).read_text(encoding="utf-8")
    except OSError as exc:
        raise VerificationError("failed to read report file") from exc
    try:
        doc = json.loads(raw_text, parse_constant=_reject_nonfinite_constant)
    except json.JSONDecodeError as exc:
        raise VerificationError("report is not valid JSON") from exc
    return verify_report(doc)


class ExclusiveReportFile:
    """Create a report file exclusively and overwrite only that descriptor."""

    def __init__(self, path: Path | str) -> None:
        self._path = Path(path)
        self._fd: int | None = None
        if os.path.lexists(self._path):
            raise CrossPerfError("output_exists", "refusing to overwrite existing output file")
        parent = self._path.parent
        if str(parent):
            parent.mkdir(parents=True, exist_ok=True)
        flags = os.O_RDWR | os.O_CREAT | os.O_EXCL
        if hasattr(os, "O_NOFOLLOW"):
            flags |= os.O_NOFOLLOW
        try:
            self._fd = os.open(self._path, flags, 0o600)
        except FileExistsError as exc:
            raise CrossPerfError(
                "output_exists", "refusing to overwrite existing output file"
            ) from exc
        except OSError as exc:
            raise CrossPerfError("output_open_failed", "unable to create output report") from exc

    def write(self, report: Mapping[str, Any]) -> None:
        if self._fd is None:
            raise CrossPerfError("output_closed", "output report file is closed")
        payload = (json.dumps(report, indent=2, allow_nan=False) + "\n").encode("utf-8")
        try:
            os.lseek(self._fd, 0, os.SEEK_SET)
            os.ftruncate(self._fd, 0)
            written = 0
            while written < len(payload):
                written += os.write(self._fd, payload[written:])
            os.fsync(self._fd)
        except OSError as exc:
            raise CrossPerfError("output_write_failed", "failed to write output report") from exc

    def close(self) -> None:
        if self._fd is not None:
            fd = self._fd
            self._fd = None
            os.close(fd)


def _arm_write_marker(base_balance: int, pair_index: int, placement: str) -> int:
    offset = 10_000 + pair_index * 10 + (1 if placement == "same" else 2)
    candidate = (base_balance % 1_000_000) + offset
    if candidate == base_balance:
        candidate += 1_000_000
    return candidate


def _default_exec_proc(
    argv: Sequence[str],
    env: Mapping[str, str],
    timeout_s: float,
) -> tuple[int, str, str]:
    result = sp.run(
        list(argv),
        stdin=sp.DEVNULL,
        capture_output=True,
        env=dict(env),
        timeout=timeout_s,
        text=True,
    )
    return result.returncode, result.stdout, result.stderr


class CrossPerfRunner:
    """Orchestrate alternating same-worker vs opposite-worker WarmBranch pairs."""

    def __init__(
        self,
        binary: str,
        out_path: Path | str,
        pairs: int,
        *,
        env: Mapping[str, str] | None = None,
        exec_proc: Callable[[Sequence[str], Mapping[str, str], float], tuple[int, str, str]] = _default_exec_proc,
        clock_ns: Callable[[], int] = time.monotonic_ns,
        sleep: Callable[[float], None] = time.sleep,
        run_tag: str | None = None,
    ) -> None:
        self.binary = binary
        self.out_path = Path(out_path)
        self.pairs = validate_pairs(pairs)
        self.env = dict(os.environ if env is None else env)
        self.exec_proc = exec_proc
        self.clock_ns = clock_ns
        self.sleep = sleep
        self.run_tag = run_tag if run_tag is not None else str(time.time_ns() % 10**12)

        self.psql_bin = self.env.get("PSQL") or "psql"
        self.vx_bin = self.env.get("VX") or "vx"
        self.ssh_bin = "ssh"

        self.worker_aliases = {
            "worker-0": validate_ssh_alias(self.env.get("WB_WORKER_0"), "worker-0"),
            "worker-1": validate_ssh_alias(self.env.get("WB_WORKER_1"), "worker-1"),
        }
        if self.worker_aliases["worker-0"] == self.worker_aliases["worker-1"]:
            raise CrossPerfError(
                "duplicate_ssh_alias",
                "WB_WORKER_0 and WB_WORKER_1 must be distinct SSH aliases",
            )
        if not self.env.get("PGPASSWORD"):
            raise CrossPerfError("missing_pgpassword", "PGPASSWORD env is required")
        if not self.env.get("WARMBRANCH_DB"):
            raise CrossPerfError("missing_warmbranch_db", "WARMBRANCH_DB env is required")

        self.owned_branches: list[str] = []
        self.owned_snapshots: list[str] = []
        self.owned_names: set[str] = set()

    def _run_sanitized(
        self,
        argv: Sequence[str],
        *,
        env: Mapping[str, str],
        timeout_s: float,
        label: str,
    ) -> str:
        try:
            rc, stdout, _stderr = self.exec_proc(argv, env, timeout_s)
        except sp.TimeoutExpired as exc:
            raise CrossPerfError(f"{label}_timeout", f"{label} timed out") from exc
        except OSError as exc:
            raise CrossPerfError(f"{label}_exec_error", f"{label} executable unavailable") from exc
        if rc != 0:
            raise CrossPerfError(f"{label}_failed", f"{label} failed with exit code {rc}")
        return stdout

    def _wb_env(self) -> dict[str, str]:
        env = dict(self.env)
        env["RUST_LOG"] = "error"
        env.pop("WARMBRANCH_EXIT_AFTER", None)
        return env

    def _vx_env(self) -> dict[str, str]:
        env = dict(self.env)
        env.pop("PGPASSWORD", None)
        return env

    def _ssh_env(self) -> dict[str, str]:
        env = dict(self.env)
        env.pop("PGPASSWORD", None)
        env.pop("VIRTAX_API_KEY", None)
        return env

    def _wb_json(self, args: Sequence[str], *, timeout_s: float, label: str) -> dict[str, Any]:
        stdout = self._run_sanitized(
            [self.binary, *args, "--json"],
            env=self._wb_env(),
            timeout_s=timeout_s,
            label=label,
        )
        try:
            data = json.loads(stdout, parse_constant=_reject_nonfinite_constant)
        except (json.JSONDecodeError, VerificationError) as exc:
            raise CrossPerfError(f"{label}_bad_json", f"{label} returned invalid JSON") from exc
        if not isinstance(data, dict):
            raise CrossPerfError(f"{label}_bad_shape", f"{label} JSON was not an object")
        return data

    def _wb_rm(self, name: str, *, label: str) -> float:
        t0 = self.clock_ns()
        self._run_sanitized(
            [self.binary, "rm", name],
            env=self._wb_env(),
            timeout_s=TIMEOUT_RM_S,
            label=label,
        )
        t1 = self.clock_ns()
        return _elapsed_ms(t0, t1, label)

    def _inventory(self, kind: str, timeout: float) -> Any:
        text = self._run_sanitized([self.vx_bin, kind, "list", "--json"], env=self._vx_env(),
                                   timeout_s=timeout, label=f"vx_{kind}_list")
        try:
            return json.loads(text, parse_constant=_reject_nonfinite_constant)
        except (json.JSONDecodeError, VerificationError):
            raise CrossPerfError("inventory_bad_json", "invalid inventory JSON") from None

    def _wait_for_replicas(self, point_id: str, source_id: str) -> float:
        start = self.clock_ns()
        deadline = start + RESIDENCY_TIMEOUT_S * 10**9
        state = "pending"
        while True:
            left = (deadline - self.clock_ns()) / 10**9
            if left <= 0:
                break
            data = self._inventory("point", min(TIMEOUT_VX_S, left))
            state = _point_state(data, point_id, source_id)
            now = self.clock_ns()
            if now > deadline:
                break
            if state == "ready":
                return _elapsed_ms(start, now, "point_residency")
            self.sleep(min(1.0, (deadline - now) / 10**9))
        reason = "point_disk_shortage" if state == "disk_shortage" else "point_residency_timeout"
        raise CrossPerfError(reason, f"{reason}: both Point copies were not observed within the deadline")

    def _vx_machines(self) -> dict[str, dict[str, Any]]:
        stdout = self._run_sanitized(
            [self.vx_bin, "machine", "list", "--json"],
            env=self._vx_env(),
            timeout_s=TIMEOUT_VX_S,
            label="vx_machine_list",
        )
        return parse_vx_machines(stdout)

    def _psql(
        self,
        port: int,
        user: str,
        database: str,
        statement: str,
        *,
        label: str,
    ) -> tuple[str, float]:
        argv = [
            self.psql_bin,
            "-X",
            "-qAtw",
            "-h",
            "127.0.0.1",
            "-p",
            str(port),
            "-U",
            user,
            "-d",
            database,
            "-v",
            "ON_ERROR_STOP=1",
            "-c",
            statement,
        ]
        t0 = self.clock_ns()
        stdout = self._run_sanitized(
            argv,
            env=self.env,
            timeout_s=TIMEOUT_PSQL_S,
            label=label,
        )
        t1 = self.clock_ns()
        return stdout.strip(), _elapsed_ms(t0, t1, label)

    def _sample_worker_mem(self, worker_name: str) -> dict[str, int]:
        alias = self.worker_aliases[worker_name]
        argv = [
            self.ssh_bin,
            "-o",
            "BatchMode=yes",
            "-o",
            "StrictHostKeyChecking=yes",
            "-o",
            "ClearAllForwardings=yes",
            "-o",
            "ForwardAgent=no",
            "-o",
            "ConnectTimeout=10",
            "--",
            alias,
            "cat /proc/meminfo",
        ]
        stdout = self._run_sanitized(
            argv,
            env=self._ssh_env(),
            timeout_s=TIMEOUT_SSH_S,
            label=f"ssh_{worker_name.replace('-', '_')}_meminfo",
        )
        return parse_meminfo_kib(stdout)

    def _sample_both_workers(self) -> dict[str, dict[str, int]]:
        return {w: self._sample_worker_mem(w) for w in WORKERS}

    @staticmethod
    def _primary_fingerprint(src: Mapping[str, Any]) -> tuple[Any, ...]:
        keys = (
            "name",
            "machine_id",
            "network_id",
            "boot_disk_id",
            "data_disk_id",
            "database",
            "target_relation",
            "pg_user",
            "postmaster_start_time",
            "proxy_port",
            "state",
            "created_at_ms",
        )
        return tuple(src.get(k) for k in keys)

    def _preflight(self) -> dict[str, Any]:
        status = self._wb_json(["status"], timeout_s=TIMEOUT_STATUS_S, label="wb_status")
        sources = status.get("sources")
        branches = status.get("branches")
        snapshots = status.get("snapshots")
        incomplete_ops = status.get("incomplete_ops")
        _require(
            isinstance(sources, list)
            and len(sources) == 1
            and isinstance(sources[0], dict)
            and branches == []
            and snapshots == []
            and incomplete_ops == [],
            "dedicated clean journal with single primary required",
            code="preflight_dirty_journal",
        )
        _require(
            status.get("cluster_machines") == 1,
            "dedicated cluster with exactly one machine required",
            code="preflight_cluster_machines",
        )
        src = sources[0]
        _require(src.get("state") == "SERVING", "primary must be SERVING", code="preflight_state")
        src_name = src.get("name")
        src_mid = src.get("machine_id")
        src_port = src.get("proxy_port")
        src_user = src.get("pg_user")
        src_db = src.get("database")
        src_pm = src.get("postmaster_start_time")
        _require(
            isinstance(src_name, str)
            and bool(src_name)
            and isinstance(src_mid, str)
            and bool(src_mid)
            and _is_exact_int(src_port)
            and src_port > 0
            and isinstance(src_user, str)
            and bool(src_user)
            and isinstance(src_db, str)
            and bool(src_db)
            and isinstance(src_pm, str)
            and bool(src_pm),
            "primary source record missing required fields",
            code="preflight_primary_record",
        )

        vx_machines = self._vx_machines()
        _require(
            len(vx_machines) == 1 and src_mid in vx_machines,
            "vx must show only the single primary machine",
            code="preflight_vx_inventory",
        )
        src_vx = vx_machines[src_mid]
        _require(
            src_vx["running"] is True and src_vx["worker"] in WORKERS,
            "primary machine must be RUNNING on worker-0 or worker-1",
            code="preflight_vx_placement",
        )
        source_worker = src_vx["worker"]
        opposite_worker = "worker-1" if source_worker == "worker-0" else "worker-0"

        insp = self._wb_json(
            ["inspect", src_name], timeout_s=TIMEOUT_INSPECT_S, label="wb_inspect_primary"
        )
        _require(
            insp.get("ok") is True
            and insp.get("in_recovery") is False
            and insp.get("machine_id") == src_mid
            and insp.get("postmaster_start_time") == src_pm
            and _is_exact_int(insp.get("resident_buffers_target"))
            and insp["resident_buffers_target"] > 0,
            "primary inspect verification failed",
            code="preflight_inspect_failed",
        )

        probe_raw, _ = self._psql(
            src_port, src_user, src_db, PRIMARY_PROBE_SQL, label="psql_primary_probe"
        )
        try:
            probe = json.loads(probe_raw, parse_constant=_reject_nonfinite_constant)
        except (json.JSONDecodeError, VerificationError) as exc:
            raise CrossPerfError(
                "preflight_probe_bad_json", "primary SQL probe returned invalid JSON"
            ) from exc
        _require(isinstance(probe, dict), "primary probe must be object", code="preflight_probe")
        _require(
            probe.get("has_accounts") is True
            and probe.get("has_branches") is True
            and probe.get("has_buffercache") is True
            and probe.get("indexed_aid") is True
            and probe.get("in_recovery") is False
            and probe.get("branches_count") == EXPECTED_SCALE
            and probe.get("accounts_count") == EXPECTED_ACCOUNTS
            and probe.get("min_aid") == 1
            and probe.get("max_aid") == EXPECTED_ACCOUNTS
            and _is_exact_int(probe.get("working_pages"))
            and probe["working_pages"] > 0
            and _is_exact_int(probe.get("aid1_balance"))
            and isinstance(probe.get("postmaster_start_time"), str)
            and bool(probe["postmaster_start_time"]),
            "primary must be a prewarmed pgbench scale-15 database",
            code="preflight_scale15_mismatch",
        )
        working_pages = probe["working_pages"]
        _require(
            insp["resident_buffers_target"] >= working_pages,
            "primary working set is not fully prewarmed",
            code="preflight_not_prewarmed",
        )

        # Confirm both worker SSH probes work before mutating cluster state.
        initial_mem = self._sample_both_workers()

        return {
            "src": src,
            "fingerprint": self._primary_fingerprint(src),
            "source_worker": source_worker,
            "opposite_worker": opposite_worker,
            "working_pages": working_pages,
            "source_buffers": insp["resident_buffers_target"],
            "initial_balance": probe["aid1_balance"],
            "sql_postmaster_start_time": probe["postmaster_start_time"],
            "worker_totals_kib": {w: initial_mem[w]["mem_total_kib"] for w in WORKERS},
        }

    def _verify_single_primary_running(self, pre: Mapping[str, Any]) -> None:
        src_mid = pre["src"]["machine_id"]
        vx_machines = self._vx_machines()
        _require(
            len(vx_machines) == 1
            and src_mid in vx_machines
            and vx_machines[src_mid]["running"] is True
            and vx_machines[src_mid]["worker"] == pre["source_worker"],
            "cluster did not return to single running primary",
            code="post_arm_vx_dirty",
        )

    def _run_arm(
        self,
        pre: Mapping[str, Any],
        snap_name: str,
        snap_pm: str,
        pair_index: int,
        arm_index: int,
        placement: str,
    ) -> dict[str, Any]:
        src = pre["src"]
        src_mid = src["machine_id"]
        src_port = src["proxy_port"]
        src_user = src["pg_user"]
        src_db = src["database"]
        src_pm = src["postmaster_start_time"]
        source_worker = pre["source_worker"]
        opposite_worker = pre["opposite_worker"]
        target_worker = source_worker if placement == "same" else opposite_worker
        expected_distinct = 1 if placement == "same" else 2

        mem_before = self._sample_both_workers()
        for wname in WORKERS:
            _require(
                mem_before[wname]["mem_total_kib"] == pre["worker_totals_kib"][wname],
                "worker memory total changed unexpectedly",
                code="worker_mem_total_mismatch",
            )

        suffix = "s" if placement == "same" else "o"
        branch_name = f"cp-{self.run_tag}-p{pair_index:02d}-{suffix}"
        self.owned_branches.append(branch_name)
        self.owned_names.add(branch_name)

        t_br0 = self.clock_ns()
        b = self._wb_json(
            ["branch", snap_name, "--as", branch_name, "--on", target_worker],
            timeout_s=TIMEOUT_BRANCH_S,
            label="wb_branch",
        )
        t_br1 = self.clock_ns()
        branch_wall_ms = _elapsed_ms(t_br0, t_br1, "wb_branch")

        branch_rec = b.get("branch")
        _require(isinstance(branch_rec, dict), "branch record missing", code="branch_bad_record")
        child_mid = branch_rec.get("machine_id")
        child_port = branch_rec.get("proxy_port")
        child_pm = branch_rec.get("postmaster_start_time")
        attested_mid = b.get("attested_machine_id")

        _require(
            b.get("postmaster_preserved") is True
            and b.get("writable") is True
            and isinstance(child_mid, str)
            and bool(child_mid)
            and isinstance(attested_mid, str)
            and attested_mid == child_mid
            and child_mid != src_mid
            and child_pm == snap_pm == src_pm
            and _is_exact_int(child_port)
            and child_port > 0
            and child_port != src_port,
            "branch WhoIs, postmaster, or readiness verification failed",
            code="branch_identity_mismatch",
        )
        _require(
            b.get("source_worker") == source_worker and b.get("branch_worker") == target_worker,
            "coordinator placement report did not match target worker",
            code="branch_worker_mismatch",
        )

        # First SQL query through psql (timed independently from branch wall time).
        explain_raw, first_sql_wall_ms = self._psql(
            child_port, src_user, src_db, FIRST_LOOKUP_SQL, label="psql_first_sql"
        )
        explain_metrics = parse_and_validate_explain_json(explain_raw)

        # Verify actual RUNNING placement of BOTH source and child via vx machine list --json.
        vx_machines = self._vx_machines()
        _require(
            len(vx_machines) == 2 and src_mid in vx_machines and child_mid in vx_machines,
            "vx must report exactly source and child machines while arm is alive",
            code="vx_arm_inventory_mismatch",
        )
        src_vx = vx_machines[src_mid]
        child_vx = vx_machines[child_mid]
        _require(
            src_vx["running"] is True and child_vx["running"] is True,
            "source and child must both be RUNNING in vx",
            code="vx_not_running",
        )
        _require(
            src_vx["worker"] == source_worker and child_vx["worker"] == target_worker,
            "actual vx placement did not match requested worker",
            code="vx_placement_mismatch",
        )
        actual_distinct = len({src_vx["worker"], child_vx["worker"]})
        _require(
            actual_distinct == expected_distinct,
            "actual worker coincidence/distinction mismatch",
            code="vx_distinct_mismatch",
        )

        # Live WhoIs + postmaster re-check via inspect and SQL.
        insp_child = self._wb_json(
            ["inspect", branch_name], timeout_s=TIMEOUT_INSPECT_S, label="wb_inspect_child"
        )
        _require(
            insp_child.get("ok") is True
            and insp_child.get("in_recovery") is False
            and insp_child.get("machine_id") == child_mid
            and insp_child.get("postmaster_start_time") == src_pm,
            "live child inspect WhoIs or postmaster mismatch",
            code="child_inspect_mismatch",
        )
        child_pm_raw, _ = self._psql(
            child_port, src_user, src_db, POSTMASTER_SQL, label="psql_child_postmaster"
        )
        try:
            child_pm_sql = json.loads(child_pm_raw, parse_constant=_reject_nonfinite_constant)
        except (json.JSONDecodeError, VerificationError) as exc:
            raise CrossPerfError(
                "child_pm_bad_json", "child postmaster SQL returned invalid JSON"
            ) from exc
        _require(
            isinstance(child_pm_sql, dict)
            and child_pm_sql.get("in_recovery") is False
            and child_pm_sql.get("postmaster_start_time") == pre["sql_postmaster_start_time"],
            "child SQL postmaster start time or recovery state mismatch",
            code="child_sql_postmaster_mismatch",
        )

        # Distinct SQL write/readback on child, verified isolated from unchanged primary.
        marker = _arm_write_marker(pre["initial_balance"], pair_index, placement)
        self._psql(
            child_port,
            src_user,
            src_db,
            f"UPDATE pgbench_accounts SET abalance = {marker} WHERE aid = 1;",
            label="psql_child_write",
        )
        child_readback_raw, _ = self._psql(
            child_port,
            src_user,
            src_db,
            "SELECT abalance FROM pgbench_accounts WHERE aid = 1;",
            label="psql_child_readback",
        )
        source_readback_raw, _ = self._psql(
            src_port,
            src_user,
            src_db,
            "SELECT abalance FROM pgbench_accounts WHERE aid = 1;",
            label="psql_source_isolation",
        )
        _require(
            child_readback_raw == str(marker),
            "child write readback mismatch",
            code="child_readback_mismatch",
        )
        _require(
            source_readback_raw == str(pre["initial_balance"])
            and source_readback_raw != str(marker),
            "primary balance changed or was not isolated from child write",
            code="source_isolation_failed",
        )

        # Sample both workers while branch is alive.
        mem_alive = self._sample_both_workers()
        memory_kib: dict[str, dict[str, Any]] = {}
        for wname in WORKERS:
            _require(
                mem_alive[wname]["mem_total_kib"] == mem_before[wname]["mem_total_kib"],
                "worker memory total changed while branch alive",
                code="worker_mem_total_changed",
            )
            memory_kib[wname] = {
                "before": mem_before[wname],
                "alive": mem_alive[wname],
                "delta_used_kib": mem_alive[wname]["used_kib"] - mem_before[wname]["used_kib"],
            }

        # Extract and validate coordinator timings and residency counters.
        branch_timings_ms: dict[str, int] = {}
        for tkey in _BRANCH_TIMING_KEYS:
            val = b.get(tkey)
            _require(
                _is_exact_int(val) and val >= 0,
                f"branch report timing {tkey} invalid",
                code="branch_bad_timings",
            )
            branch_timings_ms[tkey] = val

        child_bufs = branch_rec.get("resident_buffers_target")
        _require(
            _is_exact_int(child_bufs) and child_bufs >= pre["working_pages"],
            "child branch resident buffers below prewarmed working set",
            code="child_buffers_low",
        )
        stale_killed = b.get("terminated_stale_backends")
        _require(
            _is_exact_int(stale_killed) and stale_killed >= 0,
            "terminated_stale_backends invalid",
            code="branch_bad_backends",
        )

        # Serial remove of this branch before starting the next arm.
        remove_wall_ms = self._wb_rm(branch_name, label="wb_rm_branch")
        if branch_name in self.owned_branches:
            self.owned_branches.remove(branch_name)

        after_rm = self._wb_json(["status"], timeout_s=TIMEOUT_STATUS_S, label="wb_status_post_rm")
        _require(
            after_rm.get("branches") == [] and after_rm.get("incomplete_ops") == [],
            "journal still contains branch or incomplete ops after arm removal",
            code="post_arm_journal_dirty",
        )
        self._verify_single_primary_running(pre)

        return {
            "arm_index": arm_index,
            "placement": placement,
            "requested_worker": target_worker,
            "source_worker": src_vx["worker"],
            "child_worker": child_vx["worker"],
            "distinct_workers": actual_distinct,
            "placement_verified": True,
            "source_running": True,
            "child_running": True,
            "cluster_running_machines": len(vx_machines),
            "machine_ids_distinct": True,
            "whois_verified": True,
            "postmaster_preserved": True,
            "writable": True,
            "resident_buffers_target": child_bufs,
            "terminated_stale_backends": stale_killed,
            "branch_wall_ms": branch_wall_ms,
            "branch_timings_ms": branch_timings_ms,
            "first_sql": {
                "wall_ms": first_sql_wall_ms,
                "pg_execution_ms": explain_metrics["pg_execution_ms"],
                "shared_hit": explain_metrics["shared_hit"],
                "shared_read": explain_metrics["shared_read"],
                "plan_verified": True,
            },
            "isolation": {
                "write_marker": marker,
                "child_readback_matched": True,
                "source_unchanged": True,
            },
            "memory_kib": memory_kib,
            "remove_wall_ms": remove_wall_ms,
            "post_remove_verified": True,
        }

    def _cleanup_owned_and_verify(self, pre: Mapping[str, Any]) -> dict[str, Any]:
        cleanup_errors = 0
        try:
            state = self._wb_json(
                ["status"], timeout_s=TIMEOUT_STATUS_S, label="wb_status_cleanup"
            )
            pending = state.get("incomplete_ops")
            if isinstance(pending, list) and pending:
                if all(
                    isinstance(op, dict) and op.get("target_name") in self.owned_names
                    for op in pending
                ):
                    try:
                        self._wb_json(
                            ["reconcile"],
                            timeout_s=TIMEOUT_RECONCILE_S,
                            label="wb_reconcile_cleanup",
                        )
                        state = self._wb_json(
                            ["status"],
                            timeout_s=TIMEOUT_STATUS_S,
                            label="wb_status_post_reconcile",
                        )
                    except Exception:
                        cleanup_errors += 1
                else:
                    # Never reconcile unrelated pending operations.
                    cleanup_errors += 1

            for kind in ("branches", "snapshots"):
                items = state.get(kind)
                if isinstance(items, list):
                    for item in items:
                        if isinstance(item, dict) and item.get("name") in self.owned_names:
                            try:
                                self._wb_rm(item["name"], label=f"wb_rm_cleanup_{kind}")
                            except Exception:
                                cleanup_errors += 1
        except Exception:
            cleanup_errors += 1

        journal_clean = False
        primary_unchanged = False
        vx_single = False

        try:
            final = self._wb_json(
                ["status"], timeout_s=TIMEOUT_STATUS_S, label="wb_status_final"
            )
            sources = final.get("sources")
            if (
                isinstance(sources, list)
                and len(sources) == 1
                and isinstance(sources[0], dict)
                and final.get("branches") == []
                and final.get("snapshots") == []
                and final.get("incomplete_ops") == []
                and final.get("cluster_machines") == 1
            ):
                journal_clean = True
                if self._primary_fingerprint(sources[0]) == pre["fingerprint"]:
                    src = pre["src"]
                    bal_raw, _ = self._psql(
                        src["proxy_port"],
                        src["pg_user"],
                        src["database"],
                        "SELECT abalance FROM pgbench_accounts WHERE aid = 1;",
                        label="psql_final_primary_balance",
                    )
                    pm_raw, _ = self._psql(
                        src["proxy_port"],
                        src["pg_user"],
                        src["database"],
                        POSTMASTER_SQL,
                        label="psql_final_primary_postmaster",
                    )
                    pm_obj = json.loads(pm_raw, parse_constant=_reject_nonfinite_constant)
                    if (
                        bal_raw == str(pre["initial_balance"])
                        and isinstance(pm_obj, dict)
                        and pm_obj.get("in_recovery") is False
                        and pm_obj.get("postmaster_start_time")
                        == pre["sql_postmaster_start_time"]
                    ):
                        primary_unchanged = True
        except Exception:
            cleanup_errors += 1

        try:
            vx_machines = self._vx_machines()
            src_mid = pre["src"]["machine_id"]
            if (
                len(vx_machines) == 1
                and src_mid in vx_machines
                and vx_machines[src_mid]["running"] is True
                and vx_machines[src_mid]["worker"] == pre["source_worker"]
            ):
                vx_single = True
        except Exception:
            cleanup_errors += 1

        return {
            "journal_primary_only": journal_clean,
            "primary_unchanged": primary_unchanged,
            "vx_single_running_primary": vx_single,
            "cleanup_errors_count": cleanup_errors,
        }

    def run(self) -> dict[str, Any]:
        if os.path.lexists(self.out_path):
            raise CrossPerfError("output_exists", "refusing to overwrite existing output file")

        pre = self._preflight()
        writer = ExclusiveReportFile(self.out_path)
        report: dict[str, Any] = {
            "schema_version": SCHEMA_VERSION,
            "complete": False,
            "incomplete_reason": "run_in_progress",
            "requested_pairs": self.pairs,
            "completed_pairs": 0,
            "workload": {
                "scale": EXPECTED_SCALE,
                "accounts_count": EXPECTED_ACCOUNTS,
                "branches_count": EXPECTED_SCALE,
                "working_pages": pre["working_pages"],
                "source_resident_buffers_target": pre["source_buffers"],
            },
            "topology": {
                "workers": list(WORKERS),
                "source_worker": pre["source_worker"],
                "opposite_worker": pre["opposite_worker"],
            },
            "timing_scope": dict(TIMING_SCOPE),
            "pairs": [],
            "post_run": {
                "journal_primary_only": False,
                "primary_unchanged": False,
                "vx_single_running_primary": False,
                "cleanup_errors_count": 0,
            },
            "summary": None,
        }

        primary_err: BaseException | None = None
        try:
            writer.write(report)
            src_name = pre["src"]["name"]
            src_pm = pre["src"]["postmaster_start_time"]

            seen_points: set[str] = set()
            for pair_index in range(1, self.pairs + 1):
                _check_worker_storage(self._inventory("node", TIMEOUT_VX_S))
                order = order_for_pair(pair_index)
                snap_name = f"cp-{self.run_tag}-p{pair_index:02d}-snap"
                self.owned_snapshots.append(snap_name)
                self.owned_names.add(snap_name)

                t_s0 = self.clock_ns()
                snap_rep = self._wb_json(
                    [
                        "snapshot",
                        src_name,
                        "--name",
                        snap_name,
                        "--checkpoint",
                        "true",
                        "--pin",
                        "true",
                        "--drain-ms",
                        "3000",
                    ],
                    timeout_s=TIMEOUT_SNAPSHOT_S,
                    label="wb_snapshot",
                )
                t_s1 = self.clock_ns()
                snap_wall_ms = _elapsed_ms(t_s0, t_s1, "wb_snapshot")

                snap_rec = snap_rep.get("snapshot")
                if not isinstance(snap_rec, dict):
                    raise CrossPerfError("snapshot_invalid", "missing snapshot record")
                _require(
                    snap_rec.get("pinned") is True
                    and snap_rec.get("postmaster_start_time") == src_pm
                    and _is_exact_int(snap_rec.get("resident_buffers_target"))
                    and snap_rec["resident_buffers_target"] >= pre["working_pages"],
                    "snapshot verification failed",
                    code="snapshot_invalid",
                )
                snap_timings: dict[str, int] = {}
                for tkey in ("prepare_ms", "checkpoint_ms", "capture_ms", "pin_ms", "total_ms"):
                    val = snap_rep.get(tkey)
                    _require(
                        _is_exact_int(val) and val >= 0,
                        f"snapshot timing {tkey} invalid",
                        code="snapshot_bad_timings",
                    )
                    snap_timings[tkey] = val

                point_id = snap_rec.get("point_id")
                _require(isinstance(point_id, str) and bool(point_id) and point_id not in seen_points
                         and snap_rec.get("name") == snap_name and snap_rec.get("source_name") == src_name,
                         "expected a fresh Point from the primary", code="point_identity_mismatch")
                seen_points.add(point_id)
                replication_ms = self._wait_for_replicas(point_id, pre["src"]["machine_id"])
                arm_results: list[dict[str, Any]] = []
                for arm_index, placement in enumerate(placements_for_order(order)):
                    arm_results.append(
                        self._run_arm(
                            pre,
                            snap_name,
                            snap_rec["postmaster_start_time"],
                            pair_index,
                            arm_index,
                            placement,
                        )
                    )

                self._wb_rm(snap_name, label="wb_rm_snapshot")
                if snap_name in self.owned_snapshots:
                    self.owned_snapshots.remove(snap_name)

                post_pair_status = self._wb_json(
                    ["status"], timeout_s=TIMEOUT_STATUS_S, label="wb_status_post_pair"
                )
                _require(
                    post_pair_status.get("branches") == []
                    and post_pair_status.get("snapshots") == []
                    and post_pair_status.get("incomplete_ops") == [],
                    "journal not clean after pair teardown",
                    code="post_pair_journal_dirty",
                )

                pair_entry = {
                    "pair": pair_index,
                    "order": order,
                    "snapshot": {
                        "fresh_point_seq": pair_index,
                        "resident_workers": list(WORKERS),
                        "replication_wait_ms": replication_ms,
                        "wall_ms": snap_wall_ms,
                        "prepare_ms": snap_timings["prepare_ms"],
                        "checkpoint_ms": snap_timings["checkpoint_ms"],
                        "capture_ms": snap_timings["capture_ms"],
                        "pin_ms": snap_timings["pin_ms"],
                        "total_ms": snap_timings["total_ms"],
                        "pinned": True,
                        "resident_buffers_target": snap_rec["resident_buffers_target"],
                        "postmaster_matches_source": True,
                    },
                    "arms": arm_results,
                }
                report["pairs"].append(pair_entry)
                report["completed_pairs"] = len(report["pairs"])
                report["summary"] = compute_summary(report["pairs"])
                writer.write(report)
        except BaseException as exc:
            primary_err = exc
        finally:
            post_run = self._cleanup_owned_and_verify(pre)
            report["post_run"] = post_run
            report["completed_pairs"] = len(report["pairs"])
            report["summary"] = compute_summary(report["pairs"])
            clean_ok = (
                post_run["journal_primary_only"] is True
                and post_run["primary_unchanged"] is True
                and post_run["vx_single_running_primary"] is True
                and post_run["cleanup_errors_count"] == 0
            )
            if primary_err is None and clean_ok and report["completed_pairs"] == self.pairs:
                report["complete"] = True
                report["incomplete_reason"] = None
            else:
                report["complete"] = False
                if isinstance(primary_err, CrossPerfError):
                    report["incomplete_reason"] = primary_err.code
                elif isinstance(primary_err, KeyboardInterrupt):
                    report["incomplete_reason"] = "interrupted"
                elif primary_err is not None:
                    report["incomplete_reason"] = "runtime_error"
                elif not clean_ok:
                    report["incomplete_reason"] = "post_run_verification_failed"
                else:
                    report["incomplete_reason"] = "incomplete_pairs"
            try:
                writer.write(report)
            finally:
                writer.close()

        if primary_err is not None:
            raise primary_err
        if not report["complete"]:
            raise CrossPerfError(
                report["incomplete_reason"] or "incomplete_run",
                f"cross-worker benchmark incomplete ({report['incomplete_reason']})",
            )
        verify_report(report)
        return report


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", help="Path to the warmbranch coordinator binary")
    parser.add_argument("--out", type=Path, help="Output path for the sanitized JSON report")
    parser.add_argument(
        "--pairs",
        type=int,
        default=None,
        help="Positive even number of alternating same/opposite worker pairs (default: 6)",
    )
    parser.add_argument(
        "--verify",
        type=Path,
        default=None,
        help="Verify a saved report JSON file offline without touching any cluster",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.verify is not None:
        if args.binary is not None or args.out is not None or args.pairs is not None:
            parser.error("--verify cannot be combined with --binary, --out, or --pairs")
        try:
            summary = verify_file(args.verify)
        except VerificationError as exc:
            print(f"FAIL: {exc}", file=sys.stderr)
            return 1
        print(
            "PASS: "
            f"pairs={summary['pairs']} "
            f"source={summary['source_worker']} "
            f"opposite={summary['opposite_worker']} "
            f"same_branch_median_ms={summary['same_branch_median_ms']:.2f} "
            f"opposite_branch_median_ms={summary['opposite_branch_median_ms']:.2f} "
            f"same_first_sql_median_ms={summary['same_first_sql_median_ms']:.2f} "
            f"opposite_first_sql_median_ms={summary['opposite_first_sql_median_ms']:.2f}"
        )
        return 0

    if not args.binary or args.out is None:
        parser.error("run mode requires --binary and --out")

    pairs = 6 if args.pairs is None else args.pairs
    try:
        runner = CrossPerfRunner(args.binary, args.out, pairs)
        report = runner.run()
    except (CrossPerfError, VerificationError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        print("ERROR: interrupted", file=sys.stderr)
        return 130

    same_b = report["summary"]["same"]["branch_wall_ms"]["median"]
    opp_b = report["summary"]["opposite"]["branch_wall_ms"]["median"]
    same_q = report["summary"]["same"]["first_sql_wall_ms"]["median"]
    opp_q = report["summary"]["opposite"]["first_sql_wall_ms"]["median"]
    print(
        "OK: "
        f"pairs={report['completed_pairs']} "
        f"same_branch_median_ms={same_b:.2f} "
        f"opposite_branch_median_ms={opp_b:.2f} "
        f"same_first_sql_median_ms={same_q:.2f} "
        f"opposite_first_sql_median_ms={opp_q:.2f}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
