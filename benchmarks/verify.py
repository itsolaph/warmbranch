"""Recompute the documented query comparisons and check the exported lab outcomes."""
from hashlib import sha256
import json
from math import ceil, isclose
from pathlib import Path
from statistics import median

BASE = Path(__file__).resolve().parent


def check(ok, label):
    if not ok:
        raise ValueError(label)


def main():
    raw = (BASE / "paired.json").read_bytes()
    check(sha256(raw).hexdigest() == "7cef997868caf2f9dd5e7b056c6bf660f87d78afac3c726160fcf42293f3356d",
          "paired.json differs from the original export")
    doc = json.loads(raw)
    pairs = doc["trials"]
    check(doc["complete"] and not doc["cleanup_errors"] and not doc["incomplete_reason"], "incomplete run")
    check(len(pairs) == doc["requested_rounds"] == doc["completed_rounds"] == 30, "pair count")
    check(doc["scale"] == 15 and doc["source_settings"]["source_buffers"] == 28717, "workload")
    arms = ("warm_branch", "cold_disk_branch")
    first, repeat = "first_lookup_5k", "second_lookup_5k"
    ratios = []
    for i, pair in enumerate(pairs, 1):
        order = "warm_first" if i % 2 else "cold_first"
        check(pair["round"] == i and pair["order"] == order, f"order at {i}")
        warm, disk = (pair[key] for key in arms)
        for arm, preserved, pages, reads in ((warm, True, 28717, 0), (disk, False, 0, 8776)):
            check(arm["postmaster_preserved"] is preserved, f"postmaster at {i}")
            check(arm["buffers_before_first_query"] == pages, f"buffers at {i}")
            check(arm[first]["shared_read"] == reads and arm[repeat]["shared_read"] == 0, f"reads at {i}")
        check(0 < warm[first]["execution_ms"] < disk[first]["execution_ms"], f"first query at {i}")
        check(0 < disk[repeat]["execution_ms"] < warm[repeat]["execution_ms"], f"repeat at {i}")
        ratio = disk[first]["execution_ms"] / warm[first]["execution_ms"]
        check(isclose(ratio, pair["paired_q1_speedup"]), f"ratio at {i}")
        ratios.append(ratio)

    readme = (BASE.parent / "README.md").read_text(encoding="utf-8").replace("**", "")
    for name, query in (("First query", first), ("Same keys again", repeat)):
        distributions = [sorted(p[arm][query]["execution_ms"] for p in pairs) for arm in arms]
        values = [fn(series) for fn in (median, lambda s: s[ceil(0.95 * len(s)) - 1])
                  for series in distributions]
        row = " | ".join([name] + [f"{v:,.1f} ms" for v in values])
        check(row in readme, name + " table")
        print(row)
    for label, group in (("overall", ratios), ("warm_first", ratios[::2]), ("cold_first", ratios[1::2])):
        summary = doc["summary"] if label == "overall" else doc["summary_by_order"][label]
        check(isclose(median(group), summary["paired_q1_speedup"]["median"]), label)
        result = f"{median(group):.2f}×"
        check(result in readme, label + " ratio")
        print(label, len(group), result)

    for name, cross in (("single-worker", False), ("two-workers", True)):
        report = json.loads((BASE / (name + ".json")).read_bytes())
        check(report["cross_worker"] is cross and report["identity_verified"] and
              report["postmaster_preserved"], name + " identity")
        check(report["initial"] == report["child_after_rollback"] == [100, 100], name + " rollback")
        check(report["parent_after_commit"] == [70, 130] and report["child_after_wake"] == [120, 80], name)
        faults = report["faults"]
        check([f["exit_after"] for f in faults] == ["POINT_CREATED", "DISK_ALLOCATED", "MACHINE_CREATED"], name)
        check(all(f["pending_after_second_reconcile"] == 0 for f in faults), name + " recovery")
    observations = (BASE / "placement.jsonl").read_bytes().splitlines()
    check(json.loads(observations[-1]) == {"guests": 2, "running": 2, "distinct_workers": 2}, "placement")
    print("PASS: 30 first-query wins for forks, 30 repeat wins for disk copies; both consistency reports")


if __name__ == "__main__":
    main()
