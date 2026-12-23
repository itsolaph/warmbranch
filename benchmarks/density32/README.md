# WarmBranch: 32 additional databases

This is a new, private laboratory measurement, not a replacement for the competition entry. Each comparison held one prewarmed PostgreSQL source and its pinned snapshot. At the largest checkpoint, 32 additional guests were running simultaneously alongside the source, not 32 sequential starts with intervening teardown. The two groups were provisioned separately, never all 64 at once.

## What changed

The previous 16 GiB attempt did not complete the independent group at 32. Both orders were rerun from scratch on a single worker with 4 vCPUs and 32 GiB provisioned RAM. The new run also used a larger guest page-out threshold (28 GiB). There was no guest page-out in the measurements. The larger worker addresses capacity headroom, but this is not a controlled diagnosis of the previous timeout. The data below are not comparable as absolute memory measurements to results from the smaller worker.

Each guest: 1 vCPU, 384 MiB RAM, PostgreSQL 17, shared_buffers 112 MB, pgbench scale 4. Provisioning was sequential. The CLI checked a writable preserved postmaster on each fork, matching prewarmed target buffers, and all expected guests Running on the source worker at each checkpoint. This is not a concurrent SQL throughput test.

## Additional whole-worker memory used

| Order | Additional guests | Fork delta (MiB) | Independent delta (MiB) | Lower delta |
|---|---:|---:|---:|---:|
| independent first | 1 | 28.65 | 504.21 | 94.32% |
| independent first | 2 | 49.31 | 1,014.90 | 95.14% |
| independent first | 4 | 105.46 | 1,863.32 | 94.34% |
| independent first | 8 | 226.64 | 3,621.87 | 93.74% |
| independent first | 16 | 491.28 | 7,074.07 | 93.06% |
| independent first | 32 | 976.73 | 13,674.35 | 92.86% |
| fork first | 1 | 15.43 | 465.32 | 96.68% |
| fork first | 2 | 42.55 | 871.89 | 95.12% |
| fork first | 4 | 102.85 | 1,663.36 | 93.82% |
| fork first | 8 | 220.63 | 3,346.51 | 93.41% |
| fork first | 16 | 454.14 | 6,489.60 | 93.00% |
| fork first | 32 | 976.95 | 12,873.10 | 92.41% |

The primary measure is the median of three distinct Linux MemTotal minus MemAvailable readings at each plateau, less the corresponding source-only median for that group. The difference is 100 × (1 − fork delta / independent delta). This includes OS and sampler activity. It is not a count of physically shared pages, a reduction in allocated guest RAM or a billing estimate. Each order is one experiment, not a confidence interval.

## Verification

Extract this archive and run `python3 verify.py` with Python 3.10 or later. The verifier checks report hashes, counters, sample freshness, swap, allocation, order, checkpoints and journal summaries. `density.rs` is the coordinator measurement source, not a standalone program. `run.json` records the local Git revision and retained executable hash. The journal fields in `remaining` are sources, snapshots, branches and non-committed operations. The trace files contain periodic redacted observations, not the primary pressure samples. Trace time is relative to each observer start. Arm windows come from the journal commit times of the first and last additional guest in each group. The observer counts running guests and distinct workers, not guest IDs. The journal verifies 65 distinct guest creations per order, not a per-sample identity trace. In each trace, the first peak corresponds to the first group named by the file; after teardown to one source, the second peak corresponds to the other group. Host identifiers, network addresses, credentials and raw journals are omitted.
