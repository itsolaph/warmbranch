# What changes when forks write or move to a peer?

Two runs answer different questions. The first keeps 32 forks on one worker and changes their data. The second creates one child at a time and changes where it runs. Neither reuses the [idle density measurements](../density32/README.md).

From the repository root, run the checks with Python 3.10 or newer. No cluster, credentials or third-party packages are needed.

```sh
python3 benchmarks/scale/verify.py
```

The verifier checks record and collector hashes, then calls both collectors in offline verification mode. It checks the exported observations, not the machines that produced them. The CLI digests identify the measured executables; a local rebuild is not expected to have the same digest.

## When all 32 forks write

On each fork we set the balance of account 1 to that fork's number. At the end, account 1 read `1` on the first fork, `32` on the last and `0` on the source. The live check scanned all 400,000 accounts on every fork after every wave: each changed prefix had to contain the right marker, and the remaining balances had to be zero.

The 32 clients updated disjoint ranges **between waves**, but the **same keys across forks**. We held each transaction open until all updates had returned, checked the source, rechecked each transaction ID on its original connection and committed. The last update acknowledgment preceded the first transaction recheck in every wave. The trace establishes overlap, not simultaneous CPU execution.

| Cumulative coverage per fork | New account IDs per fork | Rows updated this wave, all forks | Through last commit | Δ vs idle fleet | Δ vs source alone |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1% | 1–4,000 | 128,000 | 1.75 s | 273.48 MiB | 1,223.41 MiB |
| 10% | 4,001–40,000 | 1,152,000 | 11.77 s | 1,503.43 MiB | 2,453.36 MiB |
| 25% | 40,001–100,000 | 1,920,000 | 17.28 s | 3,525.43 MiB | 4,475.36 MiB |
| 50% | 100,001–200,000 | 3,200,000 | 31.47 s | 6,456.45 MiB | 7,406.38 MiB |
| 100% | 200,001–400,000 | 6,400,000 | 46.02 s | 8,151.67 MiB | 9,101.60 MiB |

**160 commits, 12,800,000 row updates.** The source balance sum remained zero before and after each wave's commits. The trace stores the affected counts, transaction timing offsets, per-fork sums and both source checks, not the individual rows. Wall time includes client coordination and the pending source check, not the post-commit scans.

The source used `pgbench` scale 4. Both memory columns use the same whole-worker checkpoint, the median of three Linux `MemTotal − MemAvailable` samples, minus different baselines from **this run**. The idle baseline includes the source, 32 forks and connected clients. The readings include the OS, file cache, checks and WAL. The worker counters did not establish heartbeat freshness, so zero reported page-out is not proof that paging never occurred. There was no independent-database write control. Do not read these deltas as private pages, disk savings or a savings percentage.

[Raw write trace](writes.json) · [Revision and digests](writes-version.json) · [Collector and checks](../../tests/write_pressure.py) · [Run the protocol](../../EXPERIMENTS.md#write-pressure-on-32-forks)

## When the fork runs on a peer

The scale-15 source held 1.5 million accounts. Each pair took a new Point, waited for both named copies, and then created and removed one child on each worker in alternating order. Both children inherited the same Point; the source stayed on its original worker.

**Read the clocks separately.** After the snapshot command returned, the wait for both copies took a median **28.019 s** (range 26.780–43.516 s). This includes polling. Only then did the branch clock start. The first SQL call includes client startup; PostgreSQL execution is part of that call. Do not add those two SQL columns together.

| Pair | First placement | Wait for both copies (s) | Branch on source worker (ms) | Branch on peer (ms) |
| ---: | --- | ---: | ---: | ---: |
| 1 | Source | 43.516 | 967 | 2,200 |
| 2 | Peer | 26.780 | 986 | 1,568 |
| 3 | Source | 28.325 | 1,008 | 1,541 |
| 4 | Peer | 27.260 | 969 | 1,596 |
| 5 | Source | 28.218 | 1,024 | 1,605 |
| 6 | Peer | 27.820 | 980 | 1,650 |

| Medians from unrounded observations (ms) | Pairs | Branch: source / peer | First SQL call: source / peer | PostgreSQL execution: source / peer |
| --- | ---: | ---: | ---: | ---: |
| Source first | 3 | 1,007.84 / 1,604.78 | 881.72 / 835.72 | 503.51 / 486.87 |
| Peer first | 3 | 979.61 / 1,595.91 | 817.89 / 898.31 | 506.00 / 503.78 |
| All | 6 | 982.78 / 1,600.35 | 838.72 / 847.75 | 503.73 / 497.66 |

The peer branch took longer in all six pairs. All 12 children ran where requested, preserved the source postmaster timestamp, reported 28,717 cached target pages and executed the 5,000-key query with zero PostgreSQL shared reads. Each child wrote and read back its own marker for account 1. The source still returned the original balance for that account. This compares two warm placements. The small SQL timing difference does not establish a faster query on a peer. The extra wait is not a pure network transfer measurement.

**Operator notes, outside the exported trace.** The two workers used shared storage and each had a 100 GB local disk (`pd-standard`). Two earlier attempts timed out before completing a pair. They contribute no timings here. This run changed local storage and checked both copies before starting either arm, so it does not establish which change resolved the timeouts.

[Raw placement trace](placement.json) · [Revision and digests](placement-version.json) · [Collector and checks](../../tests/cross_perf.py) · [Run the protocol](../../EXPERIMENTS.md#paired-placement-timings)
