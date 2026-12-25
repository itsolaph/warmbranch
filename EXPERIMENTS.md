# WarmBranch lab

[Results and method](README.md#the-first-query-then-the-same-query-again) distinguish the 30-pair series, the two transaction tests and the 32-guest memory experiment. [Write pressure and paired placement](benchmarks/scale/README.md) have separate datasets and baselines. The original single-worker runs predate this suite. Use a fresh directory for new output so the checked-in evidence stays intact.

Use disposable clusters and private output directories. Set `WARMBRANCH_DB` to a new journal per experiment. The proxy and CLI must share it. Keep credentials, `status --json`, journal files, logs, host names and raw error reports private. Never use `reconcile` against a shared journal while another operation is active.

## Check the recorded evidence offline

```sh
python3 benchmarks/verify.py
python3 benchmarks/density32/verify.py
python3 benchmarks/scale/verify.py
cargo test --workspace --locked
cargo test --locked -p warmbranch --lib --features fault-injection journal::tests::crash_boundary_keeps_durable_intent
cargo build --release --locked -p warmbranch
python3 tests/offline_evidence.py --binary target/release/warmbranch
```

The `offline_evidence.py` check compares both earlier single-run JSON files against the README and exercises the real CLI with a synthetic SQLite fixture. The Rust crash test starts a child at each journal boundary, checks its exit code and reopens the file to verify the saved intent. It does not operate on a VM.

## Read the journal offline

```sh
warmbranch lineage --once
warmbranch lineage --filter main
```

No control plane is required. The view reads sources, snapshots, children and unfinished operations from a single SQLite transaction. A journal entry describes recorded state, not a liveness probe. In a terminal, enter `j` or `k` to move, `d` for details, `/text` to filter, `c` to clear, `w` to switch width, `r` to refresh and `q` to exit. Press Enter after each command. Noninteractive output takes one snapshot.

## Paired trials

On an idle, dedicated worker, prepare a single source using the stock image and the default settings in the README. No application writers should be connected. Use a fresh output filename.

```sh
warmbranch init-source main --seed-pgbench-scale 15 --prewarm
warmbranch series --source main --scale 15 --rounds 30 --out paired.json
```

The series uses a single checkpointed Point. Odd rounds run warm first; even rounds reverse the order. Each arm gets new disk copies. The timer starts at copy dispatch and stops at the same successful TCP SQL probe. Warm verification and publication are reported separately. `first_lookup_5k` and `second_lookup_5k` are query execution times. Neither is a boot measurement.

Inspect `complete`, `requested_rounds`, `completed_rounds`, `cleanup_errors` and raw `trials` before using the summary. Require 30 valid pairs, 15 per order, with a preserved warm postmaster and a different cold postmaster. Report both orders, not just the pooled median. P95 uses nearest rank. The paired ratio is cold Q1 divided by warm Q1 within a round. Do not silently combine partial runs or exclude slow trials. Remove the source after the last experiment.

## Placement and transaction isolation

Use two healthy workers sharing a storage pool with matching services. A local file pool on one host is not a multi-worker experiment. On a dedicated source, choose a target different from the actual source worker. `--on` waits for `Pinned.on` to include the named worker, requests that worker, and checks the running machine. `pin_wait_ms` measures the remaining wait, not total replication time.

```sh
warmbranch snapshot main --name base --pin true
warmbranch branch base --as other --on "$TARGET_WORKER"
warmbranch lineage --once
warmbranch rm other
warmbranch rm base
```

For the stronger test, use a clean journal containing just the source. Run `warmbranch serve` separately, set `PGPASSWORD` for this disposable database, and provide a local `psql`. Build the fault binary separately from the normal binary:

```sh
cargo build --release --locked -p warmbranch
cargo build --release --locked -p warmbranch --features fault-injection --target-dir target/fault
python3 tests/live_consistency.py --binary target/release/warmbranch --fault-binary target/fault/release/warmbranch --on "$TARGET_WORKER"
```

Without `--on`, the harness checks transaction behavior, not cross-worker placement. It holds an uncommitted transfer through capture, commits on the parent, checks the child still sees the original balances, verifies rollback and independent writes, then reconnects through SQL after hibernation. A write with a lock timeout checks that no inherited writer blocks the fork. A start hook may have terminated it before verification.

The lab binary exits with code 86 immediately after writing each selected WAL state: `POINT_CREATED`, `DISK_ALLOCATED`, `MACHINE_CREATED`. The normal binary must reconcile exactly the expected resources, leave the parent usable, and report no pending work on a second pass. These boundaries do not cover arbitrary host crashes or a remote RPC that succeeds before its ID reaches the journal.

## Memory pressure at 16 and 32 running guests

Start with one empty, dedicated worker, a new journal and a private `PGPASSWORD` for the lab databases. Budget for the source plus all independent guests, operating system, Virtax and the storage pool. Stop if the worker lacks capacity. For the [recorded Linux sampling method](benchmarks/density32/README.md), pin the SSH host key, set `WORKER_ALIAS` to that trusted worker and enable explicit guest page-out telemetry first. Both runs below use separate journals.

```sh
export WARMBRANCH_DB="$PWD/forks.db"
warmbranch density --branches 32 --worker-ssh "$WORKER_ALIAS" --out fork-first.json
# Confirm teardown before changing journals.
export WARMBRANCH_DB="$PWD/independent.db"
warmbranch density --branches 32 --independent-first --worker-ssh "$WORKER_ALIAS" --out independent-first.json
```

Both arms keep the same source and pinned Point alive. Each additional guest has one vCPU, 384 MiB of guest memory, a 112 MB PostgreSQL buffer pool and a scale-4 dataset. The comparison is between running forks and independently initialized, prewarmed databases. Provisioning is sequential; the guests coexist at each plateau. This is not a concurrent branch-creation throughput test.

For the alternative control-plane method, omit `--worker-ssh` from both commands. At each plateau, compare the median of three changed `memory_in_use` observations against the arm's own source-only baseline. Require the expected `memory_given`, no paged-out guest memory, matched buffers at creation and all guests running. There is no heartbeat sequence in the member response; only distinct readings are counted within a plateau, so the estimator may exclude a steady plateau. A timeout is inconclusive. Keep negative deltas. Compare both orders and disclose drift. [Virtax worker memory in use](https://docs.virtax.dev/setup/monitoring) is whole-worker pressure, not a physical CoW page count. Without measured results, do not claim a saving.

If cluster telemetry stalls, do not count an unchanged heartbeat as another observation. For a separate Linux run, add `--worker-ssh <trusted-alias>` to **both** commands. Pin that worker's SSH host key before starting. Each sample runs the same read-only command over SSH, checks the worker address and total RAM, requires no OS swap and records `MemTotal - MemAvailable` plus the raw counters. This includes the SSH probe and other host activity. Both methods still require three distinct values, the expected guest allocation and explicit zero `memory_put_away` telemetry. A worker without a configured put-away file may omit that field; missing is not zero. Do not pool the two methods.

After each run, verify the journal and the actual machine, Point, disk and network inventories against the initial state. A green local test suite cannot substitute for this check.

## Write pressure on 32 forks

[Five recorded waves, 32 writers and both memory baselines](benchmarks/scale/README.md#when-all-32-forks-write) · [Raw trace](benchmarks/scale/writes.json)

Use a **disposable** isolated worker, a fresh private journal, an empty cluster and a running `warmbranch serve` on that journal. Supply `WARMBRANCH_DB`, `PGPASSWORD`, `PSQL` and the worker SSH alias privately. Configure worker page-out telemetry and disable OS swap. Establish the alias against the actual worker before measuring. Create a prewarmed `primary` using the same guest settings as the density run (scale 4, one vCPU, 384 MiB, 112 MB shared buffers, 1 GiB disk). Use the source password for the SQL sessions. Keep the source and its Point alive throughout.

```sh
python3 tests/write_pressure.py --binary "$WB" --worker-ssh "$WORKER" --out writes.json
python3 tests/write_pressure.py --verify writes.json
```

Each fork updates the same account keys but writes its own integer marker. Five disjoint ranges bring cumulative coverage to 1%, 10%, 25%, 50% and 100% of the 400,000 accounts in **each** fork. A transaction stays open after its update until all 32 clients report success. The client checks the transaction ID on the same connection again before commit. This tests overlapping transactions, not 32 CPUs executing instructions in parallel. The source must remain unchanged during the barrier and after commit. A full scan checks every marker and the untouched suffix after each wave.

Each trace row contains the client start offset, update acknowledgment offset, affected rows, start of the transaction recheck and commit acknowledgment offset. Offsets are monotonic nanoseconds relative to that wave. Wall time includes transport, waiting for the slowest client and checking the source. It is not engine-only execution time. Memory samples contain guest count, total KiB, available KiB, swap capacity in KiB, reported page-out bytes and a flag for changes in worker counters since the first reading. The worker exposes no heartbeat sequence number. Fresh Linux readings do not establish heartbeat freshness. Zero reported page-out at these checkpoints cannot exclude stale telemetry or paging between samples. The report uses the median of three readings per checkpoint. Compare with both the source and the connected but idle fleet. Row coverage is **not** a percentage of physical pages copied: PostgreSQL buffers, the WAL, indexes, file cache, the verification reads and other worker activity can all affect the measurement.

After the experiment, check the journal, remove the disposable source and confirm empty machine, Point, disk and network inventories. A partial result or missing telemetry is not a successful run.

## Paired placement timings

[Six recorded pairs, including both order splits](benchmarks/scale/README.md#when-the-fork-runs-on-a-peer) · [Raw trace](benchmarks/scale/placement.json)

Use a separate two-worker cluster on shared storage. Before creating anything, confirm enough pool capacity on both workers, including reserve and per-worker allocation. Use a fresh private journal and a single prewarmed scale-15 `primary`. Start the proxy. Privately set `WB_WORKER_0` and `WB_WORKER_1` to distinct pinned SSH aliases mapped to the corresponding Virtax worker roles. Confirm both mappings before collecting resource samples.

```sh
python3 tests/cross_perf.py --binary "$WB" --pairs 6 --out placement-perf.json
python3 tests/cross_perf.py --verify placement-perf.json
```

The shared pool and the workers' local storage serve different purposes. For this protocol provision at least 80 GiB on each worker's local storage volume and check free space after setup. Before each capture the runner requires positive `poolFree` and at least 32 GiB of `disk - diskUsed` per worker. This floor is a conservative experiment policy, not a Virtax limit or proof of residency.

Schema 2 measures **already replicated** Points. `pin_ms` times the pin request. `replication_wait_ms` separately times the wait after the snapshot command for both named workers in `Pinned.on` on the exact new Point. It includes polling overhead, not a branch or query. A temporary space warning may clear; a missing copy after 120 seconds stops the run before an arm starts. Do not compare branch times with earlier trials that charged the first arm for replication. Each branch still checks the requested worker and actual running placement.

Each pair uses a new pinned Point and runs one arm on the source worker and the other on its peer. Alternate which runs first. Remove each child before creating the next. Check actual placement, identity, postmaster continuity, the 5,000-key index plan and isolated writes. Branch command wall time and first SQL client wall time include client overhead; PostgreSQL execution time excludes client startup. Report the two orders separately as well as together: the first arm may change Point residency or warm the worker. These timings do not isolate network transfer. Per-worker Linux memory differences are point samples, not peaks or private page counts. Reject incomplete pairs and verify that only the source remains before final teardown.
