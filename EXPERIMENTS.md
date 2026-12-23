# WarmBranch lab

[Results and method](README.md#the-first-query-then-the-same-query-again) distinguish the 30-pair series, the two transaction tests and the 32-guest memory experiment. The original single-worker runs predate this suite. Use a fresh directory for new output so the checked-in evidence stays intact.

Use disposable clusters and private output directories. Set `WARMBRANCH_DB` to a new journal per experiment. The proxy and CLI must share it. Keep credentials, `status --json`, journal files, logs, host names and raw error reports private. Never use `reconcile` against a shared journal while another operation is active.

## Check the recorded evidence offline

```sh
python3 benchmarks/verify.py
python3 benchmarks/density32/verify.py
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