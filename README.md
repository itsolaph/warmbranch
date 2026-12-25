# WarmBranch

Fork a running PostgreSQL 17 database on [Virtax](https://github.com/boxd-sh/virtax). Each branch gets its own writable data and starts with the source's populated `shared_buffers`. PostgreSQL runs unmodified.

[![Watch the demo: one row, two balances. Fork PostgreSQL, keep the cache, and change the data.](demo/cover.png)](demo/WarmBranch.mp4)

[Watch the 89-second demo](demo/WarmBranch.mp4) · [English captions](demo/WarmBranch.en.srt) · [Verify offline](#verify-the-results-offline) · [Run it yourself](#how-to-run) · [Correctness limits](CORRECTNESS.md)

**One row, two balances.** In the demo we change the same account to `777` on `main` and `-333` on `exp-1`. A second read on `main` still returns `777`. We hibernate the branch, then connect with `psql`. The connection wakes it. The row still reads `-333`, and the branch reports **28,717 cached pages** for the table and its primary key.

The opening replays a recorded session with shorter waits. At **0:53**, the video switches to a separate query benchmark. At **1:11**, it switches to a smaller workload to compare 32 running branches with 32 independently initialized databases. The [write and cross-worker tests](benchmarks/scale/README.md) below were recorded separately and are not in the video.

## The first query, then the same query again

One SQL statement looks up 5,000 deterministic keys. We ran it twice on each fresh fork and each fresh disk copy. Both started from the same snapshot. Across [30 pairs](benchmarks/paired.json), the fork won every first query. **The disk copy won every repeat.**

| PostgreSQL execution time | Fork median | Disk median | Fork p95 | Disk p95 |
| --- | ---: | ---: | ---: | ---: |
| First query | **486.3 ms** | 2,082.2 ms | 506.0 ms | 2,152.6 ms |
| Same keys again | 36.8 ms | **24.7 ms** | 43.5 ms | 30.8 ms |

The median first-query speedup was **4.34×**. We divided disk time by fork time **within each pair**, then took the median of those 30 ratios. The 15 fork-first pairs gave 4.25× and the 15 disk-first pairs gave 4.34×. The times exclude VM boot, branch creation and client startup.

The fork started with 28,717 target pages in PostgreSQL shared buffers, the disk copy with zero. The first query recorded 0 versus 8,776 PostgreSQL shared reads. Both repeats recorded zero. Those counters measure blocks brought into shared buffers, not physical device I/O. They do not explain the entire timing difference.

This was one PostgreSQL 17.12 setup, one source and one snapshot, with `pgbench` scale 15 and `shared_buffers=512MB`. The test measures the first read on a new branch, not sustained application performance.

## How much RAM did 32 more databases add?

We kept **one source plus 32 additional guests** running on one worker. We created guests one at a time and sampled memory while they coexisted. We removed the group before starting the other one, then repeated the experiment in reverse order.

| First group tested | 32 forks | 32 independent databases | Lower increase with forks |
| --- | ---: | ---: | ---: |
| [Independent](benchmarks/density32/independent-first.json) | 976.73 MiB | 13,674.35 MiB | **92.86%** |
| [Forks](benchmarks/density32/fork-first.json) | 976.95 MiB | 12,873.10 MiB | **92.41%** |

Each number is the increase in whole-worker memory use above that group's source-only baseline. We took the median of three Linux `MemTotal − MemAvailable` readings at each checkpoint and subtracted the baseline median. This includes OS and sampling activity. It does not count physically shared pages, measure throughput under concurrent writes or predict a bill.

This test used a 4-vCPU, 32 GiB worker, `pgbench` scale 4 and 384 MiB per guest. An earlier attempt on a smaller worker did not complete. Both orders above started from scratch. [All checkpoints, sampling method and limits](benchmarks/density32/README.md) · [Placement traces: independent first](benchmarks/density32/independent-trace.json) / [forks first](benchmarks/density32/fork-trace.json)

## What if every fork writes to the same rows?

In a [separate run](benchmarks/scale/README.md#when-all-32-forks-write), each of 32 forks updated the same account IDs with its own balance. We held every transaction open until all 32 clients had acknowledged the update, then checked the source before releasing the commits. After five waves, each fork had changed all 400,000 accounts. **160 transactions committed, 12.8 million rows updated across the forks, no change to the source balances.**

The idle figure above does not describe a busy fleet. At full coverage, whole-worker memory use was **8,152 MiB above the connected idle fleet** and **9,102 MiB above the source alone**. We did not run the same writes against 32 independent databases, so there is no write-load savings percentage.

## What if the branch runs on another worker?

Each of [six pairs](benchmarks/scale/README.md#when-the-fork-runs-on-a-peer) started from a fresh Point. We waited for both workers to hold it before timing either branch. That **additional wait took 28.019 seconds at the median**. It is separate from the branch times below.

| Median per placement | Source worker | Other worker |
| --- | ---: | ---: |
| Branch command after replication | 982.78 ms | 1,600.35 ms |
| First SQL call including client startup | 838.72 ms | 847.75 ms |
| PostgreSQL execution within that call | 503.73 ms | 497.66 ms |

The other worker took longer to create a branch in all six pairs. All 12 branches reported 28,717 target pages in shared buffers, zero PostgreSQL shared reads for the measured query, and independent balances for account 1. These results compare two warm placements, not a warm fork against a cold copy. A caller starting from a new snapshot must also budget for replication.

## Verify the results offline

From the repository root, with Python 3.10 or newer, no cluster or third-party packages:

```sh
python3 benchmarks/verify.py
python3 benchmarks/density32/verify.py
python3 benchmarks/scale/verify.py
```

The first command recomputes the query results and checks the recorded transaction and recovery outcomes. The second verifies the memory report hashes, sample counters, both orders and placement traces. The third checks the [write and placement records](benchmarks/scale/README.md), their collector hashes and the timing summaries. These commands check the exported evidence, not the original machines. See [EXPERIMENTS.md](EXPERIMENTS.md) to run new trials.

### What happens to an open transaction?

We took a snapshot during an uncommitted transfer. The parent committed balances of `70 / 130`. The child saw `100 / 100` after rollback, wrote `120 / 80`, and kept those values through hibernation and wake. We also stopped the coordinator after creating a Point, allocating disks and creating a machine in separate fault tests. A second `reconcile` found no pending operations at each boundary.

[Single-worker report](benchmarks/single-worker.json) · [Two-worker report](benchmarks/two-workers.json) · [Placement samples](benchmarks/placement.jsonl) · [Test harness](tests/live_consistency.py)

The earlier two-worker transaction result is a correctness check, not a speed comparison. It followed a failed attempt and a storage-pool resize. The recorded replay used `a8157ec`, the paired series `6aebeee`, the transaction tests `b50b08b` and the 32-guest experiment `7702a0b`.

### Earlier single-worker measurements

These individual runs measured the fork first. They are separate from the 30 pairs above.

| Single-worker run | First query: warm / disk | Repeat: warm / disk | First-query shared reads: warm / disk |
| --- | ---: | ---: | ---: |
| [Recorded demo](benchmarks/a8157ec-pg17-scale15.json) | **496.567** / 2,124.591 ms | 42.341 / **21.546** ms | 0 / 8,776 |
| [Earlier run](benchmarks/live-pg17-scale15.json) | **470.267** / 1,920.419 ms | 32.678 / **27.949** ms | 0 / 8,776 |

[Original recording](https://raw.githubusercontent.com/itsolaph/warmbranch/ee5f3de93f30f3f01b53b896363983cb6fc5401e/WarmBranch-Virtax-Demo.mp4) · [Demo sources and credits](demo/CREDITS.md)

## How the fork works

1. **Prepare.** The proxy stops admitting clients. The guest drains connections and runs `CHECKPOINT` before Virtax starts its five-second capture hook. A Virtax `Point` captures memory and disks together.
2. **Check the child.** A fork inherits the parent's RAM, including cached identity. The guest asks the worker's `Hosted.WhoIs` through `warmbranch-host` for its actual machine identity. It clears inherited external backends, checks the postmaster start time and tests a write inside a transaction that rolls back.
3. **Connect.** `warmbranch serve` gives each database a local TCP port over `Inside/Tunnel`. The first connection to a hibernated branch triggers a wake and waits for readiness. The proxy does not parse SQL.
4. **Recover.** The coordinator records intent and allocated resource IDs in a SQLite WAL journal. After an interruption, `reconcile` uses that journal to resume cleanup. Check for pending work before assuming the worker is clean.

We built the coordinator, services, proxy, journal and benchmark for the Virtax Holiday Hackathon. Virtax provides the VM capture and fork primitives. The guest runs stock `postgres:17-alpine` with external egress disabled.

<details>
<summary>Architecture and component map</summary>

```text
  psql / app clients (local ports 15432, 15433, ...)
         │
         ▼
  ┌──────────────────────────────────────────────────────────┐
  │ warmbranch (coordinator CLI + SQLite WAL + TCP proxy)    │
  │  • AdmissionGate (drain/resume during capture)           │
  │  • Single-flight wake-on-SQL for PHASE_HIBERNATED VMs    │
  │  • Virtax Control gRPC (:7400): Machine, Point, Disk,    │
  │    Network, Inside/{Exec,Call,Tunnel}, Cluster/Events    │
  └──────────────────────────┬───────────────────────────────┘
                             │ Control gRPC (:7400)
                             ▼
  ┌──────────────────────────────────────────────────────────┐
  │ Virtax Worker (KVM + virtax_host.ko CoW RAM)             │
  │                                                          │
  │  ┌──────────────────────┐    ┌────────────────────────┐  │
  │  │ warmbranch-host      │◄───│ Worker Hosted UDS      │  │
  │  │ link-local :8080     │    │ Hosted.WhoIs / Call    │  │
  │  │ local admin :18080   │    └────────────────────────┘  │
  │  └──────────▲───────────┘                                │
  │             │ /v1/whoami (egress=none safe)              │
  │  ┌──────────┴───────────────────┐   ┌─────────────────┐  │
  │  │ Source VM (postgres:17)      │   │ Forked Branch VM│  │
  │  │  • warmbranch-guest (UDS)    │══►│  • Same PG PID  │  │
  │  │  • hooks: before-capture,    │   │  • Warm buffers │  │
  │  │    after-start-from-point,   │   │  • New Placed.id│  │
  │  │    after-wake                │   │  • CoW RAM+Disk │  │
  │  └──────────────────────────────┘   └─────────────────┘  │
  └──────────────────────────────────────────────────────────┘
```

### Repository layout

- `proto/virtax/` — Vendored Apache-2.0 Virtax v0.1.17/v0.1.18 `.proto` files (see [NOTICE](NOTICE)).
- `proto/warmbranch/v1/agent.proto` — WarmBranch guest agent gRPC contract (`Inspect`, `PrepareCapture`, `VerifyBranch`).
- `crates/warmbranch-proto` — Pure-Rust protobuf/gRPC codegen using `protox` + `tonic-prost-build` (no system `protoc`).
- `crates/warmbranch-host` — Virtax `host_service` binary (link-local data plane for `Hosted.WhoIs`, loopback admin plane for `Hosted.Call`). It refuses to bind the cloud metadata address.
- `crates/warmbranch-guest` — Virtax `guest_service` binary running inside each unmodified PostgreSQL VM over `/run/virtax/services/warmbranch-guest.sock`, handling `Configure`, `before-capture` / `after-start-from-point` / `after-wake` hooks, and `warmbranch.v1.Agent`.
- `crates/warmbranch` — Coordinator CLI, SQLite WAL intent journal, Virtax Control gRPC client, `Inside/Tunnel` wake-on-SQL TCP proxy, `reconcile` crash recovery, and automated `bench` runner.
- `deploy/` — `Dockerfile.musl`, `build-images.sh`, and `cluster.example.toml`.
- `CORRECTNESS.md` — State machines, failure modes, crash-recovery guarantees, and explicit non-goals.

</details>

## How to run

### Prerequisites

- A running Virtax cluster (`0.1.17` / `0.1.18+`) with `VIRTAX_API` and `VIRTAX_API_KEY` set, and an OCI registry reachable by the worker (`Reach::Operator`, e.g., a worker-local registry on loopback port 5000).
- Rust 1.88+ (for tests/local builds) and Docker (to build static `x86_64-unknown-linux-musl` binaries). The walkthrough also uses `crane`, `virtax-install` and `psql`.

### 1. Run tests and lint

```bash
cargo test --workspace --locked
cargo clippy --locked --workspace --all-targets -- -D warnings
```

### 2. Build static musl service images and CLI

```bash
bash deploy/build-images.sh
```

This produces static `x86_64-unknown-linux-musl` binaries in `target/dist/`:
- `warmbranch-host.tar` (push to your worker-reachable registry with entrypoint `/bin/warmbranch-host`)
- `warmbranch-guest.tar` (push with entrypoint `/bin/warmbranch-guest`)
- `warmbranch` (coordinator CLI)

Example push with `crane` against a local worker registry on loopback port 5000:

```bash
: "${REGISTRY:?Set REGISTRY to your worker-local registry host and port}"
crane append --insecure -f target/dist/warmbranch-host.tar -t "${REGISTRY}/warmbranch/host:v1-raw"
crane mutate --insecure "${REGISTRY}/warmbranch/host:v1-raw" \
  --entrypoint /bin/warmbranch-host -t "${REGISTRY}/warmbranch/host:v1"

crane append --insecure -f target/dist/warmbranch-guest.tar -t "${REGISTRY}/warmbranch/guest:v1-raw"
crane mutate --insecure "${REGISTRY}/warmbranch/guest:v1-raw" \
  --entrypoint /bin/warmbranch-guest -t "${REGISTRY}/warmbranch/guest:v1"
```

### 3. Configure Virtax `host_services` and `guest_services`

Add the stanzas from [deploy/cluster.example.toml](deploy/cluster.example.toml) to your `cluster.toml`. Match the image references to the registry above and keep the example link-local `at` address distinct from the cloud metadata address. Preview the changes before applying them:

```bash
virtax-install up cluster.toml --dry-run
virtax-install up cluster.toml
```

### 4. Branch, write and wake

Use an isolated, disposable deployment with the demo defaults. Set `VIRTAX_API` and `VIRTAX_API_KEY` privately first. Set `PGPASSWORD` to the disposable `init-source` default shown by `warmbranch init-source --help`. Do not reuse a real database password or share the journal. Run from the repository root with free local ports.

```bash
umask 077
export PATH="$PWD/target/dist:$PATH"
lab=$(mktemp -d) || exit 1
export WARMBRANCH_DB="$lab/state.db"
warmbranch init-source main --port 15432 --seed-pgbench-scale 15 --prewarm
warmbranch snapshot main --name snap-1
warmbranch branch snap-1 --as exp-1 --port 15433
warmbranch lineage --once
warmbranch serve &
proxy_pid=$!
```

Once both listeners are ready, use the same shell. The first connection after hibernation should be the query itself, not a readiness probe.

```bash
account() {
  psql -X -v ON_ERROR_STOP=1 -h localhost -p "$1" -U postgres -d bench -c "$2"
}
account 15432 'UPDATE pgbench_accounts SET abalance = 777 WHERE aid = 1 RETURNING abalance;'
account 15433 'UPDATE pgbench_accounts SET abalance = -333 WHERE aid = 1 RETURNING abalance;'
account 15432 'SELECT abalance FROM pgbench_accounts WHERE aid = 1;'
warmbranch hibernate exp-1
account 15433 'SELECT abalance, pg_postmaster_start_time() FROM pgbench_accounts WHERE aid = 1;'
```

Stop the proxy and clean up **only this disposable journal**. `destroy-all` targets every resource it tracks. Never run cleanup while another operation is active.

```bash
kill -TERM "$proxy_pid"
wait "$proxy_pid" || true
warmbranch reconcile
warmbranch destroy-all
warmbranch lineage --once
```

For the query, density, write and placement tests, start from fresh journals as described in [the lab guide](EXPERIMENTS.md).

## License & third-party notices

WarmBranch is licensed under the Apache License, Version 2.0 ([LICENSE](LICENSE)). Vendored Virtax protocol definitions are Apache-2.0 from [`boxd-sh/virtax`](https://github.com/boxd-sh/virtax); see [NOTICE](NOTICE).
