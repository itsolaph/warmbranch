# WarmBranch

Memory-preserving live database branching for unmodified PostgreSQL (`postgres:17-alpine`) built on [Virtax](https://github.com/boxd-sh/virtax).

## The first query, then the same query again

A fork of a running PostgreSQL 17 server kept the postmaster start time and **28,717 cached pages**. The control booted a new postmaster from copies of the same disks. Both ran the same deterministic 5,000-key lookup twice.

| Single-worker run | First query: warm / disk | Repeat: warm / disk | First-query shared reads: warm / disk |
| --- | ---: | ---: | ---: |
| [Recorded demo](benchmarks/a8157ec-pg17-scale15.json) | **496.567** / 2,124.591 ms | 42.341 / **21.546** ms | 0 / 8,776 |
| [Earlier run](benchmarks/live-pg17-scale15.json) | **470.267** / 1,920.419 ms | 32.678 / **27.949** ms | 0 / 8,776 |

These are PostgreSQL execution times, not VM boot or end-to-end client latency. The disk control won both repeats. A PostgreSQL shared read counts a block brought into shared buffers; it does not establish physical device I/O. Both runs measured warm first. They are individual observations, not a distribution.

[Watch the recorded run](https://raw.githubusercontent.com/itsolaph/warmbranch/ee5f3de93f30f3f01b53b896363983cb6fc5401e/WarmBranch-Virtax-Demo.mp4) · [Original measurement](https://github.com/itsolaph/warmbranch/blob/ee5f3de93f30f3f01b53b896363983cb6fc5401e/benchmarks/a8157ec-pg17-scale15.json) · [Correctness limits](CORRECTNESS.md)

**Hackathon work.** We built the guest and host services, coordinator, journal, proxy and benchmark for the Virtax Holiday Hackathon. PostgreSQL and Virtax are upstream software; see [NOTICE](NOTICE) for the protocol definitions. The video records coordinator `a8157ec`. The [experimental commands](EXPERIMENTS.md) in this checkout are newer and have no live results in the table.

## What it does

A disk copy gives a new PostgreSQL process the data, but not the original process's shared buffers. A first query can spend much of its time rebuilding that working set.

WarmBranch uses Virtax's live memory+disk `Point` capture and fork primitives together with a native Virtax `guest_service`, a worker-local `host_service`, and an `Inside/Tunnel` TCP proxy to fork a running PostgreSQL VM while keeping both its storage state **and** its live `shared_buffers` working set intact:

- **Unmodified PostgreSQL.** Runs the stock `postgres:17-alpine` OCI image with `--egress eth0=none`. No patched Postgres binary, no custom storage engine, no proxy SQL parser.
- **Coordinated capture outside the hook budget.** Virtax caps `before-capture` guest hooks at 5 seconds. WarmBranch runs client drain and `CHECKPOINT` via `warmbranch-guest` RPC (`PrepareCapture`) *before* calling `Machine/Capture`, keeping `HOOK_BEFORE_CAPTURE` sub-second.
- **Verified post-fork identity & readiness.** Because a forked VM inherits parent guest RAM verbatim, the guest cannot trust cached identity variables. Before publishing a branch, `warmbranch-guest` calls `warmbranch-host` (`169.254.169.253:8080/v1/whoami`), which asks the worker's `Hosted.WhoIs` UDS for the caller's real `Placed.id`, terminates any inherited external client backends, verifies `pg_postmaster_start_time()` matches the source (no crash-recovery restart), and runs a rollback write probe.
- **Per-branch TCP routing + automatic wake-on-SQL.** `warmbranch serve` exposes each source and branch on a dedicated local TCP port bridged into the isolated VM over `virtax.control.inside.Inside/Tunnel`. If a branch is hibernated (`PHASE_HIBERNATED`), the first incoming `psql` TCP connection triggers a single-flight `Machine/Wake`, waits for `warmbranch-guest` readiness, and forwards the SQL session without dropping the client.
- **Crash-safe WAL coordinator.** Every multi-step operation (`init-source`, `snapshot`, `branch`) logs allocated Virtax IDs into a local SQLite WAL intent journal (`synchronous=FULL`). If the coordinator is killed mid-operation (`kill -9`), `warmbranch reconcile` reaps orphaned machines, points, disks, and networks and restores source admission state.

## What is new

Standard Postgres branching systems split at the storage boundary. WarmBranch splits at the **VM execution boundary** using Virtax's full platform surface in one Pure-Rust workspace (zero external `protoc` via `protox`):

```text
  psql / app clients (127.0.0.1:15432, :15433, ...)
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
  │  │ 169.254.169.253:8080 │    │ Hosted.WhoIs / Call    │  │
  │  │ admin 127.0.0.1:18080│    └────────────────────────┘  │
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

### Earlier single-worker run: additional measurements

Running `warmbranch bench --source main --scale 15` on a live single-node Virtax 0.1.18 cluster (`4 vCPU / 15 GiB RAM` nested-KVM Ubuntu 26.04 host, kernel `7.0.0-1021-gcp`, `virtax_host.ko` ABI 2, unmodified `postgres:17-alpine`, `2 vCPU / 1536 MiB RAM`, `shared_buffers=512MB`, `pgbench -i -s 15` = `1.5M` rows / `232.0 MiB`, `pg_prewarm` of `pgbench_accounts` + primary key = `28,717` 8 KiB pages / `224.4 MiB`):

| Metric | WarmBranch (`FromPoint`) | Cold Disk Branch (`FromOci`) |
| --- | ---: | ---: |
| Branch create -> SQL ready | **1,069 ms** *(incl. `VerifyBranch`)* | 2,665 ms |
| `pg_postmaster_start_time()` preserved | **true** (zero restart) | false |
| `pg_buffercache` pages before 1st query | **28,717** (`224.4 MiB`) | 0 |
| Q1: 5,000 deterministic indexed lookups (`EXPLAIN ANALYZE, BUFFERS`) | **470.3 ms** | 1,920.4 ms (**4.08x slower**) |
| Q1: PostgreSQL `shared read` blocks | **0** (`shared hit = 20,003`) | 8,776 (`shared hit = 11,227`) |
| Q2: 5,000 deterministic indexed lookups (repeat) | 32.7 ms | **27.9 ms** |
| Immediate `pgbench -S` (4 clients, 2,000 tx) | **10,003 TPS** | 5,605 TPS (**1.78x**) |
| Hibernate / Wake (`PHASE_HIBERNATED` -> SQL) | **445 ms / 694 ms** | n/a |
| Post-wake Q1 5,000 lookups | **493.2 ms** (`shared read = 0`, `28,717` bufs) | n/a |

Full raw JSON output is checked into [benchmarks/live-pg17-scale15.json](benchmarks/live-pg17-scale15.json).

The older timing for create-to-SQL included branch verification on the warm side. New trials time both sides from disk-copy dispatch to the same SQL probe and record subsequent warm verification and publication separately. Do not pool these measurements.

A zero shared-read count does not explain the entire difference between Q1 and Q2. Guest memory first-touch costs are one possible contributor. We did not instrument EPT faults. Sequential scans may also use a small buffer ring rather than the whole cache, so this experiment focuses on indexed reads.

## Repository layout

- `proto/virtax/` — Vendored Apache-2.0 Virtax v0.1.17/v0.1.18 `.proto` files (see [NOTICE](NOTICE)).
- `proto/warmbranch/v1/agent.proto` — WarmBranch guest agent gRPC contract (`Inspect`, `PrepareCapture`, `VerifyBranch`).
- `crates/warmbranch-proto` — Pure-Rust protobuf/gRPC codegen using `protox` + `tonic-prost-build` (no system `protoc`).
- `crates/warmbranch-host` — Virtax `host_service` binary (`169.254.169.253:8080` data plane for `Hosted.WhoIs`, `127.0.0.1:18080` bearer-authenticated admin plane for `Hosted.Call`). Refuses to bind `169.254.169.254` to avoid hijacking cloud IMDS routing on `virtax-net0`.
- `crates/warmbranch-guest` — Virtax `guest_service` binary running inside each unmodified PostgreSQL VM over `/run/virtax/services/warmbranch-guest.sock`, handling `Configure`, `before-capture` / `after-start-from-point` / `after-wake` hooks, and `warmbranch.v1.Agent`.
- `crates/warmbranch` — Coordinator CLI, SQLite WAL intent journal, Virtax Control gRPC client, `Inside/Tunnel` wake-on-SQL TCP proxy, `reconcile` crash recovery, and automated `bench` runner.
- `deploy/` — `Dockerfile.musl`, `build-images.sh`, and `cluster.example.toml`.
- `CORRECTNESS.md` — State machines, failure modes, crash-recovery guarantees, and explicit non-goals.

## How to run

### Prerequisites

- A running Virtax cluster (`0.1.17` / `0.1.18+`) with `VIRTAX_API` and `VIRTAX_API_KEY` set, and an OCI registry reachable by the worker (`Reach::Operator`, e.g., a worker-local registry on `127.0.0.1:5000`).
- Rust 1.88+ (for tests/local builds) and Docker (to build static `x86_64-unknown-linux-musl` binaries).

### 1. Run tests and lint

```bash
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
```

### 2. Build static musl service images and CLI

```bash
bash deploy/build-images.sh
```

This produces static `x86_64-unknown-linux-musl` binaries in `target/dist/`:
- `warmbranch-host.tar` (push to your worker-reachable registry with entrypoint `/bin/warmbranch-host`)
- `warmbranch-guest.tar` (push with entrypoint `/bin/warmbranch-guest`)
- `warmbranch` (coordinator CLI)

Example push with `crane` against a local worker registry on `127.0.0.1:5000`:

```bash
crane append --insecure -f target/dist/warmbranch-host.tar -t 127.0.0.1:5000/warmbranch/host:v1-raw
crane mutate --insecure 127.0.0.1:5000/warmbranch/host:v1-raw \
  --entrypoint /bin/warmbranch-host -t 127.0.0.1:5000/warmbranch/host:v1

crane append --insecure -f target/dist/warmbranch-guest.tar -t 127.0.0.1:5000/warmbranch/guest:v1-raw
crane mutate --insecure 127.0.0.1:5000/warmbranch/guest:v1-raw \
  --entrypoint /bin/warmbranch-guest -t 127.0.0.1:5000/warmbranch/guest:v1
```

### 3. Configure Virtax `host_services` and `guest_services`

Add the stanzas from [deploy/cluster.example.toml](deploy/cluster.example.toml) to your `cluster.toml` (keeping `at = "169.254.169.253"` so cloud IMDS at `169.254.169.254` is untouched) and converge:

```bash
virtax-install up cluster.toml --dry-run
virtax-install up cluster.toml
```

### 4. Branch, query, hibernate, auto-wake, and benchmark

```bash
export VIRTAX_API="127.0.0.1"
export VIRTAX_API_KEY="<your-operator-api-key>"

# 1. Boot unmodified postgres:17-alpine, seed 1.5M rows, prewarm shared_buffers
warmbranch init-source main --seed-pgbench-scale 15 --prewarm
warmbranch inspect main

# 2. Capture a coordinated Point and fork a warm branch
warmbranch snapshot main --name snap-1
warmbranch branch snap-1 --as exp-1 --port 15433

# 3. Start the per-branch Inside/Tunnel proxy (in another terminal or background)
warmbranch serve --bind 127.0.0.1 --control-addr 127.0.0.1:15400 &

# 4. Run divergent SQL against main (:15432) and exp-1 (:15433)
PGPASSWORD=warmbranch psql -h 127.0.0.1 -p 15432 -U postgres -d bench \
  -c "UPDATE pgbench_accounts SET abalance = 777 WHERE aid = 1;"
PGPASSWORD=warmbranch psql -h 127.0.0.1 -p 15433 -U postgres -d bench \
  -c "UPDATE pgbench_accounts SET abalance = -333 WHERE aid = 1;"

# 5. Hibernate exp-1, then connect directly with psql -> automatic wake-on-SQL!
warmbranch hibernate exp-1
PGPASSWORD=warmbranch psql -h 127.0.0.1 -p 15433 -U postgres -d bench \
  -c "SELECT abalance, pg_postmaster_start_time() FROM pgbench_accounts WHERE aid = 1;"

# 6. Reproduce the WarmBranch vs Cold Disk Branch benchmark
warmbranch bench --source main --scale 15 --out bench.json

# 7. Crash recovery check & full cleanup
warmbranch reconcile
warmbranch destroy-all
```

## License & third-party notices

WarmBranch is licensed under the Apache License, Version 2.0 ([LICENSE](LICENSE)). Vendored Virtax protocol definitions are Apache-2.0 from [`boxd-sh/virtax`](https://github.com/boxd-sh/virtax); see [NOTICE](NOTICE).