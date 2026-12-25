# WarmBranch Correctness Model & Boundaries

This document defines the invariants WarmBranch enforces, how it behaves under crashes and timing budgets, and what it deliberately does **not** claim to solve.

## 1. Snapshot State Machine

Capturing a live PostgreSQL VM has one sharp constraint in Virtax: `virtax-init` enforces a hard **5-second timeout** (`HOOK_WAIT`) on `HOOK_BEFORE_CAPTURE`. Running `CHECKPOINT` inside that hook risks silent timeout on large dirty working sets.

WarmBranch therefore executes capture coordination *outside* the hook via `warmbranch.v1.Agent/PrepareCapture`:

```text
SERVING
  │  1. Write WAL op (`snapshot`, source_to_restore = source)
  │  2. POST /drain/<source> to local proxy (stop admitting new TCP clients,
  │     wait bounded for active clients to finish)
  ▼
DRAINING
  │  3. Inside/Call warmbranch-guest PrepareCapture(run_checkpoint=true)
  │     • waits bounded for active client backends
  │     • runs CHECKPOINT outside the 5s hook cap
  ▼
QUIESCED
  │  4. Machine/Capture -> virtax-init fires HOOK_BEFORE_CAPTURE (< 800ms
  │     local pg_isready check only)
  │  5. Persist point_id to SQLite WAL immediately
  │  6. Point/Ready (fail-closed if point.failed or point.doubtful is set)
  │  7. Point/Pin (pins point layers for fast repeat forks)
  ▼
RESUMING -> SERVING
     • Always runs on success OR error: POST /resume/<source> + set SERVING
```

## 2. Branch Publication Gate

A forked VM wakes up with a verbatim copy of parent guest RAM, including any cached machine IDs, environment values, or lingering client TCP socket state in Postgres. WarmBranch refuses to publish a branch until all four checks pass inside `warmbranch.v1.Agent/VerifyBranch`:

1. **Worker-attested identity (`Hosted.WhoIs`).** `warmbranch-guest` sends `GET http://169.254.169.253:8080/v1/whoami` over the worker-local data plane (reachable even under `--egress eth0=none`). `warmbranch-host` queries the worker's `Hosted.WhoIs(peer_ip)` Unix socket and returns the authoritative `Placed.id`. The coordinator rejects the branch if `attested_machine_id != new_machine.id`.
2. **Stale backend cleanup.** Both `HOOK_AFTER_START_FROM_POINT` and `VerifyBranch` execute `pg_terminate_backend(pid)` for external client backends (`client_addr IS NOT NULL`) inherited from parent RAM.
3. **Postmaster continuity.** `VerifyBranch` compares live `pg_postmaster_start_time()` against the snapshot's recorded timestamp and checks `pg_is_in_recovery() == false`. A match proves PostgreSQL resumed directly from live memory rather than restarting through crash recovery.
4. **Non-mutating write probe.** Runs `BEGIN; CREATE TEMP TABLE _wb_probe(v int); INSERT INTO _wb_probe VALUES (1); ... ROLLBACK;` to verify the forked `pgdata` block device is mounted read-write and accepts transactions without modifying user tables.

## 3. Crash Recovery (`kill -9`) & Reconciliation

The coordinator writes to SQLite with `PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL;`.

- Before/immediately after every Virtax mutation (`Network/Create`, `Disk/FromImage`, `Disk/Create`, `Disk/Copy`, `Machine/Create`, `Machine/Capture`), the coordinator appends the allocated Virtax resource ID into the active row in `operations`.
- Only after verification succeeds and the entity row (`sources`, `snapshots`, `branches`) is committed does the operation transition to `COMMITTED`.
- On `warmbranch reconcile`, every operation not in `('COMMITTED', 'ROLLED_BACK')` is inspected against the set of resources referenced by committed rows. Any unreferenced leaked machines are stopped and removed, unreferenced points are unpinned and removed, unreferenced disks and networks are deleted, any source stuck in `DRAINING`/`CAPTURING` is resumed to `SERVING`, and the op is marked `ROLLED_BACK`.

## 4. Cloud VM Host-Service Safety

`virtax-worker` binds a `host_service`'s `at` address directly on `virtax-net0` inside the host's root network namespace. Binding `169.254.169.254` on a GCP, AWS, or Azure VM adds a local route in `table local` that hijacks the host's own IMDS traffic and breaks cloud guest agents.

`warmbranch-host` requires an explicit `--listen=<ip>` flag and refuses `169.254.169.254` at startup (`config.rs`, covered by unit test `refuses_imds_ip_and_non_loopback_admin`); the example cluster config binds `169.254.169.253`. Its admin plane additionally refuses non-loopback addresses and requires constant-time bearer token validation (`WARMBRANCH_ADMIN_TOKEN` injected via Virtax `Secret` store).

## 5. Explicit Non-Goals & Known Limitations

- **No transparent migration of live external TCP sessions across forks.** External `psql` sessions open on the parent at capture time are not seamlessly multiplexed onto child branches; inherited external backends on the child are cleanly terminated (`HOOK_AFTER_START_FROM_POINT`) so each branch starts with clean connections on its own TCP port.
- **No SQL/pgwire protocol parsing in the proxy.** `warmbranch serve` operates strictly at L4 TCP over `Inside/Tunnel`. Admission drain waits for in-flight TCP connections to close (bounded by `drain_ms`); long-lived idle pooled connections that outlive the drain timeout are not forcefully sliced mid-transaction—PostgreSQL's own WAL + `CHECKPOINT` guarantees crash-consistent storage state either way.
- **First touch.** The recorded warm Q1 had no PostgreSQL shared reads. That does not measure physical I/O or isolate EPT faults. Both controls were faster on Q2 than the corresponding warm fork.
- **Placement.** `branch --on` waits for the requested worker in `Pinned.on`, requests it, then checks where the machine actually runs. A pin alone does not prove placement. The [single-worker](benchmarks/single-worker.json) and [two-worker](benchmarks/two-workers.json) runs both checked identity, postmaster continuity, isolated writes, wake and recovery. The [placement trace](benchmarks/placement.jsonl) shows two guests running on distinct workers in the latter run. That run recorded a 5,880 ms pin wait and a 14,328 ms branch operation. These are observations from one correctness run after a pool resize, not a controlled latency comparison or an isolated measurement of transfer time. The [six paired trials](benchmarks/scale/README.md#when-the-fork-runs-on-a-peer) use a different clock: the runner waits for both copies before starting either arm. Production `branch --on` only needs the requested copy. It checks worker admission before polling and again after a delayed copy.
- **Write isolation.** The [32-writer trace](benchmarks/scale/README.md#when-all-32-forks-write) checks the source while updates are pending and after commit. It establishes overlap and readback for disjoint waves on those forks, not a serializability proof for arbitrary SQL or a measurement of physical copy-on-write pages.
- **Cluster RAM metric lag.** `warmbranch bench` reports `Cluster/Totals.memory_used`, which updates on Virtax's asynchronous worker heartbeat cadence; short benchmark runs can read identical before/peak values when both calls fall inside the same heartbeat window.
