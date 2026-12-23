use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;

use anyhow::Result;
use clap::{Parser, Subcommand};
use tokio_util::sync::CancellationToken;
use tracing_subscriber::EnvFilter;

use warmbranch::journal::Journal;
use warmbranch::ops::{
    ContextConfig, InitSourceOpts, create_branch_on, create_snapshot, destroy_all,
    hibernate_target, init_source, inspect_target, reconcile, remove_named, run_benchmark,
    wake_target,
};
use warmbranch::proxy::run_proxy_server;
use warmbranch::virtax_client::VirtaxClient;

fn default_db_path() -> PathBuf {
    if let Ok(p) = std::env::var("WARMBRANCH_DB")
        && !p.trim().is_empty()
    {
        return PathBuf::from(p);
    }
    if let Ok(home) = std::env::var("HOME") {
        return PathBuf::from(home).join(".warmbranch/state.db");
    }
    PathBuf::from(".warmbranch/state.db")
}

#[derive(Parser)]
#[command(
    name = "warmbranch",
    version,
    about = "Memory-preserving live PostgreSQL branching coordinator for Virtax"
)]
struct Cli {
    /// Virtax control plane address (e.g. 127.0.0.1 or http://127.0.0.1:7400)
    #[arg(long, env = "VIRTAX_API", default_value = "127.0.0.1", global = true)]
    api: String,

    /// Virtax API bearer token (read from VIRTAX_API_KEY env by default)
    #[arg(long, env = "VIRTAX_API_KEY", hide_env_values = true, global = true)]
    api_key: Option<String>,

    /// Path to local SQLite WAL intent journal
    #[arg(long, default_value_os_t = default_db_path(), global = true)]
    db: PathBuf,

    /// Address of a running `warmbranch serve` control plane for live proxy drain/reload
    #[arg(
        long,
        env = "WARMBRANCH_PROXY_CONTROL",
        default_value = "http://127.0.0.1:15400",
        global = true
    )]
    proxy_control: String,

    /// Emit machine-readable JSON output
    #[arg(long, global = true)]
    json: bool,

    #[command(subcommand)]
    cmd: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Provision an unmodified postgres:17-alpine source VM with warmbranch-guest
    InitSource {
        /// Logical name for the source database (e.g. main)
        name: String,
        #[arg(long, default_value = "postgres:17-alpine")]
        image: String,
        #[arg(long, default_value_t = 2)]
        cpus: u32,
        #[arg(long, default_value_t = 1536)]
        memory_mb: u64,
        #[arg(long, default_value_t = 4)]
        disk_gb: u64,
        #[arg(long, default_value = "bench")]
        database: String,
        #[arg(long, default_value = "pgbench_accounts")]
        target_relation: String,
        #[arg(long, default_value = "warmbranch")]
        password: String,
        #[arg(long, default_value = "512MB")]
        shared_buffers: String,
        /// Local TCP port exposed by `warmbranch serve` (defaults to 15432+)
        #[arg(long)]
        port: Option<u16>,
        /// Optional pgbench scale factor to seed immediately (e.g. 15 = 1.5M rows)
        #[arg(long, default_value_t = 0)]
        seed_pgbench_scale: u32,
        /// Prewarm pgbench_accounts + primary key into shared_buffers after seeding
        #[arg(long)]
        prewarm: bool,
        /// Worker-local warmbranch-host URL (must NOT be 169.254.169.254 on cloud VMs)
        #[arg(long, default_value = "http://169.254.169.253:8080")]
        host_service_endpoint: String,
    },
    /// Inspect live PostgreSQL execution state, WAL LSN, buffer residency, and hooks via warmbranch-guest
    Inspect { name: String },
    /// Capture a coordinated live Point snapshot (drain -> CHECKPOINT -> Capture -> Pin)
    Snapshot {
        source: String,
        #[arg(long)]
        name: String,
        #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
        checkpoint: bool,
        #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
        pin: bool,
        #[arg(long, default_value_t = 3000)]
        drain_ms: u32,
    },
    /// Fork a warm memory-preserving PostgreSQL branch from a snapshot (or directly from a live source)
    Branch {
        /// Snapshot name or source name
        from: String,
        /// Name of the new branch
        #[arg(long = "as")]
        as_name: String,
        /// Require an already pinned Point, wait for local residency, verify actual placement
        #[arg(long)]
        on: Option<String>,
        /// Local TCP port for `warmbranch serve` (auto-assigned if omitted)
        #[arg(long)]
        port: Option<u16>,
        /// Run CHECKPOINT if an implicit snapshot is taken from a source
        #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
        checkpoint: bool,
    },
    /// Hibernate a branch or source to disk while preserving PostgreSQL shared_buffers
    Hibernate { name: String },
    /// Wake a hibernated branch or source and verify preserved postmaster & warm buffers
    Wake { name: String },
    /// Run the per-branch TCP proxy over Virtax Inside/Tunnel with admission gating & wake-on-SQL
    Serve {
        #[arg(long, default_value = "127.0.0.1")]
        bind: IpAddr,
        #[arg(long, default_value = "127.0.0.1:15400")]
        control_addr: SocketAddr,
    },
    /// Read-only, interactive source / snapshot / branch tree (works offline)
    Lineage {
        #[arg(long)]
        once: bool,
        #[arg(long)]
        filter: Option<String>,
    },
    /// Run paired cold and warm trials in alternating order
    Series {
        #[arg(long)]
        source: String,
        #[arg(long, default_value_t = 15)]
        scale: u32,
        #[arg(long, default_value_t = 30)]
        rounds: u32,
        #[arg(long)]
        out: PathBuf,
    },
    /// Compare forked and independent prewarmed databases on one dedicated worker
    Density {
        #[arg(long, default_value_t = 32)]
        branches: u32,
        #[arg(long)]
        out: PathBuf,
        #[arg(long)]
        independent_first: bool,
        /// Read fresh Linux memory counters on the sole worker via a trusted, pinned SSH alias.
        #[arg(long)]
        worker_ssh: Option<String>,
    },
    /// Show tracked sources, snapshots, branches, open WAL ops, and Virtax cluster totals
    Status,
    /// Recover from coordinator crashes (kill -9): roll back incomplete WAL ops & reap orphan resources
    Reconcile {
        #[arg(long)]
        dry_run: bool,
    },
    /// Run head-to-head WarmBranch vs Cold Disk Branch benchmark with EXPLAIN (ANALYZE, BUFFERS)
    Bench {
        /// Existing source name (creates & removes an ephemeral source if omitted)
        #[arg(long)]
        source: Option<String>,
        #[arg(long, default_value_t = 15)]
        scale: u32,
        /// Optional path to write full JSON benchmark report
        #[arg(long)]
        out: Option<PathBuf>,
    },
    /// Remove a tracked branch, snapshot, or source and its Virtax resources
    Rm { name: String },
    /// Cleanly tear down every WarmBranch-tracked resource
    DestroyAll,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .with_target(false)
        .init();

    let cli = Cli::parse();
    if let Command::Lineage { once, filter } = &cli.cmd {
        return warmbranch::lineage::run(&cli.db, *once, filter.as_deref());
    }
    let cfg = ContextConfig {
        db_path: cli.db.clone(),
        proxy_control: cli.proxy_control.clone(),
        json: cli.json,
    };
    let virtax = VirtaxClient::connect(&cli.api, cli.api_key.as_deref()).await?;

    match cli.cmd {
        Command::InitSource {
            name,
            image,
            cpus,
            memory_mb,
            disk_gb,
            database,
            target_relation,
            password,
            shared_buffers,
            port,
            seed_pgbench_scale,
            prewarm,
            host_service_endpoint,
        } => {
            let rep = init_source(
                &virtax,
                &cfg,
                InitSourceOpts {
                    name,
                    image,
                    cpus,
                    memory_mb,
                    disk_gb,
                    database,
                    target_relation,
                    password,
                    shared_buffers,
                    port,
                    seed_pgbench_scale,
                    prewarm,
                    host_service_endpoint,
                },
            )
            .await?;
            if cfg.json {
                println!("{}", serde_json::to_string_pretty(&rep)?);
            } else {
                println!("Source '{}' ready:", rep.source.name);
                println!("  machine_id:             {}", rep.source.machine_id);
                println!(
                    "  postmaster_start_time:  {}",
                    rep.source.postmaster_start_time
                );
                println!(
                    "  local_proxy_port:       127.0.0.1:{}",
                    rep.source.proxy_port
                );
                println!(
                    "  database_size:          {:.1} MiB",
                    rep.database_size_bytes as f64 / (1024.0 * 1024.0)
                );
                println!(
                    "  resident_buffers:       {} target / {} total ({:.1} MiB warm)",
                    rep.resident_buffers_target,
                    rep.resident_buffers_total,
                    (rep.resident_buffers_target * 8) as f64 / 1024.0
                );
                println!(
                    "  timings:                pg_ready={}ms seed={}ms prewarm={}ms total={}ms",
                    rep.pg_ready_ms, rep.seed_ms, rep.prewarm_ms, rep.total_ms
                );
            }
        }
        Command::Inspect { name } => {
            let rep = inspect_target(&virtax, &cfg, &name).await?;
            if cfg.json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&serde_json::json!({
                        "ok": rep.ok,
                        "machine_id": rep.machine_id,
                        "branch_name": rep.branch_name,
                        "state": rep.state,
                        "pg_version": rep.pg_version,
                        "postmaster_start_time": rep.postmaster_start_time,
                        "current_wal_lsn": rep.current_wal_lsn,
                        "in_recovery": rep.in_recovery,
                        "database_size_bytes": rep.database_size_bytes,
                        "shared_buffers": rep.shared_buffers,
                        "active_client_backends": rep.active_client_backends,
                        "resident_buffers_total": rep.resident_buffers_total,
                        "resident_buffers_target": rep.resident_buffers_target,
                        "hooks_seen": rep.hooks_seen,
                    }))?
                );
            } else {
                println!("Inspect '{}':", name);
                println!("  attested_machine_id:    {}", rep.machine_id);
                println!("  pg_version:             {}", rep.pg_version);
                println!("  postmaster_start_time:  {}", rep.postmaster_start_time);
                println!("  current_wal_lsn:        {}", rep.current_wal_lsn);
                println!("  in_recovery:            {}", rep.in_recovery);
                println!("  shared_buffers:         {}", rep.shared_buffers);
                println!(
                    "  resident_buffers:       {} target ({:.1} MiB) / {} total",
                    rep.resident_buffers_target,
                    (rep.resident_buffers_target * 8) as f64 / 1024.0,
                    rep.resident_buffers_total
                );
                println!("  active_client_backends: {}", rep.active_client_backends);
                println!("  hooks_seen:             {:?}", rep.hooks_seen);
            }
        }
        Command::Snapshot {
            source,
            name,
            checkpoint,
            pin,
            drain_ms,
        } => {
            let rep =
                create_snapshot(&virtax, &cfg, &source, &name, checkpoint, pin, drain_ms).await?;
            if cfg.json {
                println!("{}", serde_json::to_string_pretty(&rep)?);
            } else {
                println!(
                    "Snapshot '{}' captured from '{}':",
                    rep.snapshot.name, source
                );
                println!("  point_id:               {}", rep.snapshot.point_id);
                println!(
                    "  postmaster_start_time:  {}",
                    rep.snapshot.postmaster_start_time
                );
                println!("  wal_lsn:                {}", rep.snapshot.wal_lsn);
                println!(
                    "  resident_buffers:       {} pages ({:.1} MiB)",
                    rep.snapshot.resident_buffers_target,
                    (rep.snapshot.resident_buffers_target * 8) as f64 / 1024.0
                );
                println!(
                    "  timings:                prepare={}ms (checkpoint={}ms) capture={}ms pin={}ms total={}ms",
                    rep.prepare_ms, rep.checkpoint_ms, rep.capture_ms, rep.pin_ms, rep.total_ms
                );
            }
        }
        Command::Branch {
            from,
            as_name,
            on,
            port,
            checkpoint,
        } => {
            let rep = create_branch_on(
                &virtax,
                &cfg,
                &from,
                &as_name,
                port,
                checkpoint,
                on.as_deref(),
            )
            .await?;
            if cfg.json {
                println!("{}", serde_json::to_string_pretty(&rep)?);
            } else {
                println!("Branch '{}' published:", rep.branch.name);
                if let Some(w) = &rep.branch_worker {
                    println!(
                        "  running on:             {w} (pin wait {} ms)",
                        rep.pin_wait_ms
                    );
                }
                println!("  attested_machine_id:    {}", rep.attested_machine_id);
                println!(
                    "  postmaster_start_time:  {} (preserved={})",
                    rep.branch.postmaster_start_time, rep.postmaster_preserved
                );
                println!("  writable_probe:         {}", rep.writable);
                println!(
                    "  resident_buffers:       {} pages ({:.1} MiB warm)",
                    rep.branch.resident_buffers_target,
                    (rep.branch.resident_buffers_target * 8) as f64 / 1024.0
                );
                println!("  hooks_seen:             {:?}", rep.hooks_seen);
                println!(
                    "  local_proxy_port:       127.0.0.1:{}",
                    rep.branch.proxy_port
                );
                println!(
                    "  timings:                disk_copy={}ms machine_create={}ms verify={}ms total={}ms",
                    rep.disk_copy_ms, rep.machine_create_ms, rep.verify_ms, rep.total_ms
                );
            }
        }
        Command::Hibernate { name } => {
            let rep = hibernate_target(&virtax, &cfg, &name).await?;
            if cfg.json {
                println!("{}", serde_json::to_string_pretty(&rep)?);
            } else {
                println!(
                    "Hibernated '{}' ({}) in {}ms (phase={})",
                    rep.name, rep.machine_id, rep.duration_ms, rep.phase
                );
            }
        }
        Command::Wake { name } => {
            let rep = wake_target(&virtax, &cfg, &name).await?;
            if cfg.json {
                println!("{}", serde_json::to_string_pretty(&rep)?);
            } else {
                println!(
                    "Woke '{}' ({}) in {}ms | postmaster={} | buffers={} | hooks={:?}",
                    rep.name,
                    rep.machine_id,
                    rep.duration_ms,
                    rep.postmaster_start_time.as_deref().unwrap_or("?"),
                    rep.resident_buffers_target.unwrap_or(0),
                    rep.hooks_seen
                );
            }
        }
        Command::Serve { bind, control_addr } => {
            let stop = CancellationToken::new();
            let stop_sig = stop.clone();
            tokio::spawn(async move {
                let _ = tokio::signal::ctrl_c().await;
                stop_sig.cancel();
            });
            run_proxy_server(bind, control_addr, cli.db, virtax, stop).await?;
        }
        Command::Lineage { .. } => unreachable!(),
        Command::Series {
            source,
            scale,
            rounds,
            out,
        } => warmbranch::series::run(&virtax, &cfg, &source, scale, rounds, &out).await?,
        Command::Density {
            branches,
            out,
            independent_first,
            worker_ssh,
        } => {
            warmbranch::density::run(
                &virtax,
                &cfg,
                branches,
                &out,
                independent_first,
                worker_ssh.as_deref(),
            )
            .await?
        }
        Command::Status => {
            let j = Journal::open(&cfg.db_path)?;
            let sources = j.list_sources()?;
            let snaps = j.list_snapshots()?;
            let branches = j.list_branches()?;
            let open_ops = j.list_incomplete_ops()?;
            let ver = virtax.cluster_version().await.ok();
            let totals = virtax.cluster_totals().await.ok();
            if cfg.json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&serde_json::json!({
                        "cluster_build": ver.as_ref().map(|v| &v.build),
                        "cluster_machines": totals.as_ref().map(|t| t.machines),
                        "cluster_memory_used_bytes": totals.as_ref().map(|t| t.memory_used),
                        "sources": sources,
                        "snapshots": snaps,
                        "branches": branches,
                        "incomplete_ops": open_ops,
                    }))?
                );
            } else {
                if let (Some(v), Some(t)) = (ver, totals) {
                    println!(
                        "Cluster: Virtax {} | workers={} machines={} RAM_used={:.1} MiB",
                        v.build,
                        t.workers,
                        t.machines,
                        t.memory_used as f64 / (1024.0 * 1024.0)
                    );
                }
                println!("Sources ({}):", sources.len());
                for s in &sources {
                    println!(
                        "  {:<14} {}  port={}  state={}  postmaster={}",
                        s.name, s.machine_id, s.proxy_port, s.state, s.postmaster_start_time
                    );
                }
                println!("Snapshots ({}):", snaps.len());
                for sn in &snaps {
                    println!(
                        "  {:<14} {}  src={}  bufs={}  pinned={}",
                        sn.name, sn.point_id, sn.source_name, sn.resident_buffers_target, sn.pinned
                    );
                }
                println!("Branches ({}):", branches.len());
                for b in &branches {
                    println!(
                        "  {:<14} {}  port={}  state={}  bufs={}",
                        b.name, b.machine_id, b.proxy_port, b.state, b.resident_buffers_target
                    );
                }
                if !open_ops.is_empty() {
                    println!(
                        "WARNING: {} incomplete WAL operations (run `warmbranch reconcile`)",
                        open_ops.len()
                    );
                }
            }
        }
        Command::Reconcile { dry_run } => {
            let rep = reconcile(&virtax, &cfg, dry_run).await?;
            if cfg.json {
                println!("{}", serde_json::to_string_pretty(&rep)?);
            } else {
                println!(
                    "Reconcile (dry_run={}): ops={} cleaned_machines={} cleaned_points={} cleaned_disks={} cleaned_networks={} restored_sources={}",
                    rep.dry_run,
                    rep.incomplete_ops_found,
                    rep.cleaned_machines.len(),
                    rep.cleaned_points.len(),
                    rep.cleaned_disks.len(),
                    rep.cleaned_networks.len(),
                    rep.restored_sources.len()
                );
            }
        }
        Command::Bench { source, scale, out } => {
            let rep =
                run_benchmark(&virtax, &cfg, source.as_deref(), scale, out.as_deref()).await?;
            if cfg.json {
                println!("{}", serde_json::to_string_pretty(&rep)?);
            } else {
                println!(
                    "=== WarmBranch vs Cold Disk Branch (pgbench scale={}) ===",
                    rep.scale
                );
                println!(
                    "  DB size: {:.1} MiB | Source warm buffers: {} pages ({:.1} MiB)",
                    rep.database_size_bytes as f64 / (1024.0 * 1024.0),
                    rep.source_buffers,
                    (rep.source_buffers * 8) as f64 / 1024.0
                );
                println!(
                    "  {:<28} {:>16} {:>16}",
                    "Metric", "WarmBranch", "Cold Disk"
                );
                println!(
                    "  {:<28} {:>14}ms {:>14}ms",
                    "Create -> SQL ready",
                    rep.warm_branch.create_to_sql_ms,
                    rep.cold_disk_branch.create_to_sql_ms
                );
                println!(
                    "  {:<28} {:>16} {:>16}",
                    "Postmaster preserved",
                    rep.warm_branch.postmaster_preserved,
                    rep.cold_disk_branch.postmaster_preserved
                );
                println!(
                    "  {:<28} {:>16} {:>16}",
                    "Warm buffers before Q1",
                    rep.warm_branch.buffers_before_first_query,
                    rep.cold_disk_branch.buffers_before_first_query
                );
                println!(
                    "  {:<28} {:>13.1}ms {:>13.1}ms",
                    "Q1 5K random lookup",
                    rep.warm_branch.first_lookup_5k.execution_ms,
                    rep.cold_disk_branch.first_lookup_5k.execution_ms
                );
                println!(
                    "  {:<28} {:>16} {:>16}",
                    "Q1 PG shared read blocks",
                    rep.warm_branch.first_lookup_5k.shared_read,
                    rep.cold_disk_branch.first_lookup_5k.shared_read
                );
                println!(
                    "  {:<28} {:>13.1}ms {:>13.1}ms",
                    "Q2 5K steady lookup",
                    rep.warm_branch.second_lookup_5k.execution_ms,
                    rep.cold_disk_branch.second_lookup_5k.execution_ms
                );
                println!(
                    "  {:<28} {:>12.0} TPS {:>12.0} TPS",
                    "Immediate pgbench -S",
                    rep.warm_branch.pgbench_select_tps,
                    rep.cold_disk_branch.pgbench_select_tps
                );
                println!(
                    "  Hibernate / Wake:          {}ms / {}ms | Post-wake Q1: {:.1}ms (shared_read={}, bufs={})",
                    rep.hibernate_ms,
                    rep.wake_to_sql_ms,
                    rep.post_wake_lookup_5k.execution_ms,
                    rep.post_wake_lookup_5k.shared_read,
                    rep.post_wake_buffers
                );
                println!(
                    "  Cluster RAM delta:         {:.1} MiB -> {:.1} MiB",
                    rep.cluster_ram_used_before_bytes as f64 / (1024.0 * 1024.0),
                    rep.cluster_ram_used_peak_bytes as f64 / (1024.0 * 1024.0)
                );
            }
        }
        Command::Rm { name } => {
            let msg = remove_named(&virtax, &cfg, &name).await?;
            println!("{msg}");
        }
        Command::DestroyAll => {
            destroy_all(&virtax, &cfg).await?;
            println!("All WarmBranch-tracked resources destroyed cleanly.");
        }
    }

    Ok(())
}
