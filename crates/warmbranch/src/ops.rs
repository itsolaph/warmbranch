use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use bytes::Bytes;
use http::{Method, Request};
use http_body_util::{BodyExt, Empty};
use hyper_util::rt::TokioIo;
use serde::Serialize;
use tokio::net::TcpStream;
use tracing::{info, warn};

use warmbranch_proto::virtax::machine::Phase;
use warmbranch_proto::warmbranch::v1::{
    InspectReply, InspectRequest, PrepareCaptureReply, PrepareCaptureRequest, VerifyBranchReply,
    VerifyBranchRequest,
};

use crate::journal::{
    BranchRecord, Journal, OperationResources, SnapshotRecord, SourceRecord, now_ms,
};
use crate::virtax_client::{PgSourceSpec, VirtaxClient, extract_point_disks};

const GUEST_SERVICE_NAME: &str = "warmbranch-guest";
const METHOD_INSPECT: &str = "/warmbranch.v1.Agent/Inspect";
const METHOD_PREPARE: &str = "/warmbranch.v1.Agent/PrepareCapture";
const METHOD_VERIFY: &str = "/warmbranch.v1.Agent/VerifyBranch";
pub(crate) const DEFAULT_HOST_SERVICE_ENDPOINT: &str = "http://169.254.169.253:8080";

pub struct ContextConfig {
    pub db_path: std::path::PathBuf,
    pub proxy_control: String,
    pub json: bool,
}

fn new_op_id(kind: &str) -> String {
    format!("op-{kind}-{}", now_ms())
}

async fn notify_proxy(
    control_base: &str,
    path: &str,
    req_timeout: Duration,
) -> Option<serde_json::Value> {
    let trimmed = control_base.trim().trim_end_matches('/');
    let host_port = trimmed
        .strip_prefix("http://")
        .or_else(|| trimmed.strip_prefix("https://"))
        .unwrap_or(trimmed);
    let stream = tokio::time::timeout(Duration::from_millis(500), TcpStream::connect(host_port))
        .await
        .ok()?
        .ok()?;
    let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .ok()?;
    tokio::spawn(async move {
        let _ = conn.await;
    });
    let req = Request::builder()
        .method(Method::POST)
        .uri(path)
        .header("host", host_port)
        .body(Empty::<Bytes>::new())
        .ok()?;
    let resp = tokio::time::timeout(req_timeout, sender.send_request(req))
        .await
        .ok()?
        .ok()?;
    let body = resp.into_body().collect().await.ok()?.to_bytes();
    serde_json::from_slice(&body).ok()
}

fn pg_exec_env(password: &str) -> HashMap<String, String> {
    let mut env = HashMap::new();
    env.insert("PGPASSWORD".to_owned(), password.to_owned());
    env
}

async fn run_psql_inside(
    virtax: &VirtaxClient,
    machine_id: &str,
    database: &str,
    user: &str,
    password: &str,
    sql: &str,
    timeout_secs: u64,
) -> Result<String> {
    let out = virtax
        .inside_exec(
            machine_id,
            vec![
                "psql".into(),
                "-h".into(),
                "127.0.0.1".into(),
                "-p".into(),
                "5432".into(),
                "-U".into(),
                user.into(),
                "-d".into(),
                database.into(),
                "-X".into(),
                "-q".into(),
                "-t".into(),
                "-A".into(),
                "-v".into(),
                "ON_ERROR_STOP=1".into(),
                "-c".into(),
                sql.into(),
            ],
            pg_exec_env(password),
            Some(timeout_secs),
        )
        .await?;
    if out.exit_code != 0 {
        bail!(
            "psql failed on {machine_id} (code {}): {}",
            out.exit_code,
            out.stderr.trim()
        );
    }
    Ok(out.stdout.trim().to_owned())
}

async fn wait_pg_tcp_ready(
    virtax: &VirtaxClient,
    machine_id: &str,
    database: &str,
    user: &str,
    password: &str,
    limit: Duration,
) -> Result<u64> {
    let t0 = Instant::now();
    let deadline = t0 + limit;
    loop {
        // TCP loopback check avoids the postgres:17-alpine temporary initdb Unix socket race.
        let ok = match virtax
            .inside_exec(
                machine_id,
                vec![
                    "psql".into(),
                    "-h".into(),
                    "127.0.0.1".into(),
                    "-p".into(),
                    "5432".into(),
                    "-U".into(),
                    user.into(),
                    "-d".into(),
                    database.into(),
                    "-X".into(),
                    "-t".into(),
                    "-A".into(),
                    "-c".into(),
                    "SELECT 1;".into(),
                ],
                pg_exec_env(password),
                Some(3),
            )
            .await
        {
            Ok(out) => out.exit_code == 0 && out.stdout.trim() == "1",
            Err(_) => false,
        };
        if ok {
            return Ok(u64::try_from(t0.elapsed().as_millis()).unwrap_or(u64::MAX));
        }
        if Instant::now() >= deadline {
            bail!("timed out waiting for PostgreSQL TCP readiness on {machine_id}");
        }
        tokio::time::sleep(Duration::from_millis(120)).await;
    }
}

async fn call_inspect_with_retry(
    virtax: &VirtaxClient,
    machine_id: &str,
    database: &str,
    target_relation: &str,
    limit: Duration,
) -> Result<InspectReply> {
    let deadline = Instant::now() + limit;
    loop {
        let req = InspectRequest {
            database: database.to_owned(),
            target_relation: target_relation.to_owned(),
        };
        let err_msg = match virtax
            .inside_call::<_, InspectReply>(machine_id, GUEST_SERVICE_NAME, METHOD_INSPECT, &req)
            .await
        {
            Ok(rep) if rep.ok => return Ok(rep),
            Ok(rep) => rep.error,
            Err(e) => e.to_string(),
        };
        if Instant::now() >= deadline {
            bail!("warmbranch-guest Inspect failed on {machine_id}: {err_msg}");
        }
        tokio::time::sleep(Duration::from_millis(120)).await;
    }
}

async fn call_verify_with_retry(
    virtax: &VirtaxClient,
    machine_id: &str,
    req: &VerifyBranchRequest,
    limit: Duration,
) -> Result<VerifyBranchReply> {
    let deadline = Instant::now() + limit;
    loop {
        match virtax
            .inside_call::<_, VerifyBranchReply>(machine_id, GUEST_SERVICE_NAME, METHOD_VERIFY, req)
            .await
        {
            Ok(rep) if rep.ok => return Ok(rep),
            Ok(rep) => {
                if Instant::now() >= deadline {
                    return Ok(rep);
                }
            }
            Err(e) => {
                if Instant::now() >= deadline {
                    bail!("warmbranch-guest VerifyBranch RPC failed on {machine_id}: {e}");
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(120)).await;
    }
}

#[derive(Debug, Clone)]
pub struct InitSourceOpts {
    pub name: String,
    pub image: String,
    pub cpus: u32,
    pub memory_mb: u64,
    pub disk_gb: u64,
    pub database: String,
    pub target_relation: String,
    pub password: String,
    pub shared_buffers: String,
    pub port: Option<u16>,
    pub seed_pgbench_scale: u32,
    pub prewarm: bool,
    pub host_service_endpoint: String,
}

#[derive(Debug, Serialize)]
pub struct InitSourceReport {
    pub source: SourceRecord,
    pub pg_ready_ms: u64,
    pub seed_ms: u64,
    pub prewarm_ms: u64,
    pub total_ms: u64,
    pub resident_buffers_total: u64,
    pub resident_buffers_target: u64,
    pub database_size_bytes: u64,
}

pub async fn init_source(
    virtax: &VirtaxClient,
    cfg: &ContextConfig,
    opts: InitSourceOpts,
) -> Result<InitSourceReport> {
    let t_total = Instant::now();
    let journal = Journal::open(&cfg.db_path)?;
    if journal.get_source(&opts.name)?.is_some() {
        bail!("source {:?} already exists in journal", opts.name);
    }
    let proxy_port = match opts.port {
        Some(p) => p,
        None => journal.next_free_port(15432)?,
    };
    let op_id = new_op_id("init-source");
    let mut res = OperationResources::default();
    journal.begin_op(&op_id, "init-source", &opts.name, "REQUESTED")?;

    let net = virtax
        .create_network(
            &format!("wb-net-{}", opts.name),
            &[("warmbranch", "true"), ("wb-source", &opts.name)],
        )
        .await?;
    res.network_ids.push(net.id.clone());
    journal.update_op(&op_id, "NETWORK_CREATED", &res, None)?;

    let boot_name = format!("wb-boot-{}", opts.name);
    let data_name = format!("wb-pgdata-{}", opts.name);
    let (boot_res, data_res) = tokio::join!(
        virtax.disk_from_image(
            &opts.image,
            &boot_name,
            &[("warmbranch", "true"), ("wb-role", "boot")],
        ),
        virtax.disk_create(
            opts.disk_gb << 30,
            &data_name,
            &[("warmbranch", "true"), ("wb-role", "pgdata")],
        ),
    );
    if let Ok(ref d) = boot_res {
        res.disk_ids.push(d.id.clone());
    }
    if let Ok(ref d) = data_res {
        res.disk_ids.push(d.id.clone());
    }
    journal.update_op(&op_id, "DISKS_CREATED", &res, None)?;
    let boot_d = boot_res?;
    let data_d = data_res?;

    tokio::try_join!(virtax.disk_ready(&boot_d.id), virtax.disk_ready(&data_d.id),)?;

    let guest_cfg = serde_json::json!({
        "host_service_endpoint": opts.host_service_endpoint,
        "pg_host": "127.0.0.1",
        "pg_port": 5432,
        "pg_user": "postgres",
        "pg_password": opts.password,
        "database": opts.database,
        "target_relation": opts.target_relation,
        "branch_name": opts.name,
    })
    .to_string();

    let machine = virtax
        .create_pg_source_machine(PgSourceSpec {
            name: format!("wb-src-{}", opts.name),
            boot_disk_id: boot_d.id.clone(),
            data_disk_id: data_d.id.clone(),
            network_id: net.id.clone(),
            cpus: opts.cpus,
            memory_bytes: opts.memory_mb << 20,
            database: opts.database.clone(),
            password: opts.password.clone(),
            shared_buffers: opts.shared_buffers.clone(),
            guest_service_name: GUEST_SERVICE_NAME.to_owned(),
            guest_service_config_json: guest_cfg,
            labels: vec![
                ("warmbranch".into(), "true".into()),
                ("wb-kind".into(), "source".into()),
                ("wb-name".into(), opts.name.clone()),
            ],
        })
        .await?;
    res.machine_ids.push(machine.id.clone());
    journal.update_op(&op_id, "MACHINE_CREATED", &res, None)?;

    virtax
        .machine_wait_phase(&machine.id, Phase::Running, Duration::from_secs(60))
        .await?;

    let pg_ready_ms = wait_pg_tcp_ready(
        virtax,
        &machine.id,
        &opts.database,
        "postgres",
        &opts.password,
        Duration::from_secs(60),
    )
    .await?;

    run_psql_inside(
        virtax,
        &machine.id,
        &opts.database,
        "postgres",
        &opts.password,
        "CREATE EXTENSION IF NOT EXISTS pg_buffercache; CREATE EXTENSION IF NOT EXISTS pg_prewarm;",
        15,
    )
    .await?;

    let mut seed_ms = 0u64;
    if opts.seed_pgbench_scale > 0 {
        let t_seed = Instant::now();
        let out = virtax
            .inside_exec(
                &machine.id,
                vec![
                    "pgbench".into(),
                    "-h".into(),
                    "127.0.0.1".into(),
                    "-p".into(),
                    "5432".into(),
                    "-U".into(),
                    "postgres".into(),
                    "-i".into(),
                    "-s".into(),
                    opts.seed_pgbench_scale.to_string(),
                    opts.database.clone(),
                ],
                pg_exec_env(&opts.password),
                Some(300),
            )
            .await?;
        if out.exit_code != 0 {
            bail!("pgbench init failed: {}", out.stderr.trim());
        }
        run_psql_inside(
            virtax,
            &machine.id,
            &opts.database,
            "postgres",
            &opts.password,
            "CHECKPOINT;",
            120,
        )
        .await?;
        run_psql_inside(
            virtax,
            &machine.id,
            &opts.database,
            "postgres",
            &opts.password,
            "VACUUM ANALYZE;",
            120,
        )
        .await?;
        seed_ms = u64::try_from(t_seed.elapsed().as_millis()).unwrap_or(u64::MAX);
    }

    let mut prewarm_ms = 0u64;
    if opts.prewarm && opts.seed_pgbench_scale > 0 {
        let t_pw = Instant::now();
        run_psql_inside(
            virtax,
            &machine.id,
            &opts.database,
            "postgres",
            &opts.password,
            "SELECT pg_prewarm('pgbench_accounts', 'buffer'); SELECT pg_prewarm('pgbench_accounts_pkey', 'buffer');",
            60,
        )
        .await?;
        prewarm_ms = u64::try_from(t_pw.elapsed().as_millis()).unwrap_or(u64::MAX);
    }

    let inspected = call_inspect_with_retry(
        virtax,
        &machine.id,
        &opts.database,
        &opts.target_relation,
        Duration::from_secs(15),
    )
    .await?;

    let rec = SourceRecord {
        name: opts.name.clone(),
        machine_id: machine.id.clone(),
        network_id: net.id.clone(),
        boot_disk_id: boot_d.id.clone(),
        data_disk_id: data_d.id.clone(),
        database: opts.database,
        target_relation: opts.target_relation,
        pg_user: "postgres".to_owned(),
        pg_password: opts.password,
        postmaster_start_time: inspected.postmaster_start_time,
        proxy_port,
        state: "SERVING".to_owned(),
        created_at_ms: now_ms(),
    };
    journal.upsert_source(&rec)?;
    journal.update_op(&op_id, "COMMITTED", &res, None)?;
    let _ = notify_proxy(&cfg.proxy_control, "/reload", Duration::from_secs(3)).await;

    Ok(InitSourceReport {
        source: rec,
        pg_ready_ms,
        seed_ms,
        prewarm_ms,
        total_ms: u64::try_from(t_total.elapsed().as_millis()).unwrap_or(u64::MAX),
        resident_buffers_total: inspected.resident_buffers_total,
        resident_buffers_target: inspected.resident_buffers_target,
        database_size_bytes: inspected.database_size_bytes,
    })
}

#[derive(Debug, Serialize)]
pub struct SnapshotReport {
    pub snapshot: SnapshotRecord,
    pub prepare_ms: u64,
    pub checkpoint_ms: u64,
    pub capture_ms: u64,
    pub pin_ms: u64,
    pub total_ms: u64,
    pub proxy_drained: Option<bool>,
}

pub async fn create_snapshot(
    virtax: &VirtaxClient,
    cfg: &ContextConfig,
    source_name: &str,
    snap_name: &str,
    run_checkpoint: bool,
    pin_point: bool,
    drain_ms: u32,
) -> Result<SnapshotReport> {
    let t_total = Instant::now();
    let journal = Journal::open(&cfg.db_path)?;
    let src = journal
        .get_source(source_name)?
        .ok_or_else(|| anyhow!("unknown source {source_name:?}"))?;
    if journal.get_snapshot(snap_name)?.is_some() {
        bail!("snapshot {snap_name:?} already exists");
    }

    let op_id = new_op_id("snapshot");
    let mut res = OperationResources {
        source_to_restore: Some(src.name.clone()),
        ..Default::default()
    };
    journal.begin_op(&op_id, "snapshot", snap_name, "DRAINING")?;
    journal.update_op(&op_id, "DRAINING", &res, None)?;
    journal.set_source_state(&src.name, "DRAINING")?;

    let proxy_drain_resp = notify_proxy(
        &cfg.proxy_control,
        &format!("/drain/{}?timeout_ms={drain_ms}", src.name),
        Duration::from_millis(u64::from(drain_ms) + 2000),
    )
    .await;
    let proxy_drained = proxy_drain_resp
        .as_ref()
        .and_then(|v| v["drained"].as_bool());

    let result: Result<SnapshotReport> = async {
        let t_prep = Instant::now();
        let prep: PrepareCaptureReply = virtax
            .inside_call(
                &src.machine_id,
                GUEST_SERVICE_NAME,
                METHOD_PREPARE,
                &PrepareCaptureRequest {
                    database: src.database.clone(),
                    target_relation: src.target_relation.clone(),
                    run_checkpoint,
                    drain_timeout_ms: drain_ms,
                },
            )
            .await?;
        if !prep.ok {
            bail!("PrepareCapture failed on {}: {}", src.name, prep.error);
        }
        let prepare_ms = u64::try_from(t_prep.elapsed().as_millis()).unwrap_or(u64::MAX);

        journal.set_source_state(&src.name, "CAPTURING")?;
        journal.update_op(&op_id, "CAPTURING", &res, None)?;

        let t_cap = Instant::now();
        let point = virtax
            .machine_capture(
                &src.machine_id,
                &format!("wb-pt-{snap_name}"),
                &[
                    ("warmbranch", "true"),
                    ("wb-source", &src.name),
                    ("wb-snapshot", snap_name),
                ],
            )
            .await?;
        res.point_ids.push(point.id.clone());
        journal.update_op(&op_id, "POINT_CREATED", &res, None)?;

        let ready_point = virtax.point_ready(&point.id).await?;
        let capture_ms = u64::try_from(t_cap.elapsed().as_millis()).unwrap_or(u64::MAX);

        let mut pin_ms = 0u64;
        if pin_point {
            let t_pin = Instant::now();
            virtax.point_pin(&ready_point.id).await?;
            pin_ms = u64::try_from(t_pin.elapsed().as_millis()).unwrap_or(u64::MAX);
        }

        let (pt_boot_disk, pt_data_disk) = extract_point_disks(&ready_point)?;
        let snap = SnapshotRecord {
            name: snap_name.to_owned(),
            source_name: src.name.clone(),
            point_id: ready_point.id,
            boot_disk_id: pt_boot_disk,
            data_disk_id: pt_data_disk,
            postmaster_start_time: prep.postmaster_start_time,
            wal_lsn: prep.current_wal_lsn,
            resident_buffers_target: prep.resident_buffers_target,
            pinned: pin_point,
            state: "READY".to_owned(),
            created_at_ms: now_ms(),
        };
        journal.upsert_snapshot(&snap)?;
        journal.update_op(&op_id, "COMMITTED", &res, None)?;

        Ok(SnapshotReport {
            snapshot: snap,
            prepare_ms,
            checkpoint_ms: prep.checkpoint_ms,
            capture_ms,
            pin_ms,
            total_ms: u64::try_from(t_total.elapsed().as_millis()).unwrap_or(u64::MAX),
            proxy_drained,
        })
    }
    .await;

    // Always restore source admission & state even if capture failed.
    let _ = notify_proxy(
        &cfg.proxy_control,
        &format!("/resume/{}", src.name),
        Duration::from_secs(3),
    )
    .await;
    let _ = journal.set_source_state(&src.name, "SERVING");
    if let Err(ref e) = result {
        let _ = journal.update_op(&op_id, "FAILED", &res, Some(&e.to_string()));
    }
    result
}

#[derive(Debug, Serialize)]
pub struct BranchReport {
    pub branch: BranchRecord,
    /// Observed placement, not the request sent to the scheduler.
    pub source_worker: Option<String>,
    pub branch_worker: Option<String>,
    pub pin_wait_ms: u64,
    pub copy_to_sql_ms: u64,
    pub after_sql_ms: u64,
    pub implicit_snapshot_ms: u64,
    pub disk_copy_ms: u64,
    pub machine_create_ms: u64,
    pub verify_ms: u64,
    pub total_ms: u64,
    pub attested_machine_id: String,
    pub postmaster_preserved: bool,
    pub writable: bool,
    pub terminated_stale_backends: u32,
    pub hooks_seen: Vec<String>,
}

pub async fn create_branch(
    virtax: &VirtaxClient,
    cfg: &ContextConfig,
    from_name: &str,
    branch_name: &str,
    port: Option<u16>,
    checkpoint_if_source: bool,
) -> Result<BranchReport> {
    create_branch_on(
        virtax,
        cfg,
        from_name,
        branch_name,
        port,
        checkpoint_if_source,
        None,
    )
    .await
}

/// Placement is explicit. Pinning warms a worker but cannot choose it.
pub async fn create_branch_on(
    virtax: &VirtaxClient,
    cfg: &ContextConfig,
    from_name: &str,
    branch_name: &str,
    port: Option<u16>,
    checkpoint_if_source: bool,
    worker: Option<&str>,
) -> Result<BranchReport> {
    if worker.is_some_and(|w| w.is_empty() || w.trim() != w || w.chars().any(char::is_control)) {
        bail!("invalid worker name");
    }
    let t_total = Instant::now();
    let journal = Journal::open(&cfg.db_path)?;
    if journal.get_branch(branch_name)?.is_some() {
        bail!("branch {branch_name:?} already exists");
    }

    let mut implicit_snapshot_ms = 0u64;
    let snap = if let Some(s) = journal.get_snapshot(from_name)? {
        s
    } else if journal.get_source(from_name)?.is_some() {
        let auto_snap = format!("{from_name}-auto-{}", now_ms());
        let rep = create_snapshot(
            virtax,
            cfg,
            from_name,
            &auto_snap,
            checkpoint_if_source,
            true,
            3000,
        )
        .await?;
        implicit_snapshot_ms = rep.total_ms;
        rep.snapshot
    } else {
        bail!("neither snapshot nor source named {from_name:?} exists");
    };

    let src = journal.get_source(&snap.source_name)?.ok_or_else(|| {
        anyhow!(
            "source {:?} for snapshot {:?} missing",
            snap.source_name,
            snap.name
        )
    })?;
    let source_worker = if worker.is_some() {
        virtax.machine_get(&src.machine_id).await?.on
    } else {
        None
    };
    let pin_wait_ms = match worker {
        Some(target) => crate::placement::wait_local(virtax, &snap.point_id, target).await?,
        None => 0,
    };
    let proxy_port = match port {
        Some(p) => p,
        None => journal.next_free_port(15433)?,
    };

    let op_id = new_op_id("branch");
    let mut res = OperationResources::default();
    journal.begin_op(&op_id, "branch", branch_name, "REQUESTED")?;

    let br_boot_name = format!("wb-br-boot-{branch_name}");
    let br_data_name = format!("wb-br-pgdata-{branch_name}");
    let br_labels = [("warmbranch", "true"), ("wb-branch", branch_name)];
    let t_copy = Instant::now();
    let (boot_res, data_res) = tokio::join!(
        virtax.disk_copy(&snap.boot_disk_id, &br_boot_name, &br_labels),
        virtax.disk_copy(&snap.data_disk_id, &br_data_name, &br_labels),
    );
    if let Ok(ref d) = boot_res {
        res.disk_ids.push(d.id.clone());
    }
    if let Ok(ref d) = data_res {
        res.disk_ids.push(d.id.clone());
    }
    journal.update_op(&op_id, "DISK_ALLOCATED", &res, None)?;
    let boot_copy = boot_res?;
    let data_copy = data_res?;

    tokio::try_join!(
        virtax.disk_ready(&boot_copy.id),
        virtax.disk_ready(&data_copy.id),
    )?;
    let disk_copy_ms = u64::try_from(t_copy.elapsed().as_millis()).unwrap_or(u64::MAX);

    let t_mch = Instant::now();
    let machine = virtax
        .create_machine_from_point_on(
            &format!("wb-br-{branch_name}"),
            &snap.point_id,
            &boot_copy.id,
            &data_copy.id,
            &src.network_id,
            &[
                ("warmbranch", "true"),
                ("wb-kind", "branch"),
                ("wb-branch", branch_name),
                ("wb-source", &src.name),
            ],
            worker,
        )
        .await?;
    res.machine_ids.push(machine.id.clone());
    journal.update_op(&op_id, "MACHINE_CREATED", &res, None)?;

    let running = virtax
        .machine_wait_phase(&machine.id, Phase::Running, Duration::from_secs(60))
        .await?;
    crate::placement::check(worker, running.on.as_deref())?;
    let machine_create_ms = u64::try_from(t_mch.elapsed().as_millis()).unwrap_or(u64::MAX);

    // Same timing boundary as the disk control; do not publish until attested.
    wait_pg_tcp_ready(
        virtax,
        &machine.id,
        &src.database,
        &src.pg_user,
        &src.pg_password,
        Duration::from_secs(60),
    )
    .await?;
    let copy_to_sql_ms = t_copy.elapsed().as_millis() as u64;
    let t_ver = Instant::now();
    let ver = call_verify_with_retry(
        virtax,
        &machine.id,
        &VerifyBranchRequest {
            branch_name: branch_name.to_owned(),
            database: src.database.clone(),
            target_relation: src.target_relation.clone(),
            expected_postmaster_start_time: snap.postmaster_start_time.clone(),
            check_writable: true,
        },
        Duration::from_secs(15),
    )
    .await?;
    let verify_ms = u64::try_from(t_ver.elapsed().as_millis()).unwrap_or(u64::MAX);

    if !ver.ok {
        let msg = format!("branch verification failed: {}", ver.error);
        let _ = journal.update_op(&op_id, "VERIFY_FAILED", &res, Some(&msg));
        bail!("{msg}");
    }
    if ver.attested_machine_id != machine.id {
        let msg = format!(
            "Hosted.WhoIs attestation mismatch: expected {}, guest reported {}",
            machine.id, ver.attested_machine_id
        );
        let _ = journal.update_op(&op_id, "VERIFY_FAILED", &res, Some(&msg));
        bail!("{msg}");
    }

    let rec = BranchRecord {
        name: branch_name.to_owned(),
        source_name: src.name.clone(),
        snapshot_name: snap.name.clone(),
        machine_id: machine.id.clone(),
        network_id: src.network_id.clone(),
        boot_disk_id: boot_copy.id,
        data_disk_id: data_copy.id,
        proxy_port,
        state: "PUBLISHED".to_owned(),
        postmaster_start_time: ver.postmaster_start_time,
        resident_buffers_target: ver.resident_buffers_target,
        created_at_ms: now_ms(),
    };
    journal.upsert_branch(&rec)?;
    journal.update_op(&op_id, "COMMITTED", &res, None)?;
    let _ = notify_proxy(&cfg.proxy_control, "/reload", Duration::from_secs(3)).await;

    Ok(BranchReport {
        source_worker,
        branch_worker: running.on,
        pin_wait_ms,
        copy_to_sql_ms,
        after_sql_ms: t_ver.elapsed().as_millis() as u64,
        branch: rec,
        implicit_snapshot_ms,
        disk_copy_ms,
        machine_create_ms,
        verify_ms,
        total_ms: u64::try_from(t_total.elapsed().as_millis()).unwrap_or(u64::MAX),
        attested_machine_id: ver.attested_machine_id,
        postmaster_preserved: ver.postmaster_preserved,
        writable: ver.writable,
        terminated_stale_backends: ver.terminated_stale_backends,
        hooks_seen: ver.hooks_seen,
    })
}

pub async fn inspect_target(
    virtax: &VirtaxClient,
    cfg: &ContextConfig,
    name: &str,
) -> Result<InspectReply> {
    let journal = Journal::open(&cfg.db_path)?;
    if let Some(src) = journal.get_source(name)? {
        return call_inspect_with_retry(
            virtax,
            &src.machine_id,
            &src.database,
            &src.target_relation,
            Duration::from_secs(10),
        )
        .await;
    }
    if let Some(br) = journal.get_branch(name)? {
        let src = journal.get_source(&br.source_name)?;
        let db = src.as_ref().map(|s| s.database.as_str()).unwrap_or("bench");
        let rel = src
            .as_ref()
            .map(|s| s.target_relation.as_str())
            .unwrap_or("pgbench_accounts");
        return call_inspect_with_retry(virtax, &br.machine_id, db, rel, Duration::from_secs(10))
            .await;
    }
    bail!("no source or branch named {name:?} in journal")
}

#[derive(Debug, Serialize)]
pub struct LifecycleReport {
    pub name: String,
    pub machine_id: String,
    pub action: String,
    pub duration_ms: u64,
    pub phase: String,
    pub postmaster_start_time: Option<String>,
    pub resident_buffers_target: Option<u64>,
    pub hooks_seen: Vec<String>,
}

pub async fn hibernate_target(
    virtax: &VirtaxClient,
    cfg: &ContextConfig,
    name: &str,
) -> Result<LifecycleReport> {
    let journal = Journal::open(&cfg.db_path)?;
    let (machine_id, is_branch) = if let Some(b) = journal.get_branch(name)? {
        (b.machine_id, true)
    } else if let Some(s) = journal.get_source(name)? {
        (s.machine_id, false)
    } else {
        bail!("no source or branch named {name:?}");
    };
    let t0 = Instant::now();
    virtax.machine_hibernate(&machine_id).await?;
    let m = virtax
        .machine_wait_phase(&machine_id, Phase::Hibernated, Duration::from_secs(45))
        .await?;
    if is_branch {
        journal.set_branch_state(name, "HIBERNATED")?;
    } else {
        journal.set_source_state(name, "HIBERNATED")?;
    }
    Ok(LifecycleReport {
        name: name.to_owned(),
        machine_id,
        action: "hibernate".to_owned(),
        duration_ms: u64::try_from(t0.elapsed().as_millis()).unwrap_or(u64::MAX),
        phase: m.phase().as_str_name().to_owned(),
        postmaster_start_time: None,
        resident_buffers_target: None,
        hooks_seen: Vec::new(),
    })
}

pub async fn wake_target(
    virtax: &VirtaxClient,
    cfg: &ContextConfig,
    name: &str,
) -> Result<LifecycleReport> {
    let journal = Journal::open(&cfg.db_path)?;
    let (machine_id, is_branch, db, rel) = if let Some(b) = journal.get_branch(name)? {
        let src = journal.get_source(&b.source_name)?;
        (
            b.machine_id,
            true,
            src.as_ref()
                .map(|s| s.database.clone())
                .unwrap_or_else(|| "bench".into()),
            src.as_ref()
                .map(|s| s.target_relation.clone())
                .unwrap_or_else(|| "pgbench_accounts".into()),
        )
    } else if let Some(s) = journal.get_source(name)? {
        (s.machine_id, false, s.database, s.target_relation)
    } else {
        bail!("no source or branch named {name:?}");
    };

    let t0 = Instant::now();
    virtax.machine_wake(&machine_id).await?;
    let m = virtax
        .machine_wait_phase(&machine_id, Phase::Running, Duration::from_secs(30))
        .await?;
    let rep =
        call_inspect_with_retry(virtax, &machine_id, &db, &rel, Duration::from_secs(15)).await?;
    if is_branch {
        journal.set_branch_state(name, "PUBLISHED")?;
    } else {
        journal.set_source_state(name, "SERVING")?;
    }
    Ok(LifecycleReport {
        name: name.to_owned(),
        machine_id,
        action: "wake".to_owned(),
        duration_ms: u64::try_from(t0.elapsed().as_millis()).unwrap_or(u64::MAX),
        phase: m.phase().as_str_name().to_owned(),
        postmaster_start_time: Some(rep.postmaster_start_time),
        resident_buffers_target: Some(rep.resident_buffers_target),
        hooks_seen: rep.hooks_seen,
    })
}

#[derive(Debug, Serialize)]
pub struct ReconcileReport {
    pub incomplete_ops_found: usize,
    pub dry_run: bool,
    pub cleaned_machines: Vec<String>,
    pub cleaned_points: Vec<String>,
    pub cleaned_disks: Vec<String>,
    pub cleaned_networks: Vec<String>,
    pub restored_sources: Vec<String>,
}

pub async fn reconcile(
    virtax: &VirtaxClient,
    cfg: &ContextConfig,
    dry_run: bool,
) -> Result<ReconcileReport> {
    let journal = Journal::open(&cfg.db_path)?;
    let ops = journal.list_incomplete_ops()?;
    let mut failed_cleanup = Vec::new();

    // Collect every resource currently referenced by committed entities so we never delete live assets.
    let mut protected_machines = HashSet::new();
    let mut protected_points = HashSet::new();
    let mut protected_disks = HashSet::new();
    let mut protected_networks = HashSet::new();
    for s in journal.list_sources()? {
        protected_machines.insert(s.machine_id);
        protected_disks.insert(s.boot_disk_id);
        protected_disks.insert(s.data_disk_id);
        protected_networks.insert(s.network_id);
    }
    for sn in journal.list_snapshots()? {
        protected_points.insert(sn.point_id);
        protected_disks.insert(sn.boot_disk_id);
        protected_disks.insert(sn.data_disk_id);
    }
    for b in journal.list_branches()? {
        protected_machines.insert(b.machine_id);
        protected_disks.insert(b.boot_disk_id);
        protected_disks.insert(b.data_disk_id);
        protected_networks.insert(b.network_id);
    }

    let mut report = ReconcileReport {
        incomplete_ops_found: ops.len(),
        dry_run,
        cleaned_machines: Vec::new(),
        cleaned_points: Vec::new(),
        cleaned_disks: Vec::new(),
        cleaned_networks: Vec::new(),
        restored_sources: Vec::new(),
    };

    for op in ops {
        info!(op_id = %op.op_id, kind = %op.kind, state = %op.state, "reconciling incomplete WAL op");
        let mut errors: Vec<String> = Vec::new();
        for mch in &op.resources.machine_ids {
            if !protected_machines.contains(mch) {
                if dry_run {
                    report.cleaned_machines.push(mch.clone());
                } else {
                    match virtax.stop_and_remove_machine(mch).await {
                        Ok(()) => report.cleaned_machines.push(mch.clone()),
                        Err(err) => {
                            warn!(op_id = %op.op_id, machine = %mch, %err, "reconcile failed to remove machine");
                            errors.push(format!("machine {mch}: {err}"));
                        }
                    }
                }
            }
        }
        for pt in &op.resources.point_ids {
            if !protected_points.contains(pt) {
                if dry_run {
                    report.cleaned_points.push(pt.clone());
                } else {
                    match virtax.point_remove(pt).await {
                        Ok(()) => report.cleaned_points.push(pt.clone()),
                        Err(err) => {
                            warn!(op_id = %op.op_id, point = %pt, %err, "reconcile failed to remove point");
                            errors.push(format!("point {pt}: {err}"));
                        }
                    }
                }
            }
        }
        for dsk in &op.resources.disk_ids {
            if !protected_disks.contains(dsk) {
                if dry_run {
                    report.cleaned_disks.push(dsk.clone());
                } else {
                    match virtax.disk_remove(dsk).await {
                        Ok(()) => report.cleaned_disks.push(dsk.clone()),
                        Err(err) => {
                            warn!(op_id = %op.op_id, disk = %dsk, %err, "reconcile failed to remove disk");
                            errors.push(format!("disk {dsk}: {err}"));
                        }
                    }
                }
            }
        }
        for net in &op.resources.network_ids {
            if !protected_networks.contains(net) {
                if dry_run {
                    report.cleaned_networks.push(net.clone());
                } else {
                    match virtax.remove_network(net).await {
                        Ok(()) => report.cleaned_networks.push(net.clone()),
                        Err(err) => {
                            warn!(op_id = %op.op_id, network = %net, %err, "reconcile failed to remove network");
                            errors.push(format!("network {net}: {err}"));
                        }
                    }
                }
            }
        }
        if let Some(src_name) = &op.resources.source_to_restore {
            if !dry_run {
                let _ = notify_proxy(
                    &cfg.proxy_control,
                    &format!("/resume/{src_name}"),
                    Duration::from_secs(3),
                )
                .await;
                let _ = journal.set_source_state(src_name, "SERVING");
            }
            report.restored_sources.push(src_name.clone());
        }
        if !dry_run {
            if errors.is_empty() {
                journal.update_op(
                    &op.op_id,
                    "ROLLED_BACK",
                    &op.resources,
                    Some("reconciled after crash"),
                )?;
            } else {
                let joined = errors.join("; ");
                journal.update_op(&op.op_id, "RECONCILE_RETRY", &op.resources, Some(&joined))?;
                failed_cleanup.push(op.op_id.clone());
            }
        }
    }

    // Also recover any source left stuck in DRAINING/CAPTURING even if op was missing.
    for s in journal.list_sources()? {
        if s.state == "DRAINING" || s.state == "CAPTURING" {
            if !dry_run {
                let _ = notify_proxy(
                    &cfg.proxy_control,
                    &format!("/resume/{}", s.name),
                    Duration::from_secs(3),
                )
                .await;
                let _ = journal.set_source_state(&s.name, "SERVING");
            }
            if !report.restored_sources.contains(&s.name) {
                report.restored_sources.push(s.name);
            }
        }
    }

    if !failed_cleanup.is_empty() {
        bail!(
            "cleanup incomplete, retry reconcile for operations: {}",
            failed_cleanup.join(", ")
        );
    }
    Ok(report)
}

pub async fn remove_named(
    virtax: &VirtaxClient,
    cfg: &ContextConfig,
    name: &str,
) -> Result<String> {
    let journal = Journal::open(&cfg.db_path)?;
    if let Some(b) = journal.get_branch(name)? {
        virtax.stop_and_remove_machine(&b.machine_id).await?;
        virtax.disk_remove(&b.boot_disk_id).await?;
        virtax.disk_remove(&b.data_disk_id).await?;
        journal.delete_branch(name)?;
        let _ = notify_proxy(&cfg.proxy_control, "/reload", Duration::from_secs(3)).await;
        return Ok(format!("removed branch {name} ({})", b.machine_id));
    }
    if let Some(sn) = journal.get_snapshot(name)? {
        // Ensure no active branch still references this snapshot.
        let deps: Vec<String> = journal
            .list_branches()?
            .into_iter()
            .filter(|b| b.snapshot_name == name)
            .map(|b| b.name)
            .collect();
        if !deps.is_empty() {
            bail!(
                "cannot remove snapshot {name:?}; branches still depend on it: {}",
                deps.join(", ")
            );
        }
        virtax.point_remove(&sn.point_id).await?;
        journal.delete_snapshot(name)?;
        return Ok(format!("removed snapshot {name} ({})", sn.point_id));
    }
    if let Some(s) = journal.get_source(name)? {
        let br_deps: Vec<String> = journal
            .list_branches()?
            .into_iter()
            .filter(|b| b.source_name == name)
            .map(|b| b.name)
            .collect();
        let sn_deps: Vec<String> = journal
            .list_snapshots()?
            .into_iter()
            .filter(|sn| sn.source_name == name)
            .map(|sn| sn.name)
            .collect();
        if !br_deps.is_empty() || !sn_deps.is_empty() {
            bail!(
                "cannot remove source {name:?}; remove dependent branches ({br_deps:?}) and snapshots ({sn_deps:?}) first (or use destroy-all)"
            );
        }
        virtax.stop_and_remove_machine(&s.machine_id).await?;
        virtax.disk_remove(&s.boot_disk_id).await?;
        virtax.disk_remove(&s.data_disk_id).await?;
        virtax.remove_network(&s.network_id).await?;
        journal.delete_source(name)?;
        let _ = notify_proxy(&cfg.proxy_control, "/reload", Duration::from_secs(3)).await;
        return Ok(format!("removed source {name} ({})", s.machine_id));
    }
    bail!("no branch, snapshot, or source named {name:?}")
}

pub async fn destroy_all(virtax: &VirtaxClient, cfg: &ContextConfig) -> Result<()> {
    let journal = Journal::open(&cfg.db_path)?;
    // 1. Branches
    for b in journal.list_branches()? {
        virtax.stop_and_remove_machine(&b.machine_id).await?;
        virtax.disk_remove(&b.boot_disk_id).await?;
        virtax.disk_remove(&b.data_disk_id).await?;
        journal.delete_branch(&b.name)?;
    }
    // 2. Snapshots (unpin + remove point; releases frozen disks)
    for sn in journal.list_snapshots()? {
        virtax.point_remove(&sn.point_id).await?;
        journal.delete_snapshot(&sn.name)?;
    }
    // 3. Sources
    for s in journal.list_sources()? {
        virtax.stop_and_remove_machine(&s.machine_id).await?;
        virtax.disk_remove(&s.boot_disk_id).await?;
        virtax.disk_remove(&s.data_disk_id).await?;
        virtax.remove_network(&s.network_id).await?;
        journal.delete_source(&s.name)?;
    }
    // 4. Reconcile any leftover incomplete ops
    let _ = reconcile(virtax, cfg, false).await?;
    let _ = notify_proxy(&cfg.proxy_control, "/reload", Duration::from_secs(3)).await;
    Ok(())
}

#[derive(Debug, Serialize)]
pub struct QuerySample {
    pub execution_ms: f64,
    pub shared_hit: u64,
    pub shared_read: u64,
}

#[derive(Debug, Serialize)]
pub struct BenchSide {
    pub create_to_sql_ms: u64,
    pub verify_and_publish_ms: Option<u64>,
    pub buffers_before_first_query: u64,
    pub postmaster_preserved: bool,
    pub first_lookup_5k: QuerySample,
    pub second_lookup_5k: QuerySample,
    pub pgbench_select_tps: f64,
}

#[derive(Debug, Serialize)]
pub struct BenchReport {
    pub scale: u32,
    pub database_size_bytes: u64,
    pub source_buffers: u64,
    pub warm_branch: BenchSide,
    pub cold_disk_branch: BenchSide,
    pub hibernate_ms: u64,
    pub wake_to_sql_ms: u64,
    pub post_wake_lookup_5k: QuerySample,
    pub post_wake_buffers: u64,
    pub cluster_ram_used_before_bytes: u64,
    pub cluster_ram_used_peak_bytes: u64,
}

fn parse_explain_json(raw: &str) -> Result<QuerySample> {
    let v: serde_json::Value =
        serde_json::from_str(raw).with_context(|| format!("parse EXPLAIN JSON: {raw}"))?;
    let root = v
        .as_array()
        .and_then(|a| a.first())
        .ok_or_else(|| anyhow!("empty EXPLAIN JSON array"))?;
    let execution_ms = root["Execution Time"]
        .as_f64()
        .context("missing execution time")?;
    if !execution_ms.is_finite() || execution_ms <= 0.0 {
        bail!("invalid execution time");
    }
    let plan = &root["Plan"];
    let shared_hit = plan["Shared Hit Blocks"]
        .as_u64()
        .context("missing shared hits")?;
    let shared_read = plan["Shared Read Blocks"]
        .as_u64()
        .context("missing shared reads")?;
    Ok(QuerySample {
        execution_ms,
        shared_hit,
        shared_read,
    })
}

fn validate_lookup_plan(raw: &str) -> Result<()> {
    let value: serde_json::Value = serde_json::from_str(raw)?;
    let mut nodes = vec![&value[0]["Plan"]];
    let mut scans = 0;
    while let Some(node) = nodes.pop() {
        if let Some(children) = node["Plans"].as_array() {
            nodes.extend(children);
        }
        if node["Relation Name"] != "pgbench_accounts" {
            continue;
        }
        if node["Node Type"] != "Index Scan"
            || node["Actual Loops"].as_f64() != Some(5000.0)
            || node["Actual Rows"].as_f64() != Some(1.0)
            || !node["Index Cond"]
                .as_str()
                .is_some_and(|s| s.contains("aid"))
        {
            bail!("expected 5,000 one-row account index probes");
        }
        scans += 1;
    }
    if scans != 1 {
        bail!("expected exactly one account index scan node");
    }
    Ok(())
}

async fn run_5k_indexed_lookup(
    virtax: &VirtaxClient,
    machine_id: &str,
    database: &str,
    user: &str,
    password: &str,
    max_aid: u64,
) -> Result<QuerySample> {
    let sql = format!(
        "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)
         SELECT sum(abalance) FROM pgbench_accounts
         WHERE aid IN (
             SELECT ((g * 2654435761) % {max_aid}) + 1
             FROM generate_series(1, 5000) AS g
         );"
    );
    let raw = run_psql_inside(virtax, machine_id, database, user, password, &sql, 60).await?;
    validate_lookup_plan(&raw)?;
    parse_explain_json(&raw)
}

async fn run_pgbench_select(
    virtax: &VirtaxClient,
    machine_id: &str,
    database: &str,
    user: &str,
    password: &str,
) -> Result<f64> {
    let out = virtax
        .inside_exec(
            machine_id,
            vec![
                "pgbench".into(),
                "-h".into(),
                "127.0.0.1".into(),
                "-p".into(),
                "5432".into(),
                "-U".into(),
                user.into(),
                "-S".into(),
                "-c".into(),
                "4".into(),
                "-t".into(),
                "500".into(),
                database.into(),
            ],
            pg_exec_env(password),
            Some(60),
        )
        .await?;
    if out.exit_code != 0 {
        bail!("pgbench -S failed: {}", out.stderr.trim());
    }
    for line in out.stdout.lines() {
        if let Some(rest) = line.strip_prefix("tps = ")
            && let Some(num) = rest.split_whitespace().next()
            && let Ok(tps) = num.parse::<f64>()
        {
            return Ok(tps);
        }
    }
    Ok(0.0)
}

pub async fn run_benchmark(
    virtax: &VirtaxClient,
    cfg: &ContextConfig,
    source_name: Option<&str>,
    scale: u32,
    out_path: Option<&Path>,
) -> Result<BenchReport> {
    if scale == 0 {
        bail!("benchmark scale must be >= 1");
    }
    let totals_before = virtax.cluster_totals().await?;
    let mut ephemeral_source = None;
    let src_name = if let Some(existing) = source_name {
        existing.to_owned()
    } else {
        let name = format!("bench-src-{}", now_ms());
        if let Err(err) = init_source(
            virtax,
            cfg,
            InitSourceOpts {
                name: name.clone(),
                image: "postgres:17-alpine".to_owned(),
                cpus: 2,
                memory_mb: 1536,
                disk_gb: 4,
                database: "bench".to_owned(),
                target_relation: "pgbench_accounts".to_owned(),
                password: "warmbranch".to_owned(),
                shared_buffers: "512MB".to_owned(),
                port: None,
                seed_pgbench_scale: scale,
                prewarm: true,
                host_service_endpoint: DEFAULT_HOST_SERVICE_ENDPOINT.to_owned(),
            },
        )
        .await
        {
            let cleanup_errs = cleanup_named_best_effort(virtax, cfg, &name).await;
            if cleanup_errs.is_empty() {
                return Err(err);
            }
            return Err(err.context(format!(
                "ephemeral source cleanup also failed: {}",
                cleanup_errs.join("; ")
            )));
        }
        ephemeral_source = Some(name.clone());
        name
    };

    let snap_name = format!("bench-snap-{}", now_ms());
    let mut snap_started = false;
    let mut live_arms: Option<LiveTrialArms> = None;
    let mut cleanup_errors: Vec<String> = Vec::new();

    let body_res: Result<BenchReport> = async {
        let src = {
            let journal = Journal::open(&cfg.db_path)?;
            journal
                .get_source(&src_name)?
                .ok_or_else(|| anyhow!("source {src_name:?} not found"))?
        };
        let profile = inspect_and_validate_source_for_bench(virtax, &src, scale).await?;

        let max_aid = u64::from(scale.max(1)) * 100_000;
        snap_started = true;
        let snap_rep =
            create_snapshot(virtax, cfg, &src.name, &snap_name, true, true, 3000).await?;

        let trial = match run_ordered_trial(
            virtax,
            cfg,
            &OrderedTrialInput {
                src: &src,
                snap: &snap_rep.snapshot,
                profile: &profile,
                scale,
                order: TrialOrder::WarmFirst,
                tag: "bench",
                keep_arms_alive: true,
            },
        )
        .await
        {
            Ok(outcome) => outcome,
            Err(fail) => {
                cleanup_errors.extend(fail.cleanup_errors);
                return Err(fail.error);
            }
        };

        let warm_branch = trial.warm_branch;
        let cold_disk_branch = trial.cold_disk_branch;
        live_arms = trial.live_arms;
        let (warm_name, warm_machine_id) = live_arms
            .as_ref()
            .map(|l| (l.warm_branch_name.clone(), l.warm_machine_id.clone()))
            .ok_or_else(|| anyhow!("ordered trial did not retain warm arm handles"))?;

        let totals_peak = virtax.cluster_totals().await?;

        // 3. Hibernate -> Wake on WarmBranch
        let hib = hibernate_target(virtax, cfg, &warm_name).await?;
        let woke = wake_target(virtax, cfg, &warm_name).await?;
        let post_wake_q1 = run_5k_indexed_lookup(
            virtax,
            &warm_machine_id,
            &src.database,
            &src.pg_user,
            &src.pg_password,
            max_aid,
        )
        .await?;

        Ok(BenchReport {
            scale,
            database_size_bytes: profile.database_size_bytes,
            source_buffers: profile.source_buffers,
            warm_branch,
            cold_disk_branch,
            hibernate_ms: hib.duration_ms,
            wake_to_sql_ms: woke.duration_ms,
            post_wake_lookup_5k: post_wake_q1,
            post_wake_buffers: woke.resident_buffers_target.unwrap_or(0),
            cluster_ram_used_before_bytes: totals_before.memory_used,
            cluster_ram_used_peak_bytes: totals_peak.memory_used,
        })
    }
    .await;

    // 4. Always run best-effort cleanup of all temporary benchmark resources without short-circuiting.
    if let Some(live) = live_arms.take() {
        cleanup_errors.extend(cleanup_cold_arm(virtax, cfg, &live.cold).await);
        cleanup_errors.extend(cleanup_named_best_effort(virtax, cfg, &live.warm_branch_name).await);
    }
    if snap_started {
        cleanup_errors.extend(cleanup_named_best_effort(virtax, cfg, &snap_name).await);
    }
    if let Some(eph) = ephemeral_source {
        cleanup_errors.extend(cleanup_named_best_effort(virtax, cfg, &eph).await);
    }

    match body_res {
        Err(err) => {
            if cleanup_errors.is_empty() {
                Err(err)
            } else {
                Err(err.context(format!(
                    "cleanup also reported errors: {}",
                    cleanup_errors.join("; ")
                )))
            }
        }
        Ok(report) => {
            if !cleanup_errors.is_empty() {
                let joined = cleanup_errors.join("; ");
                warn!(errors = %joined, "benchmark cleanup failed");
                bail!("benchmark cleanup failed: {joined}");
            }
            if let Some(path) = out_path {
                let json = serde_json::to_string_pretty(&report)?;
                std::fs::write(path, json)
                    .with_context(|| format!("write benchmark JSON to {}", path.display()))?;
            }
            Ok(report)
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TrialOrder {
    WarmFirst,
    ColdFirst,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SourceBenchProfile {
    pub cpus: u32,
    pub memory_bytes: u64,
    pub shared_buffers: String,
    pub host_service_endpoint: String,
    pub pg_version: String,
    pub database_size_bytes: u64,
    pub source_buffers: u64,
}

pub(crate) struct OrderedTrialInput<'a> {
    pub src: &'a SourceRecord,
    pub snap: &'a SnapshotRecord,
    pub profile: &'a SourceBenchProfile,
    pub scale: u32,
    pub order: TrialOrder,
    pub tag: &'a str,
    pub keep_arms_alive: bool,
}

pub(crate) struct OrderedTrialOutcome {
    pub order: TrialOrder,
    pub warm_branch: BenchSide,
    pub cold_disk_branch: BenchSide,
    pub live_arms: Option<LiveTrialArms>,
    pub cleanup_errors: Vec<String>,
}

pub(crate) struct TrialFailure {
    pub error: anyhow::Error,
    pub cleanup_errors: Vec<String>,
}

pub(crate) struct LiveTrialArms {
    pub warm_branch_name: String,
    pub warm_machine_id: String,
    pub cold: ColdArmHandle,
}

pub(crate) struct ColdArmHandle {
    pub op_id: String,
    pub resources: OperationResources,
}

#[derive(Debug, Default, serde::Deserialize)]
#[serde(default)]
struct SafeGuestServiceConfig {
    host_service_endpoint: Option<String>,
    pg_host: Option<String>,
    pg_port: Option<u16>,
    pg_user: Option<String>,
    database: Option<String>,
    target_relation: Option<String>,
}

#[derive(Debug, Clone, serde::Deserialize)]
struct PgBenchCompatProbe {
    has_accounts: bool,
    has_branches: bool,
    has_buffercache: bool,
    branches_count: u64,
    accounts_count: u64,
    indexed_aid: bool,
    working_pages: u64,
    min_aid: Option<i64>,
    max_aid: Option<i64>,
    checkpoint_timeout: String,
    max_wal_size: String,
    log_checkpoints: String,
}

fn parse_pg_memory_bytes(raw: &str) -> Option<u128> {
    let s = raw.trim();
    if s.is_empty() {
        return None;
    }
    let digit_end = s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len());
    if digit_end == 0 {
        return None;
    }
    let value: u128 = s[..digit_end].parse().ok()?;
    if value == 0 {
        return None;
    }
    let unit = s[digit_end..].trim().to_ascii_lowercase();
    let mult: u128 = match unit.as_str() {
        "" => 8192, // PostgreSQL shared_buffers bare integers are 8kB blocks.
        "b" => 1,
        "kb" => 1024,
        "mb" => 1024 * 1024,
        "gb" => 1024 * 1024 * 1024,
        "tb" => 1024 * 1024 * 1024 * 1024,
        _ => return None,
    };
    value.checked_mul(mult)
}

fn shared_buffers_equal(a: &str, b: &str) -> bool {
    match (parse_pg_memory_bytes(a), parse_pg_memory_bytes(b)) {
        (Some(x), Some(y)) => x == y,
        _ => {
            let ta = a.trim();
            let tb = b.trim();
            !ta.is_empty() && ta.eq_ignore_ascii_case(tb)
        }
    }
}

fn validate_source_vm_compatibility(
    src: &SourceRecord,
    placed: &warmbranch_proto::virtax::cluster::Placed,
    src_inspect: &InspectReply,
) -> Result<SourceBenchProfile> {
    use warmbranch_proto::virtax::machine::{Kind, device, env_value};

    if placed.phase() != Phase::Running {
        bail!(
            "source {:?} machine {} is not running (phase={:?})",
            src.name,
            src.machine_id,
            placed.phase()
        );
    }
    if src_inspect.in_recovery {
        bail!(
            "source {:?} PostgreSQL is in recovery and incompatible with SQL benchmark comparison",
            src.name
        );
    }
    if src.target_relation != "pgbench_accounts" {
        bail!(
            "source {:?} target_relation is {:?}, expected \"pgbench_accounts\" for benchmark comparison",
            src.name,
            src.target_relation
        );
    }
    if src_inspect.shared_buffers.trim().is_empty() {
        bail!(
            "source {:?} did not report PostgreSQL shared_buffers",
            src.name
        );
    }

    let shape = placed.shape.as_ref().ok_or_else(|| {
        anyhow!(
            "source {:?} machine {} has no shape metadata; cannot verify VM sizing parity",
            src.name,
            src.machine_id
        )
    })?;
    if shape.kind() != Kind::Oci {
        bail!(
            "source {:?} machine {} uses kind {:?}, incompatible with cold OCI disk branch",
            src.name,
            src.machine_id,
            shape.kind()
        );
    }
    if shape.cpus == 0 || shape.memory == 0 {
        bail!(
            "source {:?} machine {} reports invalid sizing (cpus={}, memory={})",
            src.name,
            src.machine_id,
            shape.cpus,
            shape.memory
        );
    }

    for dev in &shape.devices {
        if let Some(device::Kind::Block(blk)) = &dev.kind {
            if blk.name == "pgdata" {
                if blk.mount_at.as_deref() != Some("/var/lib/postgresql/data") {
                    bail!(
                        "source {:?} pgdata mount {:?} differs from cold branch mount \"/var/lib/postgresql/data\"",
                        src.name,
                        blk.mount_at
                    );
                }
            } else if blk.name != "boot" && !blk.name.is_empty() {
                bail!(
                    "source {:?} has extra block device {:?} that cold disk branch cannot reproduce",
                    src.name,
                    blk.name
                );
            }
        }
    }

    let inside = placed.inside.as_ref().ok_or_else(|| {
        anyhow!(
            "source {:?} machine {} has no inside metadata; cannot verify PostgreSQL settings parity",
            src.name,
            src.machine_id
        )
    })?;
    let run = inside.run.as_ref().ok_or_else(|| {
        anyhow!(
            "source {:?} machine {} has no run command metadata; cannot verify PostgreSQL settings parity",
            src.name,
            src.machine_id
        )
    })?;
    // Virtax may expose the entrypoint and ENV resolved from the boot image.
    let stock_entrypoint = run.command == ["docker-entrypoint.sh"];
    if !run.command.is_empty() && !stock_entrypoint {
        bail!(
            "source {:?} specifies custom entrypoint command incompatible with cold disk branch",
            src.name
        );
    }
    if run.args.first().map(String::as_str) != Some("postgres") {
        bail!(
            "source {:?} startup args do not begin with \"postgres\"",
            src.name
        );
    }

    let rest = &run.args[1..];
    if rest.len() % 2 != 0 {
        bail!(
            "source {:?} has malformed postgres startup args incompatible with cold disk branch",
            src.name
        );
    }

    let mut arg_shared_buffers: Option<String> = None;
    let mut seen_listen = false;
    let mut seen_checkpoint = false;
    let mut seen_max_wal = false;
    let mut seen_log_checkpoints = false;

    for pair in rest.as_chunks::<2>().0 {
        if pair[0] != "-c" {
            bail!(
                "source {:?} has unsupported postgres flag {:?} incompatible with cold disk branch",
                src.name,
                pair[0]
            );
        }
        let (key, val) = pair[1].split_once('=').ok_or_else(|| {
            anyhow!(
                "source {:?} has malformed postgres -c setting {:?}",
                src.name,
                pair[1]
            )
        })?;
        match key {
            "shared_buffers" => {
                if val.trim().is_empty() {
                    bail!("source {:?} has empty shared_buffers startup arg", src.name);
                }
                arg_shared_buffers = Some(val.trim().to_owned());
            }
            "listen_addresses" => {
                if val != "127.0.0.1" {
                    bail!(
                        "source {:?} listen_addresses={val:?} differs from cold branch setting \"127.0.0.1\"",
                        src.name
                    );
                }
                seen_listen = true;
            }
            "checkpoint_timeout" => {
                if val != "15min" {
                    bail!(
                        "source {:?} checkpoint_timeout={val:?} differs from cold branch setting \"15min\"",
                        src.name
                    );
                }
                seen_checkpoint = true;
            }
            "max_wal_size" => {
                if val != "2GB" {
                    bail!(
                        "source {:?} max_wal_size={val:?} differs from cold branch setting \"2GB\"",
                        src.name
                    );
                }
                seen_max_wal = true;
            }
            "log_checkpoints" => {
                if val != "on" {
                    bail!(
                        "source {:?} log_checkpoints={val:?} differs from cold branch setting \"on\"",
                        src.name
                    );
                }
                seen_log_checkpoints = true;
            }
            other => {
                bail!(
                    "source {:?} specifies custom postgres setting {other:?} that cold disk branch cannot reproduce",
                    src.name
                );
            }
        }
    }

    let shared_buffers = arg_shared_buffers.ok_or_else(|| {
        anyhow!(
            "source {:?} startup args missing shared_buffers setting",
            src.name
        )
    })?;
    if !seen_listen || !seen_checkpoint || !seen_max_wal || !seen_log_checkpoints {
        bail!(
            "source {:?} startup args do not match standard cold disk branch postgres settings",
            src.name
        );
    }
    if !shared_buffers_equal(&shared_buffers, &src_inspect.shared_buffers) {
        bail!(
            "source {:?} live shared_buffers ({:?}) does not match VM startup arg ({:?})",
            src.name,
            src_inspect.shared_buffers,
            shared_buffers
        );
    }

    if let Some(env) = &inside.environment {
        if !env.env_from.is_empty() || !env.files.is_empty() {
            bail!(
                "source {:?} uses secret env_from/files incompatible with cold disk branch",
                src.name
            );
        }
        for (k, v) in &env.env {
            match k.as_str() {
                "PGDATA" => match &v.env_value {
                    Some(env_value::EnvValue::Value(val))
                        if val == "/var/lib/postgresql/data/pgdata" => {}
                    _ => bail!(
                        "source {:?} uses non-standard PGDATA incompatible with cold disk branch",
                        src.name
                    ),
                },
                "POSTGRES_DB" => match &v.env_value {
                    Some(env_value::EnvValue::Value(val)) if val == &src.database => {}
                    _ => bail!(
                        "source {:?} POSTGRES_DB does not match journal database {:?}",
                        src.name,
                        src.database
                    ),
                },
                "POSTGRES_PASSWORD" => match &v.env_value {
                    Some(env_value::EnvValue::Value(_)) => {}
                    _ => bail!(
                        "source {:?} uses secret ref for POSTGRES_PASSWORD incompatible with cold disk branch",
                        src.name
                    ),
                },
                "PATH"
                | "LANG"
                | "PG_MAJOR"
                | "PG_VERSION"
                | "PG_SHA256"
                | "GOSU_VERSION"
                | "DOCKER_PG_LLVM_DEPS"
                    if stock_entrypoint =>
                {
                    let Some(env_value::EnvValue::Value(value)) = &v.env_value else {
                        bail!("non-literal image metadata for {k}")
                    };
                    let valid = match k.as_str() {
                        "PATH" => {
                            value == "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
                        }
                        "LANG" => value == "en_US.utf8",
                        "PG_VERSION" => {
                            Some(value.as_str()) == src_inspect.pg_version.split_whitespace().next()
                        }
                        "PG_MAJOR" => {
                            Some(value.as_str()) == src_inspect.pg_version.split('.').next()
                        }
                        "PG_SHA256" => {
                            value.len() == 64 && value.bytes().all(|b| b.is_ascii_hexdigit())
                        }
                        _ => !value.is_empty(),
                    };
                    if !valid {
                        bail!("unexpected PostgreSQL image value for {k}")
                    }
                }
                other => {
                    bail!(
                        "source {:?} has extra environment variable {other:?} incompatible with cold disk branch",
                        src.name
                    );
                }
            }
        }
    }

    let guest_svc = inside
        .services
        .iter()
        .find(|s| s.service == GUEST_SERVICE_NAME)
        .ok_or_else(|| {
            anyhow!(
                "source {:?} machine {} does not have {GUEST_SERVICE_NAME} configured",
                src.name,
                src.machine_id
            )
        })?;
    let parsed_guest: SafeGuestServiceConfig = match guest_svc.config.as_deref() {
        Some(raw) if !raw.trim().is_empty() && raw.trim() != "null" => serde_json::from_str(raw)
            .with_context(|| {
                format!(
                    "parse non-secret guest service settings on source {:?}",
                    src.name
                )
            })?,
        _ => SafeGuestServiceConfig::default(),
    };
    if let Some(ref host) = parsed_guest.pg_host
        && host != "127.0.0.1"
    {
        bail!(
            "source {:?} pg_host={host:?} incompatible with cold disk branch (expected 127.0.0.1)",
            src.name
        );
    }
    if let Some(port) = parsed_guest.pg_port
        && port != 5432
    {
        bail!(
            "source {:?} pg_port={port} incompatible with cold disk branch (expected 5432)",
            src.name
        );
    }
    if let Some(ref u) = parsed_guest.pg_user
        && u != &src.pg_user
    {
        bail!(
            "source {:?} guest pg_user ({u:?}) differs from journal pg_user ({:?})",
            src.name,
            src.pg_user
        );
    }
    if let Some(ref db) = parsed_guest.database
        && db != &src.database
    {
        bail!(
            "source {:?} guest database ({db:?}) differs from journal database ({:?})",
            src.name,
            src.database
        );
    }
    if let Some(ref rel) = parsed_guest.target_relation
        && rel != &src.target_relation
    {
        bail!(
            "source {:?} guest target_relation ({rel:?}) differs from journal target_relation ({:?})",
            src.name,
            src.target_relation
        );
    }

    let host_service_endpoint = parsed_guest
        .host_service_endpoint
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| DEFAULT_HOST_SERVICE_ENDPOINT.to_owned());

    Ok(SourceBenchProfile {
        cpus: shape.cpus,
        memory_bytes: shape.memory,
        shared_buffers,
        host_service_endpoint,
        pg_version: src_inspect.pg_version.clone(),
        database_size_bytes: src_inspect.database_size_bytes,
        source_buffers: src_inspect.resident_buffers_target,
    })
}

fn validate_pgbench_probe(source_name: &str, scale: u32, probe: &PgBenchCompatProbe) -> Result<()> {
    if scale == 0 {
        bail!("benchmark scale must be >= 1");
    }
    if !probe.has_accounts || !probe.has_branches {
        bail!(
            "source {source_name:?} is missing pgbench tables (accounts={}, branches={})",
            probe.has_accounts,
            probe.has_branches
        );
    }
    if !probe.has_buffercache {
        bail!("source {source_name:?} is missing pg_buffercache extension");
    }
    let expected_branches = u64::from(scale);
    let expected_max_aid = i64::from(scale) * 100_000;
    if !probe.indexed_aid
        || probe.accounts_count != expected_branches * 100_000
        || probe.working_pages == 0
    {
        bail!("expected a full pgbench_accounts dataset with a valid primary key on aid");
    }
    if probe.branches_count != expected_branches
        || probe.min_aid != Some(1)
        || probe.max_aid != Some(expected_max_aid)
    {
        bail!(
            "source {source_name:?} pgbench dataset (branches={}, aid={:?}..={:?}) does not match requested scale {scale}",
            probe.branches_count,
            probe.min_aid,
            probe.max_aid
        );
    }
    if probe.checkpoint_timeout != "15min"
        || !shared_buffers_equal(&probe.max_wal_size, "2GB")
        || probe.log_checkpoints != "on"
    {
        bail!(
            "source {source_name:?} live PostgreSQL settings (checkpoint_timeout={:?}, max_wal_size={:?}, log_checkpoints={:?}) differ from cold disk branch settings",
            probe.checkpoint_timeout,
            probe.max_wal_size,
            probe.log_checkpoints
        );
    }
    Ok(())
}

pub(crate) async fn inspect_and_validate_source_for_bench(
    virtax: &VirtaxClient,
    src: &SourceRecord,
    scale: u32,
) -> Result<SourceBenchProfile> {
    if scale == 0 {
        bail!("benchmark scale must be >= 1");
    }
    let placed = virtax.machine_get(&src.machine_id).await?;
    let src_inspect = call_inspect_with_retry(
        virtax,
        &src.machine_id,
        &src.database,
        &src.target_relation,
        Duration::from_secs(10),
    )
    .await?;
    let profile = validate_source_vm_compatibility(src, &placed, &src_inspect)?;

    let probe_sql = "SELECT json_build_object(
        'accounts_count', (SELECT count(*) FROM pgbench_accounts),
        'indexed_aid', EXISTS (SELECT 1 FROM pg_index i JOIN pg_attribute a ON a.attrelid=i.indrelid AND a.attnum=i.indkey[0] WHERE i.indrelid='pgbench_accounts'::regclass AND i.indisprimary AND i.indisvalid AND i.indnkeyatts=1 AND a.attname='aid'),
        'working_pages', (pg_relation_size('pgbench_accounts') + (SELECT coalesce(sum(pg_relation_size(indexrelid)),0)::bigint FROM pg_index WHERE indrelid='pgbench_accounts'::regclass)) / current_setting('block_size')::bigint,
        'has_accounts', to_regclass('pgbench_accounts') IS NOT NULL,
        'has_branches', to_regclass('pgbench_branches') IS NOT NULL,
        'has_buffercache', EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'pg_buffercache'),
        'branches_count', CASE WHEN to_regclass('pgbench_branches') IS NULL THEN 0 ELSE (SELECT count(*) FROM pgbench_branches) END,
        'min_aid', CASE WHEN to_regclass('pgbench_accounts') IS NULL THEN NULL ELSE (SELECT min(aid) FROM pgbench_accounts) END,
        'max_aid', CASE WHEN to_regclass('pgbench_accounts') IS NULL THEN NULL ELSE (SELECT max(aid) FROM pgbench_accounts) END,
        'checkpoint_timeout', current_setting('checkpoint_timeout'),
        'max_wal_size', current_setting('max_wal_size'),
        'log_checkpoints', current_setting('log_checkpoints')
    )::text;";
    let raw = run_psql_inside(
        virtax,
        &src.machine_id,
        &src.database,
        &src.pg_user,
        &src.pg_password,
        probe_sql,
        15,
    )
    .await?;
    let probe: PgBenchCompatProbe =
        serde_json::from_str(&raw).with_context(|| format!("parse source pgbench probe: {raw}"))?;
    validate_pgbench_probe(&src.name, scale, &probe)?;
    if profile.source_buffers < probe.working_pages {
        bail!(
            "working set is not fully resident; prewarm accounts and indexes before benchmarking"
        );
    }

    Ok(profile)
}

/// Query buffer descriptors without reading account rows or index keys.
pub(crate) async fn check_residency(
    v: &VirtaxClient,
    machine: &str,
    src: &SourceRecord,
    warm: bool,
) -> Result<()> {
    let sql = "WITH objects AS (
      SELECT 'pgbench_accounts'::regclass::oid AS id UNION ALL
      SELECT indexrelid FROM pg_index WHERE indrelid='pgbench_accounts'::regclass AND indisvalid
    ), pages AS (
      SELECT id,pg_relation_filenode(id) AS file,pg_relation_size(id)/current_setting('block_size')::bigint AS blocks FROM objects
    ), resident AS (
      SELECT p.id,p.blocks,count(DISTINCT b.relblocknumber) AS cached FROM pages p
      LEFT JOIN pg_buffercache b ON b.relfilenode=p.file AND b.relforknumber=0 AND b.relblocknumber < p.blocks
        AND b.reldatabase=(SELECT oid FROM pg_database WHERE datname=current_database())
      GROUP BY p.id,p.blocks
    ) SELECT CASE WHEN count(*)<2 THEN 'invalid' WHEN bool_and(blocks>0 AND blocks=cached) THEN 'warm' WHEN bool_and(blocks>0 AND cached=0) THEN 'cold' ELSE 'partial' END FROM resident;";
    let result = run_psql_inside(
        v,
        machine,
        &src.database,
        &src.pg_user,
        &src.pg_password,
        sql,
        20,
    )
    .await?;
    let expected = if warm { "warm" } else { "cold" };
    if result.trim() != expected {
        bail!("accounts heap and index residency did not match {expected} precondition");
    }
    Ok(())
}

async fn run_warm_arm(
    virtax: &VirtaxClient,
    cfg: &ContextConfig,
    src: &SourceRecord,
    snap: &SnapshotRecord,
    warm_name: &str,
    max_aid: u64,
) -> Result<(BenchSide, String)> {
    let warm_rep = create_branch(virtax, cfg, &snap.name, warm_name, None, false).await?;
    let warm_sql_ms = warm_rep.copy_to_sql_ms;
    if !warm_rep.postmaster_preserved
        || !warm_rep.writable
        || snap.resident_buffers_target == 0
        || warm_rep.branch.resident_buffers_target < snap.resident_buffers_target
    {
        bail!("warm arm lost the captured postmaster, writable state or resident working set");
    }
    let warm_bufs_before = warm_rep.branch.resident_buffers_target;
    let warm_machine_id = warm_rep.branch.machine_id;
    check_residency(virtax, &warm_machine_id, src, true).await?;
    let warm_q1 = run_5k_indexed_lookup(
        virtax,
        &warm_machine_id,
        &src.database,
        &src.pg_user,
        &src.pg_password,
        max_aid,
    )
    .await?;
    let warm_q2 = run_5k_indexed_lookup(
        virtax,
        &warm_machine_id,
        &src.database,
        &src.pg_user,
        &src.pg_password,
        max_aid,
    )
    .await?;
    let warm_tps = run_pgbench_select(
        virtax,
        &warm_machine_id,
        &src.database,
        &src.pg_user,
        &src.pg_password,
    )
    .await?;

    Ok((
        BenchSide {
            create_to_sql_ms: warm_sql_ms,
            verify_and_publish_ms: Some(warm_rep.after_sql_ms),
            buffers_before_first_query: warm_bufs_before,
            postmaster_preserved: warm_rep.postmaster_preserved,
            first_lookup_5k: warm_q1,
            second_lookup_5k: warm_q2,
            pgbench_select_tps: warm_tps,
        },
        warm_machine_id,
    ))
}

struct ColdArmNames {
    target_name: String,
    boot_disk_name: String,
    data_disk_name: String,
    machine_name: String,
}

async fn run_cold_arm(
    virtax: &VirtaxClient,
    cfg: &ContextConfig,
    input: &OrderedTrialInput<'_>,
    names: &ColdArmNames,
    max_aid: u64,
    cold_handle: &mut ColdArmHandle,
) -> Result<BenchSide> {
    {
        let journal = Journal::open(&cfg.db_path)?;
        journal.begin_op(
            &cold_handle.op_id,
            "bench-cold",
            &names.target_name,
            "REQUESTED",
        )?;
    }

    let cold_labels = [("warmbranch", "true"), ("wb-bench", "cold")];
    let t_cold = Instant::now();
    let (cold_boot_res, cold_data_res) = tokio::join!(
        virtax.disk_copy(
            &input.snap.boot_disk_id,
            &names.boot_disk_name,
            &cold_labels
        ),
        virtax.disk_copy(
            &input.snap.data_disk_id,
            &names.data_disk_name,
            &cold_labels
        ),
    );
    if let Ok(ref d) = cold_boot_res {
        cold_handle.resources.disk_ids.push(d.id.clone());
    }
    if let Ok(ref d) = cold_data_res {
        cold_handle.resources.disk_ids.push(d.id.clone());
    }
    {
        let journal = Journal::open(&cfg.db_path)?;
        journal.update_op(
            &cold_handle.op_id,
            "DISK_ALLOCATED",
            &cold_handle.resources,
            None,
        )?;
    }
    let cold_boot = cold_boot_res?;
    let cold_data = cold_data_res?;
    tokio::try_join!(
        virtax.disk_ready(&cold_boot.id),
        virtax.disk_ready(&cold_data.id),
    )?;

    let cold_mch = virtax
        .create_pg_source_machine(PgSourceSpec {
            name: names.machine_name.clone(),
            boot_disk_id: cold_boot.id.clone(),
            data_disk_id: cold_data.id.clone(),
            network_id: input.src.network_id.clone(),
            cpus: input.profile.cpus,
            memory_bytes: input.profile.memory_bytes,
            database: input.src.database.clone(),
            password: input.src.pg_password.clone(),
            shared_buffers: input.profile.shared_buffers.clone(),
            guest_service_name: GUEST_SERVICE_NAME.to_owned(),
            guest_service_config_json: serde_json::json!({
                "host_service_endpoint": input.profile.host_service_endpoint,
                "pg_host": "127.0.0.1",
                "pg_port": 5432,
                "database": input.src.database,
                "target_relation": input.src.target_relation,
                "pg_user": input.src.pg_user,
                "pg_password": input.src.pg_password,
                "branch_name": names.target_name,
            })
            .to_string(),
            labels: vec![
                ("warmbranch".into(), "true".into()),
                ("wb-bench".into(), "cold".into()),
            ],
        })
        .await?;
    cold_handle.resources.machine_ids.push(cold_mch.id.clone());
    {
        let journal = Journal::open(&cfg.db_path)?;
        journal.update_op(
            &cold_handle.op_id,
            "MACHINE_CREATED",
            &cold_handle.resources,
            None,
        )?;
    }

    virtax
        .machine_wait_phase(&cold_mch.id, Phase::Running, Duration::from_secs(60))
        .await?;
    wait_pg_tcp_ready(
        virtax,
        &cold_mch.id,
        &input.src.database,
        &input.src.pg_user,
        &input.src.pg_password,
        Duration::from_secs(60),
    )
    .await?;
    let cold_sql_ms = u64::try_from(t_cold.elapsed().as_millis()).unwrap_or(u64::MAX);

    let cold_inspect = call_inspect_with_retry(
        virtax,
        &cold_mch.id,
        &input.src.database,
        &input.src.target_relation,
        Duration::from_secs(10),
    )
    .await?;
    // Compare actual resolved settings without logging environment values.
    let (placed_source, placed_cold) = tokio::time::timeout(Duration::from_secs(12), async {
        tokio::try_join!(
            virtax.machine_get(&input.src.machine_id),
            virtax.machine_get(&cold_mch.id)
        )
    })
    .await
    .context("runtime parity check timed out")??;
    let source_inside = placed_source.inside.context("missing source runtime")?;
    let cold_inside = placed_cold.inside.context("missing cold runtime")?;
    if source_inside.environment != cold_inside.environment || source_inside.run != cold_inside.run
    {
        bail!("resolved PostgreSQL command or environment differs between source and cold branch");
    }
    if !shared_buffers_equal(&cold_inspect.shared_buffers, &input.profile.shared_buffers) {
        bail!(
            "cold disk branch shared_buffers ({:?}) does not match source ({:?})",
            cold_inspect.shared_buffers,
            input.profile.shared_buffers
        );
    }
    if cold_inspect.pg_version != input.profile.pg_version {
        bail!(
            "cold disk branch PostgreSQL version ({:?}) does not match source ({:?})",
            cold_inspect.pg_version,
            input.profile.pg_version
        );
    }

    if cold_inspect.postmaster_start_time == input.snap.postmaster_start_time
        || cold_inspect.resident_buffers_target != 0
    {
        bail!("cold arm did not start with a fresh postmaster and an empty target cache");
    }
    check_residency(virtax, &cold_mch.id, input.src, false).await?;
    let cold_q1 = run_5k_indexed_lookup(
        virtax,
        &cold_mch.id,
        &input.src.database,
        &input.src.pg_user,
        &input.src.pg_password,
        max_aid,
    )
    .await?;
    let cold_q2 = run_5k_indexed_lookup(
        virtax,
        &cold_mch.id,
        &input.src.database,
        &input.src.pg_user,
        &input.src.pg_password,
        max_aid,
    )
    .await?;
    let cold_tps = run_pgbench_select(
        virtax,
        &cold_mch.id,
        &input.src.database,
        &input.src.pg_user,
        &input.src.pg_password,
    )
    .await?;

    Ok(BenchSide {
        create_to_sql_ms: cold_sql_ms,
        verify_and_publish_ms: None,
        buffers_before_first_query: cold_inspect.resident_buffers_target,
        postmaster_preserved: cold_inspect.postmaster_start_time
            == input.snap.postmaster_start_time,
        first_lookup_5k: cold_q1,
        second_lookup_5k: cold_q2,
        pgbench_select_tps: cold_tps,
    })
}

pub(crate) async fn run_ordered_trial(
    virtax: &VirtaxClient,
    cfg: &ContextConfig,
    input: &OrderedTrialInput<'_>,
) -> std::result::Result<OrderedTrialOutcome, TrialFailure> {
    let max_aid = u64::from(input.scale.max(1)) * 100_000;
    let ts = now_ms();
    let (warm_name, cold_op_id, cold_names) = if input.tag == "bench" {
        (
            format!("bench-warm-{ts}"),
            new_op_id("bench-cold"),
            ColdArmNames {
                target_name: "cold-bench".to_owned(),
                boot_disk_name: format!("wb-bench-cold-boot-{ts}"),
                data_disk_name: format!("wb-bench-cold-data-{ts}"),
                machine_name: format!("wb-bench-cold-{ts}"),
            },
        )
    } else {
        (
            format!("{}-warm", input.tag),
            format!("op-bench-cold-{}", input.tag),
            ColdArmNames {
                target_name: format!("{}-cold", input.tag),
                boot_disk_name: format!("wb-{}-cold-boot", input.tag),
                data_disk_name: format!("wb-{}-cold-data", input.tag),
                machine_name: format!("wb-{}-cold", input.tag),
            },
        )
    };

    match input.order {
        TrialOrder::WarmFirst => {
            let (warm_branch, warm_machine_id) =
                match run_warm_arm(virtax, cfg, input.src, input.snap, &warm_name, max_aid).await {
                    Ok(v) => v,
                    Err(error) => {
                        let cleanup_errors =
                            cleanup_named_best_effort(virtax, cfg, &warm_name).await;
                        return Err(TrialFailure {
                            error,
                            cleanup_errors,
                        });
                    }
                };

            if !input.keep_arms_alive {
                let warm_cleanup = cleanup_named_best_effort(virtax, cfg, &warm_name).await;
                if !warm_cleanup.is_empty() {
                    return Err(TrialFailure {
                        error: anyhow!("warm arm cleanup failed before cold arm"),
                        cleanup_errors: warm_cleanup,
                    });
                }
            }

            let mut cold_handle = ColdArmHandle {
                op_id: cold_op_id,
                resources: OperationResources::default(),
            };
            let cold_disk_branch = match run_cold_arm(
                virtax,
                cfg,
                input,
                &cold_names,
                max_aid,
                &mut cold_handle,
            )
            .await
            {
                Ok(v) => v,
                Err(error) => {
                    let mut cleanup_errors = cleanup_cold_arm(virtax, cfg, &cold_handle).await;
                    if input.keep_arms_alive {
                        cleanup_errors
                            .extend(cleanup_named_best_effort(virtax, cfg, &warm_name).await);
                    }
                    return Err(TrialFailure {
                        error,
                        cleanup_errors,
                    });
                }
            };

            if input.keep_arms_alive {
                Ok(OrderedTrialOutcome {
                    order: TrialOrder::WarmFirst,
                    warm_branch,
                    cold_disk_branch,
                    live_arms: Some(LiveTrialArms {
                        warm_branch_name: warm_name,
                        warm_machine_id,
                        cold: cold_handle,
                    }),
                    cleanup_errors: Vec::new(),
                })
            } else {
                let cleanup_errors = cleanup_cold_arm(virtax, cfg, &cold_handle).await;
                Ok(OrderedTrialOutcome {
                    order: TrialOrder::WarmFirst,
                    warm_branch,
                    cold_disk_branch,
                    live_arms: None,
                    cleanup_errors,
                })
            }
        }
        TrialOrder::ColdFirst => {
            let mut cold_handle = ColdArmHandle {
                op_id: cold_op_id,
                resources: OperationResources::default(),
            };
            let cold_disk_branch = match run_cold_arm(
                virtax,
                cfg,
                input,
                &cold_names,
                max_aid,
                &mut cold_handle,
            )
            .await
            {
                Ok(v) => v,
                Err(error) => {
                    let cleanup_errors = cleanup_cold_arm(virtax, cfg, &cold_handle).await;
                    return Err(TrialFailure {
                        error,
                        cleanup_errors,
                    });
                }
            };

            if !input.keep_arms_alive {
                let cold_cleanup = cleanup_cold_arm(virtax, cfg, &cold_handle).await;
                if !cold_cleanup.is_empty() {
                    return Err(TrialFailure {
                        error: anyhow!("cold arm cleanup failed before warm arm"),
                        cleanup_errors: cold_cleanup,
                    });
                }
            }

            let (warm_branch, warm_machine_id) =
                match run_warm_arm(virtax, cfg, input.src, input.snap, &warm_name, max_aid).await {
                    Ok(v) => v,
                    Err(error) => {
                        let mut cleanup_errors =
                            cleanup_named_best_effort(virtax, cfg, &warm_name).await;
                        if input.keep_arms_alive {
                            cleanup_errors
                                .extend(cleanup_cold_arm(virtax, cfg, &cold_handle).await);
                        }
                        return Err(TrialFailure {
                            error,
                            cleanup_errors,
                        });
                    }
                };

            if input.keep_arms_alive {
                Ok(OrderedTrialOutcome {
                    order: TrialOrder::ColdFirst,
                    warm_branch,
                    cold_disk_branch,
                    live_arms: Some(LiveTrialArms {
                        warm_branch_name: warm_name,
                        warm_machine_id,
                        cold: cold_handle,
                    }),
                    cleanup_errors: Vec::new(),
                })
            } else {
                let cleanup_errors = cleanup_named_best_effort(virtax, cfg, &warm_name).await;
                Ok(OrderedTrialOutcome {
                    order: TrialOrder::ColdFirst,
                    warm_branch,
                    cold_disk_branch,
                    live_arms: None,
                    cleanup_errors,
                })
            }
        }
    }
}

async fn cleanup_cold_arm(
    virtax: &VirtaxClient,
    cfg: &ContextConfig,
    handle: &ColdArmHandle,
) -> Vec<String> {
    let mut errs = Vec::new();
    for mch_id in &handle.resources.machine_ids {
        if let Err(err) = virtax.stop_and_remove_machine(mch_id).await {
            warn!(op_id = %handle.op_id, machine = %mch_id, %err, "cold arm machine cleanup failed");
            errs.push(format!("cold machine {mch_id}: {err}"));
        }
    }
    for disk_id in &handle.resources.disk_ids {
        if let Err(err) = virtax.disk_remove(disk_id).await {
            warn!(op_id = %handle.op_id, disk = %disk_id, %err, "cold arm disk cleanup failed");
            errs.push(format!("cold disk {disk_id}: {err}"));
        }
    }

    match Journal::open(&cfg.db_path) {
        Ok(journal) => {
            if errs.is_empty() {
                if let Err(err) =
                    journal.update_op(&handle.op_id, "COMMITTED", &handle.resources, None)
                {
                    errs.push(format!("update cold WAL op {}: {err}", handle.op_id));
                }
            } else {
                let joined = errs.join("; ");
                if let Err(err) = journal.update_op(
                    &handle.op_id,
                    "CLEANUP_FAILED",
                    &handle.resources,
                    Some(&joined),
                ) {
                    errs.push(format!("mark cold WAL op {} failed: {err}", handle.op_id));
                }
            }
        }
        Err(err) => {
            errs.push(format!(
                "open journal for cold WAL op {}: {err}",
                handle.op_id
            ));
        }
    }
    errs
}

async fn cleanup_incomplete_ops_for_target(
    virtax: &VirtaxClient,
    cfg: &ContextConfig,
    target_name: &str,
) -> Vec<String> {
    let mut errs = Vec::new();
    let (matching, protected_machines, protected_points, protected_disks, protected_networks) = {
        let journal = match Journal::open(&cfg.db_path) {
            Ok(j) => j,
            Err(err) => {
                errs.push(format!(
                    "open journal to clean incomplete ops for {target_name:?}: {err}"
                ));
                return errs;
            }
        };

        let ops = match journal.list_incomplete_ops() {
            Ok(v) => v,
            Err(err) => {
                errs.push(format!("list incomplete ops for {target_name:?}: {err}"));
                return errs;
            }
        };
        let matching: Vec<_> = ops
            .into_iter()
            .filter(|op| op.target_name == target_name)
            .collect();
        if matching.is_empty() {
            return errs;
        }

        let mut protected_machines = HashSet::new();
        let mut protected_points = HashSet::new();
        let mut protected_disks = HashSet::new();
        let mut protected_networks = HashSet::new();
        match journal.list_sources() {
            Ok(sources) => {
                for s in sources {
                    protected_machines.insert(s.machine_id);
                    protected_disks.insert(s.boot_disk_id);
                    protected_disks.insert(s.data_disk_id);
                    protected_networks.insert(s.network_id);
                }
            }
            Err(err) => {
                errs.push(format!("list protected sources for {target_name:?}: {err}"));
                return errs;
            }
        }
        match journal.list_snapshots() {
            Ok(snaps) => {
                for sn in snaps {
                    protected_points.insert(sn.point_id);
                    protected_disks.insert(sn.boot_disk_id);
                    protected_disks.insert(sn.data_disk_id);
                }
            }
            Err(err) => {
                errs.push(format!(
                    "list protected snapshots for {target_name:?}: {err}"
                ));
                return errs;
            }
        }
        match journal.list_branches() {
            Ok(branches) => {
                for b in branches {
                    protected_machines.insert(b.machine_id);
                    protected_disks.insert(b.boot_disk_id);
                    protected_disks.insert(b.data_disk_id);
                    protected_networks.insert(b.network_id);
                }
            }
            Err(err) => {
                errs.push(format!(
                    "list protected branches for {target_name:?}: {err}"
                ));
                return errs;
            }
        }
        (
            matching,
            protected_machines,
            protected_points,
            protected_disks,
            protected_networks,
        )
    };

    for op in matching {
        let mut op_errs = Vec::new();
        for mch in &op.resources.machine_ids {
            if !protected_machines.contains(mch)
                && let Err(err) = virtax.stop_and_remove_machine(mch).await
            {
                op_errs.push(format!("op {} machine {mch}: {err}", op.op_id));
            }
        }
        for pt in &op.resources.point_ids {
            if !protected_points.contains(pt)
                && let Err(err) = virtax.point_remove(pt).await
            {
                op_errs.push(format!("op {} point {pt}: {err}", op.op_id));
            }
        }
        for dsk in &op.resources.disk_ids {
            if !protected_disks.contains(dsk)
                && let Err(err) = virtax.disk_remove(dsk).await
            {
                op_errs.push(format!("op {} disk {dsk}: {err}", op.op_id));
            }
        }
        for net in &op.resources.network_ids {
            if !protected_networks.contains(net)
                && let Err(err) = virtax.remove_network(net).await
            {
                op_errs.push(format!("op {} network {net}: {err}", op.op_id));
            }
        }
        if let Some(src_name) = &op.resources.source_to_restore {
            let _ = notify_proxy(
                &cfg.proxy_control,
                &format!("/resume/{src_name}"),
                Duration::from_secs(3),
            )
            .await;
        }

        match Journal::open(&cfg.db_path) {
            Ok(journal) => {
                if let Some(src_name) = &op.resources.source_to_restore {
                    let _ = journal.set_source_state(src_name, "SERVING");
                }
                if op_errs.is_empty() {
                    if let Err(err) = journal.update_op(
                        &op.op_id,
                        "ROLLED_BACK",
                        &op.resources,
                        Some("cleaned up after failed benchmark operation"),
                    ) {
                        errs.push(format!("mark op {} rolled back: {err}", op.op_id));
                    }
                } else {
                    let joined = op_errs.join("; ");
                    let _ = journal.update_op(
                        &op.op_id,
                        "RECONCILE_RETRY",
                        &op.resources,
                        Some(&joined),
                    );
                    errs.extend(op_errs);
                }
            }
            Err(err) => {
                errs.extend(op_errs);
                errs.push(format!("reopen journal to update op {}: {err}", op.op_id));
            }
        }
    }
    errs
}

enum NamedTarget {
    Branch(BranchRecord),
    Snapshot,
    Source { rec: SourceRecord, has_deps: bool },
    None,
}

pub(crate) async fn cleanup_named_best_effort(
    virtax: &VirtaxClient,
    cfg: &ContextConfig,
    name: &str,
) -> Vec<String> {
    let mut errs = Vec::new();
    let target = {
        let journal = match Journal::open(&cfg.db_path) {
            Ok(j) => j,
            Err(err) => {
                errs.push(format!("open journal to clean {name:?}: {err}"));
                return errs;
            }
        };
        match journal.get_branch(name) {
            Ok(Some(branch)) => NamedTarget::Branch(branch),
            Ok(None) => match journal.get_snapshot(name) {
                Ok(Some(_)) => NamedTarget::Snapshot,
                Ok(None) => match journal.get_source(name) {
                    Ok(Some(src)) => {
                        let has_deps = journal
                            .list_branches()
                            .map(|v| v.iter().any(|b| b.source_name == name))
                            .unwrap_or(true)
                            || journal
                                .list_snapshots()
                                .map(|v| v.iter().any(|s| s.source_name == name))
                                .unwrap_or(true);
                        NamedTarget::Source { rec: src, has_deps }
                    }
                    Ok(None) => NamedTarget::None,
                    Err(err) => {
                        errs.push(format!("lookup source {name:?} for cleanup: {err}"));
                        return errs;
                    }
                },
                Err(err) => {
                    errs.push(format!("lookup snapshot {name:?} for cleanup: {err}"));
                    return errs;
                }
            },
            Err(err) => {
                errs.push(format!("lookup branch {name:?} for cleanup: {err}"));
                return errs;
            }
        }
    };

    // Reconcile interrupted publication before unprotecting registered resources.
    errs.extend(cleanup_incomplete_ops_for_target(virtax, cfg, name).await);
    match target {
        NamedTarget::Branch(branch) => {
            if let Err(err) = remove_named(virtax, cfg, name).await {
                warn!(branch = %name, %err, "remove_named failed for branch; attempting remaining resource cleanup");
                errs.push(format!("remove_named branch {name:?}: {err}"));
                // remove_named short-circuits on the first `?`, so attempt every remaining resource best-effort.
                if let Err(e) = virtax.stop_and_remove_machine(&branch.machine_id).await {
                    errs.push(format!(
                        "branch {name:?} machine {}: {e}",
                        branch.machine_id
                    ));
                }
                if let Err(e) = virtax.disk_remove(&branch.boot_disk_id).await {
                    errs.push(format!(
                        "branch {name:?} boot disk {}: {e}",
                        branch.boot_disk_id
                    ));
                }
                if let Err(e) = virtax.disk_remove(&branch.data_disk_id).await {
                    errs.push(format!(
                        "branch {name:?} data disk {}: {e}",
                        branch.data_disk_id
                    ));
                }
            }
        }
        NamedTarget::Snapshot => {
            if let Err(err) = remove_named(virtax, cfg, name).await {
                warn!(snapshot = %name, %err, "remove_named failed for snapshot");
                errs.push(format!("remove_named snapshot {name:?}: {err}"));
            }
        }
        NamedTarget::Source { rec: src, has_deps } => {
            if let Err(err) = remove_named(virtax, cfg, name).await {
                warn!(source = %name, %err, "remove_named failed for source; attempting remaining resource cleanup");
                errs.push(format!("remove_named source {name:?}: {err}"));
                if !has_deps {
                    if let Err(e) = virtax.stop_and_remove_machine(&src.machine_id).await {
                        errs.push(format!("source {name:?} machine {}: {e}", src.machine_id));
                    }
                    if let Err(e) = virtax.disk_remove(&src.boot_disk_id).await {
                        errs.push(format!(
                            "source {name:?} boot disk {}: {e}",
                            src.boot_disk_id
                        ));
                    }
                    if let Err(e) = virtax.disk_remove(&src.data_disk_id).await {
                        errs.push(format!(
                            "source {name:?} data disk {}: {e}",
                            src.data_disk_id
                        ));
                    }
                    if let Err(e) = virtax.remove_network(&src.network_id).await {
                        errs.push(format!("source {name:?} network {}: {e}", src.network_id));
                    }
                }
            }
        }
        NamedTarget::None => {}
    }
    errs
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_missing_metrics_and_changed_plans() {
        let plan = r#"[{"Plan":{"Plans":[{"Node Type":"Index Scan","Relation Name":"pgbench_accounts","Index Cond":"aid = key","Actual Rows":1,"Actual Loops":5000}]}}]"#;
        assert!(validate_lookup_plan(plan).is_ok());
        assert!(validate_lookup_plan(&plan.replace("Index Scan", "Seq Scan")).is_err());
        assert!(validate_lookup_plan(&plan.replace("5000", "4999")).is_err());
        assert!(
            parse_explain_json(r#"[{"Execution Time":1,"Plan":{"Shared Hit Blocks":3}}]"#).is_err()
        );
    }

    #[test]
    fn parses_postgres_explain_buffers_json() {
        let sample = r#"[
          {
            "Plan": {
              "Node Type": "Aggregate",
              "Shared Hit Blocks": 20000,
              "Shared Read Blocks": 0
            },
            "Execution Time": 27.821
          }
        ]"#;
        let parsed = parse_explain_json(sample).unwrap();
        assert!((parsed.execution_ms - 27.821).abs() < 1e-6);
        assert_eq!(parsed.shared_hit, 20000);
        assert_eq!(parsed.shared_read, 0);
    }
}

#[cfg(test)]
mod bench_compat_tests {
    use super::*;
    use warmbranch_proto::virtax::cluster::Placed;
    use warmbranch_proto::virtax::machine::{
        BlockDevice, Device, EnvValue, Environment, Inside, Kind, Run, Shape, UsesService, device,
        env_value,
    };

    fn sample_source() -> SourceRecord {
        SourceRecord {
            name: "main".to_owned(),
            machine_id: "mch_src".to_owned(),
            network_id: "net_1".to_owned(),
            boot_disk_id: "dsk_boot".to_owned(),
            data_disk_id: "dsk_data".to_owned(),
            database: "bench".to_owned(),
            target_relation: "pgbench_accounts".to_owned(),
            pg_user: "postgres".to_owned(),
            pg_password: "test-password-not-secret".to_owned(),
            postmaster_start_time: "2026-12-22 15:00:00+00".to_owned(),
            proxy_port: 15432,
            state: "SERVING".to_owned(),
            created_at_ms: 1,
        }
    }

    fn sample_placed(cpus: u32, memory_bytes: u64, shared_buffers: &str, host_ep: &str) -> Placed {
        let mut env = HashMap::new();
        env.insert(
            "POSTGRES_PASSWORD".to_owned(),
            EnvValue {
                env_value: Some(env_value::EnvValue::Value(
                    "test-password-not-secret".into(),
                )),
            },
        );
        env.insert(
            "POSTGRES_DB".to_owned(),
            EnvValue {
                env_value: Some(env_value::EnvValue::Value("bench".into())),
            },
        );
        env.insert(
            "PGDATA".to_owned(),
            EnvValue {
                env_value: Some(env_value::EnvValue::Value(
                    "/var/lib/postgresql/data/pgdata".into(),
                )),
            },
        );

        Placed {
            id: "mch_src".to_owned(),
            phase: Phase::Running as i32,
            shape: Some(Shape {
                cpus,
                memory: memory_bytes,
                most: None,
                kind: Kind::Oci as i32,
                devices: vec![Device {
                    kind: Some(device::Kind::Block(BlockDevice {
                        name: "pgdata".to_owned(),
                        disk: "dsk_data".to_owned(),
                        mount_at: Some("/var/lib/postgresql/data".to_owned()),
                    })),
                }],
            }),
            inside: Some(Inside {
                run: Some(Run {
                    command: Vec::new(),
                    args: vec![
                        "postgres".into(),
                        "-c".into(),
                        format!("shared_buffers={shared_buffers}"),
                        "-c".into(),
                        "listen_addresses=127.0.0.1".into(),
                        "-c".into(),
                        "checkpoint_timeout=15min".into(),
                        "-c".into(),
                        "max_wal_size=2GB".into(),
                        "-c".into(),
                        "log_checkpoints=on".into(),
                    ],
                    workdir: None,
                    user: None,
                    when_it_ends: None,
                    stop_signal: None,
                }),
                environment: Some(Environment {
                    env,
                    env_from: Vec::new(),
                    files: Vec::new(),
                }),
                services: vec![UsesService {
                    service: GUEST_SERVICE_NAME.to_owned(),
                    config: Some(
                        serde_json::json!({
                            "host_service_endpoint": host_ep,
                            "pg_host": "127.0.0.1",
                            "pg_port": 5432,
                            "pg_user": "postgres",
                            "database": "bench",
                            "target_relation": "pgbench_accounts",
                        })
                        .to_string(),
                    ),
                }],
            }),
            ..Default::default()
        }
    }

    fn sample_inspect(shared_buffers: &str) -> InspectReply {
        InspectReply {
            ok: true,
            machine_id: "mch_src".to_owned(),
            pg_version: "17.2".to_owned(),
            postmaster_start_time: "2026-12-22 15:00:00+00".to_owned(),
            in_recovery: false,
            database_size_bytes: 256 << 20,
            shared_buffers: shared_buffers.to_owned(),
            resident_buffers_target: 28000,
            ..Default::default()
        }
    }

    #[test]
    fn parses_pg_memory_sizes_and_compares_units() {
        assert_eq!(parse_pg_memory_bytes("512MB"), Some(512 * 1024 * 1024));
        assert_eq!(parse_pg_memory_bytes("65536"), Some(512 * 1024 * 1024));
        assert!(shared_buffers_equal("1024MB", "1GB"));
        assert!(shared_buffers_equal("512MB", "524288kB"));
        assert!(!shared_buffers_equal("512MB", "256MB"));
        assert_eq!(parse_pg_memory_bytes("0MB"), None);
        assert_eq!(parse_pg_memory_bytes(""), None);
        assert_eq!(parse_pg_memory_bytes("abc"), None);
    }

    #[test]
    fn validates_compatible_source_vm_and_extracts_custom_sizing() {
        let src = sample_source();
        let placed = sample_placed(4, 2048 << 20, "1024MB", "http://169.254.169.253:9090");
        let inspect = sample_inspect("1GB");

        let profile = validate_source_vm_compatibility(&src, &placed, &inspect).unwrap();
        assert_eq!(profile.cpus, 4);
        assert_eq!(profile.memory_bytes, 2048 << 20);
        assert_eq!(profile.shared_buffers, "1024MB");
        assert_eq!(profile.host_service_endpoint, "http://169.254.169.253:9090");
        assert_eq!(profile.pg_version, "17.2");
    }

    #[test]
    fn accepts_resolved_image_but_not_custom_commands_or_pg_overrides() {
        let src = sample_source();
        let inspect = sample_inspect("512MB");
        let mut placed = sample_placed(2, 1536 << 20, "512MB", DEFAULT_HOST_SERVICE_ENDPOINT);
        placed
            .inside
            .as_mut()
            .unwrap()
            .run
            .as_mut()
            .unwrap()
            .command = vec!["docker-entrypoint.sh".into()];
        let env = &mut placed
            .inside
            .as_mut()
            .unwrap()
            .environment
            .as_mut()
            .unwrap()
            .env;
        for (key, value) in [
            ("PG_MAJOR", "17"),
            ("PG_VERSION", "17.2"),
            ("LANG", "en_US.utf8"),
        ] {
            env.insert(
                key.into(),
                EnvValue {
                    env_value: Some(env_value::EnvValue::Value(value.into())),
                },
            );
        }
        validate_source_vm_compatibility(&src, &placed, &inspect).unwrap();
        let mut custom = placed.clone();
        custom
            .inside
            .as_mut()
            .unwrap()
            .run
            .as_mut()
            .unwrap()
            .command
            .push("other".into());
        assert!(validate_source_vm_compatibility(&src, &custom, &inspect).is_err());
        placed
            .inside
            .as_mut()
            .unwrap()
            .environment
            .as_mut()
            .unwrap()
            .env
            .insert(
                "PGOPTIONS".into(),
                EnvValue {
                    env_value: Some(env_value::EnvValue::Value("-c work_mem=2MB".into())),
                },
            );
        assert!(validate_source_vm_compatibility(&src, &placed, &inspect).is_err());
    }

    #[test]
    fn rejects_incompatible_source_vm_settings() {
        let src = sample_source();
        let inspect = sample_inspect("512MB");

        let mut hibernated = sample_placed(2, 1536 << 20, "512MB", DEFAULT_HOST_SERVICE_ENDPOINT);
        hibernated.phase = Phase::Hibernated as i32;
        assert!(validate_source_vm_compatibility(&src, &hibernated, &inspect).is_err());

        let mut efi = sample_placed(2, 1536 << 20, "512MB", DEFAULT_HOST_SERVICE_ENDPOINT);
        efi.shape.as_mut().unwrap().kind = Kind::Efi as i32;
        assert!(validate_source_vm_compatibility(&src, &efi, &inspect).is_err());

        let mut extra_flag = sample_placed(2, 1536 << 20, "512MB", DEFAULT_HOST_SERVICE_ENDPOINT);
        extra_flag
            .inside
            .as_mut()
            .unwrap()
            .run
            .as_mut()
            .unwrap()
            .args
            .extend(["-c".into(), "work_mem=64MB".into()]);
        assert!(validate_source_vm_compatibility(&src, &extra_flag, &inspect).is_err());

        let placed = sample_placed(2, 1536 << 20, "512MB", DEFAULT_HOST_SERVICE_ENDPOINT);
        let mismatched_inspect = sample_inspect("256MB");
        assert!(validate_source_vm_compatibility(&src, &placed, &mismatched_inspect).is_err());

        let mut recovery_inspect = sample_inspect("512MB");
        recovery_inspect.in_recovery = true;
        assert!(validate_source_vm_compatibility(&src, &placed, &recovery_inspect).is_err());

        let mut bad_rel_src = sample_source();
        bad_rel_src.target_relation = "custom_table".to_owned();
        assert!(validate_source_vm_compatibility(&bad_rel_src, &placed, &inspect).is_err());
    }

    #[test]
    fn validates_pgbench_dataset_and_live_settings() {
        let ok_probe = PgBenchCompatProbe {
            has_accounts: true,
            has_branches: true,
            has_buffercache: true,
            branches_count: 15,
            accounts_count: 1_500_000,
            indexed_aid: true,
            working_pages: 28717,
            min_aid: Some(1),
            max_aid: Some(1_500_000),
            checkpoint_timeout: "15min".to_owned(),
            max_wal_size: "2GB".to_owned(),
            log_checkpoints: "on".to_owned(),
        };
        assert!(validate_pgbench_probe("main", 15, &ok_probe).is_ok());
        let mut invalid = ok_probe.clone();
        invalid.accounts_count -= 1;
        assert!(validate_pgbench_probe("main", 15, &invalid).is_err());
        invalid = ok_probe.clone();
        invalid.indexed_aid = false;
        assert!(validate_pgbench_probe("main", 15, &invalid).is_err());
        assert!(validate_pgbench_probe("main", 10, &ok_probe).is_err());

        let mut missing_ext = PgBenchCompatProbe {
            has_buffercache: false,
            ..ok_probe
        };
        assert!(validate_pgbench_probe("main", 15, &missing_ext).is_err());

        missing_ext.has_buffercache = true;
        missing_ext.checkpoint_timeout = "5min".to_owned();
        assert!(validate_pgbench_probe("main", 15, &missing_ext).is_err());
    }
}
