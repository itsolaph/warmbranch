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
const DEFAULT_HOST_SERVICE_ENDPOINT: &str = "http://169.254.169.253:8080";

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
            .inside_call::<_, VerifyBranchReply>(
                machine_id,
                GUEST_SERVICE_NAME,
                METHOD_VERIFY,
                req,
            )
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

    tokio::try_join!(
        virtax.disk_ready(&boot_d.id),
        virtax.disk_ready(&data_d.id),
    )?;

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

    let src = journal
        .get_source(&snap.source_name)?
        .ok_or_else(|| anyhow!("source {:?} for snapshot {:?} missing", snap.source_name, snap.name))?;
    let proxy_port = match port {
        Some(p) => p,
        None => journal.next_free_port(15433)?,
    };

    let op_id = new_op_id("branch");
    let mut res = OperationResources::default();
    journal.begin_op(&op_id, "branch", branch_name, "REQUESTED")?;

    let t_copy = Instant::now();
    let br_boot_name = format!("wb-br-boot-{branch_name}");
    let br_data_name = format!("wb-br-pgdata-{branch_name}");
    let br_labels = [("warmbranch", "true"), ("wb-branch", branch_name)];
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
        .create_machine_from_point(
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
        )
        .await?;
    res.machine_ids.push(machine.id.clone());
    journal.update_op(&op_id, "MACHINE_CREATED", &res, None)?;

    virtax
        .machine_wait_phase(&machine.id, Phase::Running, Duration::from_secs(30))
        .await?;
    let machine_create_ms = u64::try_from(t_mch.elapsed().as_millis()).unwrap_or(u64::MAX);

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
        let db = src
            .as_ref()
            .map(|s| s.database.as_str())
            .unwrap_or("bench");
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
            src.as_ref().map(|s| s.database.clone()).unwrap_or_else(|| "bench".into()),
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
    let rep = call_inspect_with_retry(virtax, &machine_id, &db, &rel, Duration::from_secs(15)).await?;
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
        let _ = virtax.stop_and_remove_machine(&b.machine_id).await;
        let _ = virtax.disk_remove(&b.boot_disk_id).await;
        let _ = virtax.disk_remove(&b.data_disk_id).await;
        journal.delete_branch(&b.name)?;
    }
    // 2. Snapshots (unpin + remove point; releases frozen disks)
    for sn in journal.list_snapshots()? {
        let _ = virtax.point_remove(&sn.point_id).await;
        journal.delete_snapshot(&sn.name)?;
    }
    // 3. Sources
    for s in journal.list_sources()? {
        let _ = virtax.stop_and_remove_machine(&s.machine_id).await;
        let _ = virtax.disk_remove(&s.boot_disk_id).await;
        let _ = virtax.disk_remove(&s.data_disk_id).await;
        let _ = virtax.remove_network(&s.network_id).await;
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
    let execution_ms = root["Execution Time"].as_f64().unwrap_or(0.0);
    let plan = &root["Plan"];
    let shared_hit = plan["Shared Hit Blocks"].as_u64().unwrap_or(0);
    let shared_read = plan["Shared Read Blocks"].as_u64().unwrap_or(0);
    Ok(QuerySample {
        execution_ms,
        shared_hit,
        shared_read,
    })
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
    let totals_before = virtax.cluster_totals().await?;
    let mut ephemeral_source = None;
    let src_name = if let Some(existing) = source_name {
        existing.to_owned()
    } else {
        let name = format!("bench-src-{}", now_ms());
        init_source(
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
        .await?;
        ephemeral_source = Some(name.clone());
        name
    };

    let journal = Journal::open(&cfg.db_path)?;
    let src = journal
        .get_source(&src_name)?
        .ok_or_else(|| anyhow!("source {src_name:?} not found"))?;
    let src_inspect = call_inspect_with_retry(
        virtax,
        &src.machine_id,
        &src.database,
        &src.target_relation,
        Duration::from_secs(10),
    )
    .await?;

    let max_aid = u64::from(scale.max(1)) * 100_000;
    let snap_name = format!("bench-snap-{}", now_ms());
    let warm_name = format!("bench-warm-{}", now_ms());
    let snap_rep = create_snapshot(virtax, cfg, &src.name, &snap_name, true, true, 3000).await?;

    // 1. WarmBranch (FromPoint)
    let t_warm = Instant::now();
    let warm_rep = create_branch(virtax, cfg, &snap_name, &warm_name, None, false).await?;
    let warm_sql_ms = u64::try_from(t_warm.elapsed().as_millis()).unwrap_or(u64::MAX);
    let warm_bufs_before = warm_rep.branch.resident_buffers_target;
    let warm_q1 = run_5k_indexed_lookup(
        virtax,
        &warm_rep.branch.machine_id,
        &src.database,
        &src.pg_user,
        &src.pg_password,
        max_aid,
    )
    .await?;
    let warm_q2 = run_5k_indexed_lookup(
        virtax,
        &warm_rep.branch.machine_id,
        &src.database,
        &src.pg_user,
        &src.pg_password,
        max_aid,
    )
    .await?;
    let warm_tps = run_pgbench_select(
        virtax,
        &warm_rep.branch.machine_id,
        &src.database,
        &src.pg_user,
        &src.pg_password,
    )
    .await?;

    // 2. Cold Disk Branch (same frozen point disks, booted cold via FromOci, tracked in WAL)
    let cold_op_id = new_op_id("bench-cold");
    let mut cold_res = OperationResources::default();
    journal.begin_op(&cold_op_id, "bench-cold", "cold-bench", "REQUESTED")?;

    let t_cold = Instant::now();
    let cold_ts = now_ms();
    let cold_boot_name = format!("wb-bench-cold-boot-{cold_ts}");
    let cold_data_name = format!("wb-bench-cold-data-{cold_ts}");
    let cold_labels = [("warmbranch", "true"), ("wb-bench", "cold")];
    let (cold_boot_res, cold_data_res) = tokio::join!(
        virtax.disk_copy(&snap_rep.snapshot.boot_disk_id, &cold_boot_name, &cold_labels),
        virtax.disk_copy(&snap_rep.snapshot.data_disk_id, &cold_data_name, &cold_labels),
    );
    if let Ok(ref d) = cold_boot_res {
        cold_res.disk_ids.push(d.id.clone());
    }
    if let Ok(ref d) = cold_data_res {
        cold_res.disk_ids.push(d.id.clone());
    }
    journal.update_op(&cold_op_id, "DISK_ALLOCATED", &cold_res, None)?;
    let cold_boot = cold_boot_res?;
    let cold_data = cold_data_res?;
    tokio::try_join!(
        virtax.disk_ready(&cold_boot.id),
        virtax.disk_ready(&cold_data.id),
    )?;
    let cold_mch = virtax
        .create_pg_source_machine(PgSourceSpec {
            name: format!("wb-bench-cold-{}", now_ms()),
            boot_disk_id: cold_boot.id.clone(),
            data_disk_id: cold_data.id.clone(),
            network_id: src.network_id.clone(),
            cpus: 2,
            memory_bytes: 1536 << 20,
            database: src.database.clone(),
            password: src.pg_password.clone(),
            shared_buffers: "512MB".to_owned(),
            guest_service_name: GUEST_SERVICE_NAME.to_owned(),
            guest_service_config_json: serde_json::json!({
                "host_service_endpoint": DEFAULT_HOST_SERVICE_ENDPOINT,
                "database": src.database,
                "target_relation": src.target_relation,
                "pg_user": src.pg_user,
                "pg_password": src.pg_password,
                "branch_name": "cold-bench"
            })
            .to_string(),
            labels: vec![("warmbranch".into(), "true".into()), ("wb-bench".into(), "cold".into())],
        })
        .await?;
    cold_res.machine_ids.push(cold_mch.id.clone());
    journal.update_op(&cold_op_id, "MACHINE_CREATED", &cold_res, None)?;
    virtax
        .machine_wait_phase(&cold_mch.id, Phase::Running, Duration::from_secs(60))
        .await?;
    wait_pg_tcp_ready(
        virtax,
        &cold_mch.id,
        &src.database,
        &src.pg_user,
        &src.pg_password,
        Duration::from_secs(60),
    )
    .await?;
    let cold_sql_ms = u64::try_from(t_cold.elapsed().as_millis()).unwrap_or(u64::MAX);
    let cold_inspect = call_inspect_with_retry(
        virtax,
        &cold_mch.id,
        &src.database,
        &src.target_relation,
        Duration::from_secs(10),
    )
    .await?;
    let cold_q1 = run_5k_indexed_lookup(
        virtax,
        &cold_mch.id,
        &src.database,
        &src.pg_user,
        &src.pg_password,
        max_aid,
    )
    .await?;
    let cold_q2 = run_5k_indexed_lookup(
        virtax,
        &cold_mch.id,
        &src.database,
        &src.pg_user,
        &src.pg_password,
        max_aid,
    )
    .await?;
    let cold_tps = run_pgbench_select(
        virtax,
        &cold_mch.id,
        &src.database,
        &src.pg_user,
        &src.pg_password,
    )
    .await?;

    let totals_peak = virtax.cluster_totals().await?;

    // 3. Hibernate -> Wake on WarmBranch
    let hib = hibernate_target(virtax, cfg, &warm_name).await?;
    let woke = wake_target(virtax, cfg, &warm_name).await?;
    let post_wake_q1 = run_5k_indexed_lookup(
        virtax,
        &warm_rep.branch.machine_id,
        &src.database,
        &src.pg_user,
        &src.pg_password,
        max_aid,
    )
    .await?;

    // 4. Clean up all temporary benchmark resources!
    let cold_clean_ok = virtax.stop_and_remove_machine(&cold_mch.id).await.is_ok()
        && virtax.disk_remove(&cold_boot.id).await.is_ok()
        && virtax.disk_remove(&cold_data.id).await.is_ok();
    if cold_clean_ok {
        let _ = journal.update_op(&cold_op_id, "COMMITTED", &cold_res, None);
    }
    let _ = remove_named(virtax, cfg, &warm_name).await;
    let _ = remove_named(virtax, cfg, &snap_name).await;
    if let Some(eph) = ephemeral_source {
        let _ = remove_named(virtax, cfg, &eph).await;
    }

    let report = BenchReport {
        scale,
        database_size_bytes: src_inspect.database_size_bytes,
        source_buffers: src_inspect.resident_buffers_target,
        warm_branch: BenchSide {
            create_to_sql_ms: warm_sql_ms,
            buffers_before_first_query: warm_bufs_before,
            postmaster_preserved: warm_rep.postmaster_preserved,
            first_lookup_5k: warm_q1,
            second_lookup_5k: warm_q2,
            pgbench_select_tps: warm_tps,
        },
        cold_disk_branch: BenchSide {
            create_to_sql_ms: cold_sql_ms,
            buffers_before_first_query: cold_inspect.resident_buffers_target,
            postmaster_preserved: cold_inspect.postmaster_start_time
                == snap_rep.snapshot.postmaster_start_time,
            first_lookup_5k: cold_q1,
            second_lookup_5k: cold_q2,
            pgbench_select_tps: cold_tps,
        },
        hibernate_ms: hib.duration_ms,
        wake_to_sql_ms: woke.duration_ms,
        post_wake_lookup_5k: post_wake_q1,
        post_wake_buffers: woke.resident_buffers_target.unwrap_or(0),
        cluster_ram_used_before_bytes: totals_before.memory_used,
        cluster_ram_used_peak_bytes: totals_peak.memory_used,
    };

    if let Some(path) = out_path {
        let json = serde_json::to_string_pretty(&report)?;
        std::fs::write(path, json)
            .with_context(|| format!("write benchmark JSON to {}", path.display()))?;
    }

    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;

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
