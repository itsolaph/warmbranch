use std::collections::BTreeMap;
use std::convert::Infallible;
use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use bytes::Bytes;
use http::{Method, Request, Response, StatusCode, header};
use http_body_util::Full;
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use serde::Serialize;
use tokio::net::TcpListener;
use tokio::sync::{Mutex, Notify};
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use warmbranch_proto::virtax::control::cluster::event::What;
use warmbranch_proto::virtax::machine::Phase;
use warmbranch_proto::warmbranch::v1::{InspectReply, InspectRequest};

use crate::journal::{EndpointEntry, Journal};
use crate::virtax_client::VirtaxClient;

const GUEST_SERVICE_NAME: &str = "warmbranch-guest";
const METHOD_INSPECT: &str = "/warmbranch.v1.Agent/Inspect";

/// Admission gate allowing coordinated capture drain without dropping client connections.
pub struct AdmissionGate {
    admitting: AtomicBool,
    active: AtomicUsize,
    admit_notify: Notify,
    drain_notify: Notify,
}

pub struct ActiveGuard {
    gate: Arc<AdmissionGate>,
}

impl Drop for ActiveGuard {
    fn drop(&mut self) {
        let prev = self.gate.active.fetch_sub(1, Ordering::AcqRel);
        if prev == 1 {
            self.gate.drain_notify.notify_waiters();
        }
    }
}

impl Default for AdmissionGate {
    fn default() -> Self {
        Self::new()
    }
}

impl AdmissionGate {
    pub fn new() -> Self {
        Self {
            admitting: AtomicBool::new(true),
            active: AtomicUsize::new(0),
            admit_notify: Notify::new(),
            drain_notify: Notify::new(),
        }
    }

    pub fn is_admitting(&self) -> bool {
        self.admitting.load(Ordering::Acquire)
    }

    pub fn active_count(&self) -> usize {
        self.active.load(Ordering::Acquire)
    }

    /// Waits until admission is open (up to `limit`) and returns an RAII guard tracking the
    /// active connection. Prevents TOCTOU races between checking `admitting` and incrementing.
    pub async fn acquire(self: &Arc<Self>, limit: Duration) -> Result<ActiveGuard> {
        let deadline = Instant::now() + limit;
        loop {
            while !self.admitting.load(Ordering::Acquire) {
                let notified = self.admit_notify.notified();
                if self.admitting.load(Ordering::Acquire) {
                    break;
                }
                let rem = deadline.saturating_duration_since(Instant::now());
                if rem.is_zero() {
                    anyhow::bail!("connection timed out waiting for admission gate to resume");
                }
                tokio::time::timeout(rem, notified)
                    .await
                    .map_err(|_| anyhow::anyhow!("admission gate remained paused past timeout"))?;
            }
            self.active.fetch_add(1, Ordering::AcqRel);
            if self.admitting.load(Ordering::Acquire) {
                return Ok(ActiveGuard {
                    gate: Arc::clone(self),
                });
            }
            // Race: drain flipped `admitting` false just before our increment. Roll back & retry.
            let prev = self.active.fetch_sub(1, Ordering::AcqRel);
            if prev == 1 {
                self.drain_notify.notify_waiters();
            }
        }
    }

    /// Closes new admissions and waits up to `limit` for active connections to reach zero.
    pub async fn begin_drain(&self, limit: Duration) -> bool {
        self.admitting.store(false, Ordering::Release);
        let deadline = Instant::now() + limit;
        loop {
            if self.active.load(Ordering::Acquire) == 0 {
                return true;
            }
            let notified = self.drain_notify.notified();
            if self.active.load(Ordering::Acquire) == 0 {
                return true;
            }
            let rem = deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                return false;
            }
            let _ = tokio::time::timeout(rem, notified).await;
        }
    }

    /// Re-opens admission and releases all queued connections immediately.
    pub fn resume(&self) {
        self.admitting.store(true, Ordering::Release);
        self.admit_notify.notify_waiters();
    }
}

struct EndpointRuntime {
    entry: EndpointEntry,
    gate: Arc<AdmissionGate>,
    wake_lock: Arc<Mutex<()>>,
    waking: Arc<AtomicBool>,
    wake_count: Arc<AtomicU64>,
    total_conns: Arc<AtomicU64>,
    last_wake_ms: Arc<AtomicU64>,
    stop: CancellationToken,
}

#[derive(Serialize)]
pub struct EndpointStatus {
    pub name: String,
    pub kind: String,
    pub machine_id: String,
    pub port: u16,
    pub admitting: bool,
    pub active_conns: usize,
    pub total_conns: u64,
    pub wake_count: u64,
    pub last_wake_ms: u64,
}

pub struct ProxySupervisor {
    bind_ip: IpAddr,
    db_path: PathBuf,
    virtax: VirtaxClient,
    endpoints: RwLock<BTreeMap<String, Arc<EndpointRuntime>>>,
}

impl ProxySupervisor {
    pub fn new(bind_ip: IpAddr, db_path: PathBuf, virtax: VirtaxClient) -> Arc<Self> {
        Arc::new(Self {
            bind_ip,
            db_path,
            virtax,
            endpoints: RwLock::new(BTreeMap::new()),
        })
    }

    pub async fn sync_from_journal(self: &Arc<Self>) -> Result<usize> {
        let entries = Journal::open(&self.db_path)?.list_endpoints()?;
        let mut desired: BTreeMap<String, EndpointEntry> = BTreeMap::new();
        for e in entries {
            desired.insert(e.name.clone(), e);
        }

        let mut to_spawn = Vec::new();
        {
            let mut map = self.endpoints.write().expect("endpoints rwlock poisoned");
            let stale: Vec<String> = map
                .iter()
                .filter_map(|(k, rt)| match desired.get(k) {
                    None => Some(k.clone()),
                    Some(e)
                        if e.machine_id != rt.entry.machine_id
                            || e.proxy_port != rt.entry.proxy_port =>
                    {
                        Some(k.clone())
                    }
                    _ => None,
                })
                .collect();
            for k in stale {
                if let Some(rt) = map.remove(&k) {
                    info!(endpoint = %k, port = rt.entry.proxy_port, "stopping stale endpoint proxy");
                    rt.stop.cancel();
                }
            }

            for (name, entry) in desired {
                if map.contains_key(&name) {
                    continue;
                }
                let rt = Arc::new(EndpointRuntime {
                    entry,
                    gate: Arc::new(AdmissionGate::new()),
                    wake_lock: Arc::new(Mutex::new(())),
                    waking: Arc::new(AtomicBool::new(false)),
                    wake_count: Arc::new(AtomicU64::new(0)),
                    total_conns: Arc::new(AtomicU64::new(0)),
                    last_wake_ms: Arc::new(AtomicU64::new(0)),
                    stop: CancellationToken::new(),
                });
                to_spawn.push(rt);
            }
        }

        for rt in to_spawn {
            let bind_addr = SocketAddr::new(self.bind_ip, rt.entry.proxy_port);
            let listener = match TcpListener::bind(bind_addr).await {
                Ok(l) => l,
                Err(err) => {
                    warn!(endpoint = %rt.entry.name, %bind_addr, %err, "failed to bind branch proxy port");
                    continue;
                }
            };
            {
                let mut map = self.endpoints.write().expect("endpoints rwlock poisoned");
                map.insert(rt.entry.name.clone(), Arc::clone(&rt));
            }
            info!(
                endpoint = %rt.entry.name,
                kind = %rt.entry.kind,
                machine_id = %rt.entry.machine_id,
                %bind_addr,
                "listening for PostgreSQL connections (Inside/Tunnel + wake-on-SQL)"
            );
            let sup = Arc::clone(self);
            tokio::spawn(async move {
                run_endpoint_listener(sup, rt, listener).await;
            });
        }

        Ok(self
            .endpoints
            .read()
            .expect("endpoints rwlock poisoned")
            .len())
    }

    pub fn status_snapshot(&self) -> Vec<EndpointStatus> {
        let map = self.endpoints.read().expect("endpoints rwlock poisoned");
        map.values()
            .map(|rt| EndpointStatus {
                name: rt.entry.name.clone(),
                kind: rt.entry.kind.clone(),
                machine_id: rt.entry.machine_id.clone(),
                port: rt.entry.proxy_port,
                admitting: rt.gate.is_admitting(),
                active_conns: rt.gate.active_count(),
                total_conns: rt.total_conns.load(Ordering::Relaxed),
                wake_count: rt.wake_count.load(Ordering::Relaxed),
                last_wake_ms: rt.last_wake_ms.load(Ordering::Relaxed),
            })
            .collect()
    }

    pub async fn drain(&self, name: &str, timeout_ms: u64) -> Option<(bool, usize)> {
        let rt = {
            let map = self.endpoints.read().expect("endpoints rwlock poisoned");
            map.get(name).cloned()
        }?;
        let drained = rt.gate.begin_drain(Duration::from_millis(timeout_ms)).await;
        Some((drained, rt.gate.active_count()))
    }

    pub fn resume(&self, name: &str) -> bool {
        let rt = {
            let map = self.endpoints.read().expect("endpoints rwlock poisoned");
            map.get(name).cloned()
        };
        if let Some(rt) = rt {
            rt.gate.resume();
            true
        } else {
            false
        }
    }

    pub fn stop_all(&self) {
        let map = self.endpoints.read().expect("endpoints rwlock poisoned");
        for rt in map.values() {
            rt.stop.cancel();
        }
    }
}

async fn ensure_running_with_wake(sup: &ProxySupervisor, rt: &EndpointRuntime) -> Result<()> {
    // Fast path: only bypass wake_lock when not currently waking and machine is already running.
    if !rt.waking.load(Ordering::Acquire) {
        let m = sup.virtax.machine_get(&rt.entry.machine_id).await?;
        if m.phase() == Phase::Running {
            return Ok(());
        }
        if m.phase() != Phase::Hibernated {
            anyhow::bail!(
                "endpoint {} (machine {}) is in phase {:?}, cannot accept SQL connections",
                rt.entry.name,
                rt.entry.machine_id,
                m.phase()
            );
        }
    }

    // Single-flight lock: concurrent SQL connects share one Machine/Wake and wait until
    // both Phase::Running AND guest readiness finish before forwarding.
    let _guard = rt.wake_lock.lock().await;
    let recheck = sup.virtax.machine_get(&rt.entry.machine_id).await?;
    if recheck.phase() == Phase::Running {
        return Ok(());
    }
    if recheck.phase() != Phase::Hibernated {
        anyhow::bail!(
            "endpoint {} (machine {}) is in phase {:?}, cannot accept SQL connections",
            rt.entry.name,
            rt.entry.machine_id,
            recheck.phase()
        );
    }

    rt.waking.store(true, Ordering::Release);
    let wake_res: Result<()> = async {
        let t0 = Instant::now();
        info!(
            endpoint = %rt.entry.name,
            machine_id = %rt.entry.machine_id,
            "auto-waking hibernated PostgreSQL branch on incoming SQL connect"
        );
        sup.virtax.machine_wake(&rt.entry.machine_id).await?;
        sup.virtax
            .machine_wait_phase(&rt.entry.machine_id, Phase::Running, Duration::from_secs(30))
            .await?;

        // Wait until guest agent confirms PostgreSQL is accepting queries (fail closed on timeout).
        let ready_deadline = Instant::now() + Duration::from_secs(15);
        loop {
            let req = InspectRequest {
                database: rt.entry.database.clone(),
                target_relation: rt.entry.target_relation.clone(),
            };
            if let Ok(rep) = sup
                .virtax
                .inside_call::<_, InspectReply>(
                    &rt.entry.machine_id,
                    GUEST_SERVICE_NAME,
                    METHOD_INSPECT,
                    &req,
                )
                .await
                && rep.ok
            {
                break;
            }
            if Instant::now() >= ready_deadline {
                anyhow::bail!(
                    "endpoint {} woke to PHASE_RUNNING but guest Inspect did not confirm readiness within 15s",
                    rt.entry.name
                );
            }
            tokio::time::sleep(Duration::from_millis(80)).await;
        }

        let wake_ms = u64::try_from(t0.elapsed().as_millis()).unwrap_or(u64::MAX);
        rt.wake_count.fetch_add(1, Ordering::Relaxed);
        rt.last_wake_ms.store(wake_ms, Ordering::Relaxed);
        if let Ok(j) = Journal::open(&sup.db_path) {
            if rt.entry.kind == "branch" {
                let _ = j.set_branch_state(&rt.entry.name, "PUBLISHED");
            } else {
                let _ = j.set_source_state(&rt.entry.name, "SERVING");
            }
        }
        info!(
            endpoint = %rt.entry.name,
            machine_id = %rt.entry.machine_id,
            wake_ms,
            "hibernated branch woke and is serving SQL"
        );
        Ok(())
    }
    .await;
    rt.waking.store(false, Ordering::Release);
    wake_res
}

async fn run_endpoint_listener(
    sup: Arc<ProxySupervisor>,
    rt: Arc<EndpointRuntime>,
    listener: TcpListener,
) {
    loop {
        tokio::select! {
            () = rt.stop.cancelled() => return,
            accepted = listener.accept() => match accepted {
                Ok((stream, peer)) => {
                    let sup = Arc::clone(&sup);
                    let rt = Arc::clone(&rt);
                    tokio::spawn(async move {
                        let _active = match rt.gate.acquire(Duration::from_secs(15)).await {
                            Ok(g) => g,
                            Err(err) => {
                                warn!(endpoint = %rt.entry.name, %peer, %err, "rejected connection during drain");
                                return;
                            }
                        };
                        rt.total_conns.fetch_add(1, Ordering::Relaxed);
                        if let Err(err) = ensure_running_with_wake(&sup, &rt).await {
                            warn!(endpoint = %rt.entry.name, %peer, %err, "endpoint wake/readiness failed");
                            return;
                        }
                        if let Err(err) = sup.virtax.inside_tunnel(&rt.entry.machine_id, 5432, stream).await {
                            warn!(endpoint = %rt.entry.name, %peer, %err, "Inside/Tunnel closed with error");
                        }
                    });
                }
                Err(err) => {
                    warn!(endpoint = %rt.entry.name, %err, "TCP accept error");
                }
            }
        }
    }
}

fn json_resp(status: StatusCode, val: &impl Serialize) -> Response<Full<Bytes>> {
    let body = serde_json::to_vec(val).unwrap_or_else(|_| b"{}".to_vec());
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Full::new(Bytes::from(body)))
        .expect("valid HTTP response")
}

async fn handle_control(
    req: Request<Incoming>,
    sup: Arc<ProxySupervisor>,
) -> Response<Full<Bytes>> {
    let path = req.uri().path().to_owned();
    let query = req.uri().query().unwrap_or("").to_owned();
    match (req.method(), path.as_str()) {
        (&Method::GET, "/status") => json_resp(
            StatusCode::OK,
            &serde_json::json!({ "ok": true, "endpoints": sup.status_snapshot() }),
        ),
        (&Method::POST, "/reload") => match sup.sync_from_journal().await {
            Ok(count) => json_resp(
                StatusCode::OK,
                &serde_json::json!({ "ok": true, "endpoints": count }),
            ),
            Err(err) => json_resp(
                StatusCode::INTERNAL_SERVER_ERROR,
                &serde_json::json!({ "ok": false, "error": err.to_string() }),
            ),
        },
        (&Method::POST, p) if p.starts_with("/drain/") => {
            let name = &p["/drain/".len()..];
            let timeout_ms = query
                .split('&')
                .find_map(|kv| kv.strip_prefix("timeout_ms="))
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(3000);
            match sup.drain(name, timeout_ms).await {
                Some((drained, active_conns)) => json_resp(
                    StatusCode::OK,
                    &serde_json::json!({ "ok": true, "name": name, "drained": drained, "active_conns": active_conns }),
                ),
                None => json_resp(
                    StatusCode::NOT_FOUND,
                    &serde_json::json!({ "ok": false, "error": "endpoint not found" }),
                ),
            }
        }
        (&Method::POST, p) if p.starts_with("/resume/") => {
            let name = &p["/resume/".len()..];
            if sup.resume(name) {
                json_resp(
                    StatusCode::OK,
                    &serde_json::json!({ "ok": true, "name": name, "admitting": true }),
                )
            } else {
                json_resp(
                    StatusCode::NOT_FOUND,
                    &serde_json::json!({ "ok": false, "error": "endpoint not found" }),
                )
            }
        }
        _ => json_resp(
            StatusCode::NOT_FOUND,
            &serde_json::json!({ "ok": false, "error": "unknown route" }),
        ),
    }
}

pub async fn run_proxy_server(
    bind_ip: IpAddr,
    control_addr: SocketAddr,
    db_path: PathBuf,
    virtax: VirtaxClient,
    stop: CancellationToken,
) -> Result<()> {
    let sup = ProxySupervisor::new(bind_ip, db_path, virtax.clone());
    let initial = sup.sync_from_journal().await?;
    info!(initial_endpoints = initial, %control_addr, "warmbranch proxy supervisor ready");

    // Spawn Cluster/Events stream watcher for live lifecycle telemetry.
    let ev_stop = stop.clone();
    let ev_client = virtax.clone();
    tokio::spawn(async move {
        let mut cursor: Option<u64> = None;
        loop {
            if ev_stop.is_cancelled() {
                return;
            }
            match ev_client.watch_events(cursor).await {
                Ok(mut stream) => loop {
                    tokio::select! {
                        () = ev_stop.cancelled() => return,
                        msg = stream.message() => match msg {
                            Ok(Some(ev)) => {
                                cursor = Some(ev.at);
                                match ev.what {
                                    Some(What::MachinePhase(mp)) => {
                                        info!(at = ev.at, machine = %mp.machine, from = ?mp.from(), to = ?mp.to(), "cluster event: MachinePhase");
                                    }
                                    Some(What::PointReady(pr)) => {
                                        info!(at = ev.at, point = %pr.point, of = %pr.of, "cluster event: PointReady");
                                    }
                                    Some(What::PointFailed(pf)) => {
                                        warn!(at = ev.at, point = %pf.point, of = %pf.of, why = %pf.why, "cluster event: PointFailed");
                                    }
                                    Some(What::MachineCalledOff(co)) => {
                                        warn!(at = ev.at, machine = %co.machine, why = %co.why, "cluster event: MachineCalledOff");
                                    }
                                    _ => {}
                                }
                            }
                            Ok(None) => break,
                            Err(err) => {
                                warn!(%err, "Cluster/Events stream disconnected; reconnecting");
                                break;
                            }
                        }
                    }
                },
                Err(err) => {
                    warn!(%err, "failed to subscribe to Cluster/Events");
                }
            }
            tokio::select! {
                () = ev_stop.cancelled() => return,
                () = tokio::time::sleep(Duration::from_secs(2)) => {}
            }
        }
    });

    // Periodic journal sync so CLI-created branches automatically get TCP listeners even without /reload.
    let sync_sup = Arc::clone(&sup);
    let sync_stop = stop.clone();
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_secs(2));
        loop {
            tokio::select! {
                () = sync_stop.cancelled() => return,
                _ = tick.tick() => {
                    let _ = sync_sup.sync_from_journal().await;
                }
            }
        }
    });

    let listener = TcpListener::bind(control_addr)
        .await
        .with_context(|| format!("bind proxy control plane at {control_addr}"))?;
    loop {
        tokio::select! {
            () = stop.cancelled() => {
                sup.stop_all();
                return Ok(());
            }
            accepted = listener.accept() => {
                let (stream, _) = accepted?;
                let sup = Arc::clone(&sup);
                tokio::spawn(async move {
                    let svc = service_fn(move |req| {
                        let sup = Arc::clone(&sup);
                        async move { Ok::<_, Infallible>(handle_control(req, sup).await) }
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), svc)
                        .await;
                });
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn admission_gate_drains_and_resumes_cleanly() {
        let gate = Arc::new(AdmissionGate::new());
        let g1 = gate.acquire(Duration::from_secs(1)).await.unwrap();
        assert_eq!(gate.active_count(), 1);

        let gate_drain = Arc::clone(&gate);
        let drain_task =
            tokio::spawn(async move { gate_drain.begin_drain(Duration::from_secs(2)).await });

        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(!gate.is_admitting());

        // New connection blocks while draining.
        let gate_waiter = Arc::clone(&gate);
        let waiter = tokio::spawn(async move {
            let t0 = Instant::now();
            let _g2 = gate_waiter.acquire(Duration::from_secs(2)).await.unwrap();
            t0.elapsed()
        });

        // Release active connection -> drain completes!
        drop(g1);
        assert!(drain_task.await.unwrap());
        assert_eq!(gate.active_count(), 0);

        tokio::time::sleep(Duration::from_millis(40)).await;
        assert!(!waiter.is_finished());

        // Resume -> queued connection proceeds!
        gate.resume();
        let waited = waiter.await.unwrap();
        assert!(waited >= Duration::from_millis(35));
    }
}
