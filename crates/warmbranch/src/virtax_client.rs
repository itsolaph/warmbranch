use std::collections::HashMap;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use prost::Message;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::metadata::MetadataValue;
use tonic::service::Interceptor;
use tonic::service::interceptor::InterceptedService;
use tonic::transport::{Channel, Endpoint};
use tonic::{Request, Status};

use warmbranch_proto::virtax::cluster::Placed;
use warmbranch_proto::virtax::control::cluster::cluster_client::ClusterClient;
use warmbranch_proto::virtax::control::cluster::{
    Event, EventsRequest, NodesAnswer, NodesRequest, Totals, TotalsRequest, VersionAnswer,
    VersionRequest,
};
use warmbranch_proto::virtax::control::disk::disk_client::DiskClient;
use warmbranch_proto::virtax::control::disk::{
    CopyRequest, CreateRequest as DiskCreateRequest, FromImageRequest, ListRequest as DiskListReq,
    ReadyRequest as DiskReadyRequest, RemoveRequest as DiskRemoveRequest,
};
use warmbranch_proto::virtax::control::inside::inside_client::InsideClient;
use warmbranch_proto::virtax::control::inside::{
    CallRequest, CallStart, Chunk, Exec, ExecRequest, ExecStart, Port, TunnelRequest, TunnelStart,
    call_request, exec_request, tunnel_request, tunnel_start, written,
};
use warmbranch_proto::virtax::control::machine::machine_client::MachineClient;
use warmbranch_proto::virtax::control::machine::{
    CaptureRequest, CreateRequest as MachineCreateRequest, GetRequest as MachineGetRequest,
    HibernateRequest, ListRequest as MachineListRequest, RemoveRequest as MachineRemoveRequest,
    StopRequest, WakeRequest,
};
use warmbranch_proto::virtax::control::network::network_client::NetworkClient;
use warmbranch_proto::virtax::control::network::{
    CreateRequest as NetCreateRequest, ListRequest as NetListRequest,
    RemoveRequest as NetRemoveRequest,
};
use warmbranch_proto::virtax::control::point::point_client::PointClient;
use warmbranch_proto::virtax::control::point::{
    GetRequest as PointGetRequest, ListRequest as PointListRequest, PinRequest,
    ReadyRequest as PointReadyRequest, RemoveRequest as PointRemoveRequest, UnpinRequest,
};
use warmbranch_proto::virtax::machine::{
    BlockDevice, Described, Device, Disk, Egress, EnvValue, Environment, FromOci, FromPoint,
    Inside, Labels, NetDevice, Network, Phase, Point, Run, Size, Start, UsesService, device,
    egress, env_value, start,
};

const TUNNEL_CHUNK: usize = 32 * 1024;
const STOP_REMOVE_RPC_TIMEOUT: Duration = Duration::from_secs(10);
const WAIT_PHASE_RPC_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Debug, Clone, Copy)]
struct CleanupRetryConfig {
    overall_timeout: Duration,
    per_rpc_timeout: Duration,
    initial_poll: Duration,
    max_poll: Duration,
}

const STOP_REMOVE_RETRY: CleanupRetryConfig = CleanupRetryConfig {
    overall_timeout: Duration::from_secs(30),
    per_rpc_timeout: STOP_REMOVE_RPC_TIMEOUT,
    initial_poll: Duration::from_millis(50),
    max_poll: Duration::from_millis(500),
};

const DISK_REMOVE_RETRY: CleanupRetryConfig = CleanupRetryConfig {
    overall_timeout: Duration::from_secs(20),
    per_rpc_timeout: STOP_REMOVE_RPC_TIMEOUT,
    initial_poll: Duration::from_millis(50),
    max_poll: Duration::from_millis(500),
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MachineRemoveState {
    ReadyToRemove,
    NeedsStop,
    WaitingToSettle,
}

fn classify_machine_for_removal(m: &Placed) -> MachineRemoveState {
    let in_transit = m.moving.is_some() || m.arriving.is_some();
    if !in_transit
        && matches!(
            (m.phase(), m.wanted()),
            (Phase::Stopped, Phase::Stopped) | (Phase::Hibernated, Phase::Hibernated)
        )
    {
        return MachineRemoveState::ReadyToRemove;
    }
    if m.wanted() != Phase::Stopped || m.gently.is_some() {
        MachineRemoveState::NeedsStop
    } else {
        MachineRemoveState::WaitingToSettle
    }
}

fn details_contains_ascii(haystack: &[u8], needle: &[u8]) -> bool {
    !needle.is_empty() && haystack.windows(needle.len()).any(|w| w == needle)
}

fn format_status(status: &Status) -> String {
    if status.message().is_empty() {
        format!("{:?}", status.code())
    } else {
        format!("{:?}: {}", status.code(), status.message())
    }
}

fn format_placed_summary(m: &Placed) -> String {
    let mut parts = vec![
        format!("phase={:?}", m.phase()),
        format!("wanted={:?}", m.wanted()),
    ];
    if let Some(waiting) = &m.waiting {
        parts.push(format!("waiting={waiting:?}"));
    }
    if let Some(moving) = &m.moving {
        parts.push(format!("moving={moving:?}"));
    }
    if let Some(arriving) = &m.arriving {
        parts.push(format!("arriving_from={:?}", arriving.from));
    }
    if let Some(gently) = m.gently {
        parts.push(format!("gently={gently}s"));
    }
    if let Some(off) = &m.called_off {
        parts.push(format!("called_off={:?}({:?})", off.doing(), off.why));
    }
    parts.join(", ")
}

fn is_retryable_machine_race_status(status: &Status) -> bool {
    match status.code() {
        tonic::Code::FailedPrecondition | tonic::Code::Aborted => true,
        tonic::Code::Unavailable => {
            let details = status.details();
            details_contains_ascii(details, b"WrongPhase")
                || details_contains_ascii(details, b"NotSettled")
        }
        _ => false,
    }
}

fn is_permanent_disk_precondition(status: &Status) -> bool {
    let details = status.details();
    if details_contains_ascii(details, b"DiskFrozen")
        || details_contains_ascii(details, b"DiskHeld")
    {
        return true;
    }
    let msg = status.message().to_ascii_lowercase();
    msg.contains("disk frozen")
        || msg.contains("is frozen")
        || msg.contains("held by point")
        || msg.contains("disk held by")
}

fn is_retryable_disk_remove_status(status: &Status) -> bool {
    match status.code() {
        tonic::Code::FailedPrecondition => !is_permanent_disk_precondition(status),
        tonic::Code::Aborted => true,
        tonic::Code::Unavailable => {
            let details = status.details();
            if details_contains_ascii(details, b"DiskNotLetGo")
                || details_contains_ascii(details, b"DiskInUse")
            {
                return true;
            }
            let msg = status.message().to_ascii_lowercase();
            msg.contains("not let go")
                || msg.contains("still has it open")
                || msg.contains("still open")
                || msg.contains("in use")
                || msg.contains("busy")
                || msg.contains("try again")
        }
        _ => false,
    }
}

fn stop_remove_timeout_error(
    machine_id: &str,
    elapsed: Duration,
    attempts: u32,
    last_placed: Option<&Placed>,
    last_err: Option<&str>,
) -> anyhow::Error {
    let state = last_placed.map_or_else(|| "state=unknown".to_owned(), format_placed_summary);
    let err_detail = last_err.map_or_else(String::new, |e| format!(", last_error={e}"));
    anyhow!(
        "timed out after {:.1}s stopping/removing machine {machine_id} (attempts={attempts}, {state}{err_detail}); re-run `warmbranch reconcile` once Virtax finishes transitioning",
        elapsed.as_secs_f64()
    )
}

fn disk_remove_timeout_error(
    disk_id: &str,
    elapsed: Duration,
    attempts: u32,
    last_err: Option<&str>,
) -> anyhow::Error {
    let err_detail = last_err.map_or_else(String::new, |e| format!(", last_error={e}"));
    anyhow!(
        "timed out after {:.1}s removing disk {disk_id} (attempts={attempts}{err_detail}); disk may still be held by a releasing worker or active machine",
        elapsed.as_secs_f64()
    )
}

async fn sleep_before_retry(
    deadline: Instant,
    poll_delay: &mut Duration,
    max_poll: Duration,
) -> bool {
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        return false;
    }
    let wait = (*poll_delay).min(remaining);
    tokio::time::sleep(wait).await;
    *poll_delay = poll_delay.saturating_mul(2).min(max_poll);
    Instant::now() < deadline
}

trait CleanupRpc {
    async fn get_machine(
        &self,
        machine_id: &str,
        timeout: Duration,
    ) -> std::result::Result<Placed, Status>;

    async fn stop_machine(
        &self,
        machine_id: &str,
        force: bool,
        timeout: Duration,
    ) -> std::result::Result<(), Status>;

    async fn remove_machine(
        &self,
        machine_id: &str,
        timeout: Duration,
    ) -> std::result::Result<(), Status>;

    async fn remove_disk(
        &self,
        disk_id: &str,
        timeout: Duration,
    ) -> std::result::Result<(), Status>;
}

async fn stop_and_remove_machine_with_config<R: CleanupRpc>(
    rpc: &R,
    machine_id: &str,
    cfg: CleanupRetryConfig,
) -> Result<()> {
    let started = Instant::now();
    let deadline = started + cfg.overall_timeout;
    let mut poll_delay = cfg.initial_poll;
    let mut attempts = 0u32;
    let mut last_placed: Option<Placed> = None;
    let mut last_err: Option<String> = None;
    let mut last_stop_state: Option<(Phase, Phase, bool)> = None;
    let mut immediate_recheck_used = false;

    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(stop_remove_timeout_error(
                machine_id,
                started.elapsed(),
                attempts,
                last_placed.as_ref(),
                last_err.as_deref(),
            ));
        }

        attempts += 1;
        let get_timeout = remaining.min(cfg.per_rpc_timeout);
        let placed =
            match tokio::time::timeout(get_timeout, rpc.get_machine(machine_id, get_timeout)).await
            {
                Ok(Ok(m)) => m,
                Ok(Err(s)) if s.code() == tonic::Code::NotFound => return Ok(()),
                Ok(Err(s)) if s.code() == tonic::Code::DeadlineExceeded => {
                    last_err = Some(format!("get: {}", format_status(&s)));
                    if !sleep_before_retry(deadline, &mut poll_delay, cfg.max_poll).await {
                        return Err(stop_remove_timeout_error(
                            machine_id,
                            started.elapsed(),
                            attempts,
                            last_placed.as_ref(),
                            last_err.as_deref(),
                        ));
                    }
                    immediate_recheck_used = false;
                    continue;
                }
                Ok(Err(s)) => {
                    return Err(anyhow!("get machine {machine_id}: {}", format_status(&s)));
                }
                Err(_) => {
                    last_err = Some(format!(
                        "get: RPC timed out after {}ms",
                        get_timeout.as_millis()
                    ));
                    if !sleep_before_retry(deadline, &mut poll_delay, cfg.max_poll).await {
                        return Err(stop_remove_timeout_error(
                            machine_id,
                            started.elapsed(),
                            attempts,
                            last_placed.as_ref(),
                            last_err.as_deref(),
                        ));
                    }
                    immediate_recheck_used = false;
                    continue;
                }
            };

        let readiness = classify_machine_for_removal(&placed);
        let state_key = (placed.phase(), placed.wanted(), placed.gently.is_some());
        last_placed = Some(placed);

        match readiness {
            MachineRemoveState::ReadyToRemove => {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    return Err(stop_remove_timeout_error(
                        machine_id,
                        started.elapsed(),
                        attempts,
                        last_placed.as_ref(),
                        last_err.as_deref(),
                    ));
                }
                let remove_timeout = remaining.min(cfg.per_rpc_timeout);
                match tokio::time::timeout(
                    remove_timeout,
                    rpc.remove_machine(machine_id, remove_timeout),
                )
                .await
                {
                    Ok(Ok(())) => return Ok(()),
                    Ok(Err(s)) if s.code() == tonic::Code::NotFound => return Ok(()),
                    Ok(Err(s))
                        if is_retryable_machine_race_status(&s)
                            || s.code() == tonic::Code::DeadlineExceeded =>
                    {
                        last_err = Some(format!("remove: {}", format_status(&s)));
                        last_stop_state = None;
                        if !sleep_before_retry(deadline, &mut poll_delay, cfg.max_poll).await {
                            return Err(stop_remove_timeout_error(
                                machine_id,
                                started.elapsed(),
                                attempts,
                                last_placed.as_ref(),
                                last_err.as_deref(),
                            ));
                        }
                        immediate_recheck_used = false;
                    }
                    Ok(Err(s)) => {
                        return Err(anyhow!(
                            "remove machine {machine_id}: {}",
                            format_status(&s)
                        ));
                    }
                    Err(_) => {
                        last_err = Some(format!(
                            "remove: RPC timed out after {}ms",
                            remove_timeout.as_millis()
                        ));
                        last_stop_state = None;
                        if !sleep_before_retry(deadline, &mut poll_delay, cfg.max_poll).await {
                            return Err(stop_remove_timeout_error(
                                machine_id,
                                started.elapsed(),
                                attempts,
                                last_placed.as_ref(),
                                last_err.as_deref(),
                            ));
                        }
                        immediate_recheck_used = false;
                    }
                }
            }
            MachineRemoveState::NeedsStop => {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    return Err(stop_remove_timeout_error(
                        machine_id,
                        started.elapsed(),
                        attempts,
                        last_placed.as_ref(),
                        last_err.as_deref(),
                    ));
                }
                let stop_timeout = remaining.min(cfg.per_rpc_timeout);
                match tokio::time::timeout(
                    stop_timeout,
                    rpc.stop_machine(machine_id, true, stop_timeout),
                )
                .await
                {
                    Ok(Ok(())) => {
                        if last_stop_state != Some(state_key) && !immediate_recheck_used {
                            last_stop_state = Some(state_key);
                            immediate_recheck_used = true;
                            continue;
                        }
                        last_stop_state = Some(state_key);
                        if !sleep_before_retry(deadline, &mut poll_delay, cfg.max_poll).await {
                            return Err(stop_remove_timeout_error(
                                machine_id,
                                started.elapsed(),
                                attempts,
                                last_placed.as_ref(),
                                last_err.as_deref(),
                            ));
                        }
                        immediate_recheck_used = false;
                    }
                    Ok(Err(s)) if s.code() == tonic::Code::NotFound => return Ok(()),
                    Ok(Err(s))
                        if is_retryable_machine_race_status(&s)
                            || s.code() == tonic::Code::DeadlineExceeded =>
                    {
                        last_err = Some(format!("stop: {}", format_status(&s)));
                        if !sleep_before_retry(deadline, &mut poll_delay, cfg.max_poll).await {
                            return Err(stop_remove_timeout_error(
                                machine_id,
                                started.elapsed(),
                                attempts,
                                last_placed.as_ref(),
                                last_err.as_deref(),
                            ));
                        }
                        immediate_recheck_used = false;
                    }
                    Ok(Err(s)) => {
                        return Err(anyhow!("stop machine {machine_id}: {}", format_status(&s)));
                    }
                    Err(_) => {
                        last_err = Some(format!(
                            "stop: RPC timed out after {}ms",
                            stop_timeout.as_millis()
                        ));
                        if !sleep_before_retry(deadline, &mut poll_delay, cfg.max_poll).await {
                            return Err(stop_remove_timeout_error(
                                machine_id,
                                started.elapsed(),
                                attempts,
                                last_placed.as_ref(),
                                last_err.as_deref(),
                            ));
                        }
                        immediate_recheck_used = false;
                    }
                }
            }
            MachineRemoveState::WaitingToSettle => {
                if !sleep_before_retry(deadline, &mut poll_delay, cfg.max_poll).await {
                    return Err(stop_remove_timeout_error(
                        machine_id,
                        started.elapsed(),
                        attempts,
                        last_placed.as_ref(),
                        last_err.as_deref(),
                    ));
                }
                immediate_recheck_used = false;
            }
        }
    }
}

async fn disk_remove_with_config<R: CleanupRpc>(
    rpc: &R,
    disk_id: &str,
    cfg: CleanupRetryConfig,
) -> Result<()> {
    let started = Instant::now();
    let deadline = started + cfg.overall_timeout;
    let mut poll_delay = cfg.initial_poll;
    let mut attempts = 0u32;
    let mut last_err: Option<String> = None;

    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(disk_remove_timeout_error(
                disk_id,
                started.elapsed(),
                attempts,
                last_err.as_deref(),
            ));
        }

        attempts += 1;
        let rpc_timeout = remaining.min(cfg.per_rpc_timeout);
        match tokio::time::timeout(rpc_timeout, rpc.remove_disk(disk_id, rpc_timeout)).await {
            Ok(Ok(())) => return Ok(()),
            Ok(Err(s)) if s.code() == tonic::Code::NotFound => return Ok(()),
            Ok(Err(s))
                if is_retryable_disk_remove_status(&s)
                    || s.code() == tonic::Code::DeadlineExceeded =>
            {
                last_err = Some(format_status(&s));
                if !sleep_before_retry(deadline, &mut poll_delay, cfg.max_poll).await {
                    return Err(disk_remove_timeout_error(
                        disk_id,
                        started.elapsed(),
                        attempts,
                        last_err.as_deref(),
                    ));
                }
            }
            Ok(Err(s)) => {
                return Err(anyhow!("remove disk {disk_id}: {}", format_status(&s)));
            }
            Err(_) => {
                last_err = Some(format!("RPC timed out after {}ms", rpc_timeout.as_millis()));
                if !sleep_before_retry(deadline, &mut poll_delay, cfg.max_poll).await {
                    return Err(disk_remove_timeout_error(
                        disk_id,
                        started.elapsed(),
                        attempts,
                        last_err.as_deref(),
                    ));
                }
            }
        }
    }
}

#[derive(Clone)]
pub struct BearerAuth {
    header: Option<MetadataValue<tonic::metadata::Ascii>>,
}

impl BearerAuth {
    fn new(api_key: Option<&str>) -> Result<Self> {
        let header = match api_key {
            Some(k) if !k.trim().is_empty() => {
                let val = format!("Bearer {}", k.trim());
                Some(
                    MetadataValue::try_from(val)
                        .context("VIRTAX_API_KEY contains non-ASCII header bytes")?,
                )
            }
            _ => None,
        };
        Ok(Self { header })
    }
}

impl Interceptor for BearerAuth {
    fn call(&mut self, mut req: Request<()>) -> std::result::Result<Request<()>, Status> {
        if let Some(val) = &self.header {
            req.metadata_mut().insert("authorization", val.clone());
        }
        Ok(req)
    }
}

pub type AuthChannel = InterceptedService<Channel, BearerAuth>;

#[derive(Clone)]
pub struct VirtaxClient {
    pub cluster: ClusterClient<AuthChannel>,
    pub disk: DiskClient<AuthChannel>,
    pub inside: InsideClient<AuthChannel>,
    pub machine: MachineClient<AuthChannel>,
    pub network: NetworkClient<AuthChannel>,
    pub point: PointClient<AuthChannel>,
}

pub fn normalize_api_uri(api: &str) -> String {
    let trimmed = api.trim().trim_end_matches('/');
    if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
        trimmed.to_owned()
    } else if trimmed.contains(':') {
        format!("http://{trimmed}")
    } else {
        format!("http://{trimmed}:7400")
    }
}

pub fn described(name: impl Into<String>, labels: &[(&str, &str)]) -> Option<Described> {
    let mut map = HashMap::new();
    for (k, v) in labels {
        map.insert((*k).to_owned(), (*v).to_owned());
    }
    Some(Described {
        name: Some(name.into()),
        labels: if map.is_empty() {
            None
        } else {
            Some(Labels { labels: map })
        },
        tags: None,
    })
}

pub struct PgSourceSpec {
    pub name: String,
    pub boot_disk_id: String,
    pub data_disk_id: String,
    pub network_id: String,
    pub cpus: u32,
    pub memory_bytes: u64,
    pub database: String,
    pub password: String,
    pub shared_buffers: String,
    pub guest_service_name: String,
    pub guest_service_config_json: String,
    pub labels: Vec<(String, String)>,
}

#[derive(Debug, Clone)]
pub struct ExecOutput {
    pub exit_code: i32,
    pub stdout: String,
    pub stderr: String,
}

impl VirtaxClient {
    pub async fn connect(api: &str, api_key: Option<&str>) -> Result<Self> {
        let uri = normalize_api_uri(api);
        let auth = BearerAuth::new(api_key)?;
        let channel = Endpoint::from_shared(uri.clone())
            .with_context(|| format!("invalid Virtax API URI: {uri}"))?
            .connect_timeout(Duration::from_secs(10))
            .tcp_nodelay(true)
            .connect()
            .await
            .with_context(|| format!("connect to Virtax control API at {uri}"))?;

        Ok(Self {
            cluster: ClusterClient::with_interceptor(channel.clone(), auth.clone()),
            disk: DiskClient::with_interceptor(channel.clone(), auth.clone()),
            inside: InsideClient::with_interceptor(channel.clone(), auth.clone()),
            machine: MachineClient::with_interceptor(channel.clone(), auth.clone()),
            network: NetworkClient::with_interceptor(channel.clone(), auth.clone()),
            point: PointClient::with_interceptor(channel, auth),
        })
    }

    pub async fn cluster_version(&self) -> Result<VersionAnswer> {
        let mut c = self.cluster.clone();
        Ok(c.version(VersionRequest {}).await?.into_inner())
    }

    pub async fn cluster_totals(&self) -> Result<Totals> {
        let mut c = self.cluster.clone();
        Ok(c.totals(TotalsRequest {}).await?.into_inner())
    }

    pub async fn cluster_nodes(&self) -> Result<NodesAnswer> {
        let mut c = self.cluster.clone();
        Ok(c.nodes(NodesRequest {}).await?.into_inner())
    }

    pub async fn create_network(&self, name: &str, labels: &[(&str, &str)]) -> Result<Network> {
        let mut c = self.network.clone();
        let resp = c
            .create(NetCreateRequest {
                described: described(name, labels),
                range: None,
                extern_: None,
            })
            .await
            .with_context(|| format!("create network {name}"))?
            .into_inner();
        Ok(resp)
    }

    pub async fn remove_network(&self, id: &str) -> Result<()> {
        let mut c = self.network.clone();
        match c
            .remove(NetRemoveRequest {
                network: id.to_owned(),
            })
            .await
        {
            Ok(_) => Ok(()),
            Err(s) if s.code() == tonic::Code::NotFound => Ok(()),
            Err(s) => Err(anyhow!("remove network {id}: {s}")),
        }
    }

    pub async fn list_networks(&self) -> Result<Vec<Network>> {
        let mut c = self.network.clone();
        Ok(c.list(NetListRequest { matching: None })
            .await?
            .into_inner()
            .networks)
    }

    pub async fn disk_from_image(
        &self,
        image: &str,
        name: &str,
        labels: &[(&str, &str)],
    ) -> Result<Disk> {
        let mut c = self.disk.clone();
        let d = c
            .from_image(FromImageRequest {
                image: image.to_owned(),
                credentials: None,
                credential: None,
                described: described(name, labels),
                architecture: None,
            })
            .await
            .with_context(|| format!("create disk from image {image}"))?
            .into_inner();
        Ok(d)
    }

    pub async fn disk_create(
        &self,
        size_bytes: u64,
        name: &str,
        labels: &[(&str, &str)],
    ) -> Result<Disk> {
        let mut c = self.disk.clone();
        let d = c
            .create(DiskCreateRequest {
                size: size_bytes,
                described: described(name, labels),
            })
            .await
            .with_context(|| format!("create empty disk {name} ({size_bytes} bytes)"))?
            .into_inner();
        Ok(d)
    }

    pub async fn disk_copy(
        &self,
        src_disk_id: &str,
        name: &str,
        labels: &[(&str, &str)],
    ) -> Result<Disk> {
        let mut c = self.disk.clone();
        let d = c
            .copy(CopyRequest {
                disk: src_disk_id.to_owned(),
                described: described(name, labels),
            })
            .await
            .with_context(|| format!("copy disk {src_disk_id} -> {name}"))?
            .into_inner();
        Ok(d)
    }

    pub async fn disk_ready(&self, disk_id: &str) -> Result<Disk> {
        let mut c = self.disk.clone();
        let d = c
            .ready(DiskReadyRequest {
                disk: disk_id.to_owned(),
            })
            .await
            .with_context(|| format!("wait disk ready {disk_id}"))?
            .into_inner();
        if let Some(why) = &d.failed {
            bail!("disk {disk_id} failed: {why}");
        }
        if let Some(why) = &d.doubtful {
            bail!("disk {disk_id} is doubtful: {why}");
        }
        Ok(d)
    }

    pub async fn disk_remove(&self, disk_id: &str) -> Result<()> {
        disk_remove_with_config(self, disk_id, DISK_REMOVE_RETRY).await
    }

    pub async fn list_disks(&self) -> Result<Vec<Disk>> {
        let mut c = self.disk.clone();
        Ok(c.list(DiskListReq {
            frozen: None,
            unused: None,
            matching: None,
        })
        .await?
        .into_inner()
        .disks)
    }

    pub async fn create_pg_source_machine(&self, spec: PgSourceSpec) -> Result<Placed> {
        let mut env = HashMap::new();
        env.insert(
            "POSTGRES_PASSWORD".to_owned(),
            EnvValue {
                env_value: Some(env_value::EnvValue::Value(spec.password)),
            },
        );
        env.insert(
            "POSTGRES_DB".to_owned(),
            EnvValue {
                env_value: Some(env_value::EnvValue::Value(spec.database)),
            },
        );
        env.insert(
            "PGDATA".to_owned(),
            EnvValue {
                env_value: Some(env_value::EnvValue::Value(
                    "/var/lib/postgresql/data/pgdata".to_owned(),
                )),
            },
        );

        let args = vec![
            "postgres".to_owned(),
            "-c".to_owned(),
            format!("shared_buffers={}", spec.shared_buffers),
            "-c".to_owned(),
            "listen_addresses=127.0.0.1".to_owned(),
            "-c".to_owned(),
            "checkpoint_timeout=15min".to_owned(),
            "-c".to_owned(),
            "max_wal_size=2GB".to_owned(),
            "-c".to_owned(),
            "log_checkpoints=on".to_owned(),
        ];

        let mut services = Vec::new();
        if !spec.guest_service_name.is_empty() {
            services.push(UsesService {
                service: spec.guest_service_name,
                config: Some(spec.guest_service_config_json),
            });
        }

        let label_map: HashMap<String, String> = spec.labels.into_iter().collect();

        let req = MachineCreateRequest {
            start: Some(Start {
                from: Some(start::From::Oci(Box::new(FromOci {
                    disk: spec.boot_disk_id,
                    size: Some(Size {
                        cpus: spec.cpus,
                        memory: spec.memory_bytes,
                        most: None,
                    }),
                    inside: Some(Inside {
                        run: Some(Run {
                            command: Vec::new(),
                            args,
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
                        services,
                    }),
                    interrupt_controller: None,
                }))),
            }),
            described: Some(Described {
                name: Some(spec.name.clone()),
                labels: if label_map.is_empty() {
                    None
                } else {
                    Some(Labels { labels: label_map })
                },
                tags: None,
            }),
            devices: vec![
                Device {
                    kind: Some(device::Kind::Block(BlockDevice {
                        name: "pgdata".to_owned(),
                        disk: spec.data_disk_id,
                        mount_at: Some("/var/lib/postgresql/data".to_owned()),
                    })),
                },
                Device {
                    kind: Some(device::Kind::Net(NetDevice {
                        name: "eth0".to_owned(),
                        network: spec.network_id,
                        address: None,
                        egress: Some(Egress {
                            egress: Some(egress::Egress::Everything(false)),
                        }),
                        names: Vec::new(),
                        scope: None,
                    })),
                },
            ],
            on: None,
        };

        let mut c = self.machine.clone();
        Ok(c.create(req)
            .await
            .with_context(|| format!("create PostgreSQL source machine {}", spec.name))?
            .into_inner())
    }

    pub async fn create_machine_from_point(
        &self,
        name: &str,
        point_id: &str,
        boot_disk_copy_id: &str,
        data_disk_copy_id: &str,
        network_id: &str,
        labels: &[(&str, &str)],
    ) -> Result<Placed> {
        self.create_machine_from_point_on(
            name,
            point_id,
            boot_disk_copy_id,
            data_disk_copy_id,
            network_id,
            labels,
            None,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn create_machine_from_point_on(
        &self,
        name: &str,
        point_id: &str,
        boot_disk_copy_id: &str,
        data_disk_copy_id: &str,
        network_id: &str,
        labels: &[(&str, &str)],
        worker: Option<&str>,
    ) -> Result<Placed> {
        let req = MachineCreateRequest {
            start: Some(Start {
                from: Some(start::From::Point(FromPoint {
                    point: point_id.to_owned(),
                    disk: boot_disk_copy_id.to_owned(),
                })),
            }),
            described: described(name, labels),
            devices: vec![
                Device {
                    kind: Some(device::Kind::Block(BlockDevice {
                        name: "pgdata".to_owned(),
                        disk: data_disk_copy_id.to_owned(),
                        mount_at: Some("/var/lib/postgresql/data".to_owned()),
                    })),
                },
                Device {
                    kind: Some(device::Kind::Net(NetDevice {
                        name: "eth0".to_owned(),
                        network: network_id.to_owned(),
                        address: None,
                        egress: Some(Egress {
                            egress: Some(egress::Egress::Everything(false)),
                        }),
                        names: Vec::new(),
                        scope: None,
                    })),
                },
            ],
            on: worker.map(str::to_owned),
        };

        let mut c = self.machine.clone();
        Ok(c.create(req)
            .await
            .with_context(|| format!("create forked machine {name} from point {point_id}"))?
            .into_inner())
    }

    pub async fn machine_get(&self, machine_id: &str) -> Result<Placed> {
        let mut c = self.machine.clone();
        Ok(c.get(MachineGetRequest {
            machine: machine_id.to_owned(),
        })
        .await
        .with_context(|| format!("get machine {machine_id}"))?
        .into_inner())
    }

    pub async fn list_machines(&self) -> Result<Vec<Placed>> {
        let mut c = self.machine.clone();
        Ok(c.list(MachineListRequest {
            on: None,
            phase: None,
            kind: None,
            network: None,
            disk: None,
            matching: None,
        })
        .await?
        .into_inner()
        .machines)
    }

    pub async fn machine_stop(&self, machine_id: &str, force: bool) -> Result<()> {
        match tokio::time::timeout(
            STOP_REMOVE_RPC_TIMEOUT,
            self.stop_machine(machine_id, force, STOP_REMOVE_RPC_TIMEOUT),
        )
        .await
        {
            Ok(Ok(())) => Ok(()),
            Ok(Err(s))
                if s.code() == tonic::Code::NotFound
                    || s.code() == tonic::Code::FailedPrecondition =>
            {
                Ok(())
            }
            Ok(Err(s)) => Err(anyhow!("stop machine {machine_id}: {}", format_status(&s))),
            Err(_) => Err(anyhow!(
                "timed out after {}s stopping machine {machine_id}",
                STOP_REMOVE_RPC_TIMEOUT.as_secs()
            )),
        }
    }

    pub async fn machine_wait_phase(
        &self,
        machine_id: &str,
        target: Phase,
        limit: Duration,
    ) -> Result<Placed> {
        let started = Instant::now();
        let deadline = started + limit;
        let mut last_placed: Option<Placed> = None;
        let mut last_err: Option<String> = None;
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                let state = last_placed
                    .as_ref()
                    .map_or_else(|| "state=unknown".to_owned(), format_placed_summary);
                let err_detail = last_err
                    .as_deref()
                    .map_or_else(String::new, |e| format!(", last_error={e}"));
                bail!(
                    "timed out after {:.1}s waiting for machine {machine_id} to reach {target:?} ({state}{err_detail})",
                    started.elapsed().as_secs_f64()
                );
            }
            let rpc_timeout = remaining.min(WAIT_PHASE_RPC_TIMEOUT);
            let m =
                match tokio::time::timeout(rpc_timeout, self.get_machine(machine_id, rpc_timeout))
                    .await
                {
                    Ok(Ok(m)) => m,
                    Ok(Err(s)) if s.code() == tonic::Code::DeadlineExceeded => {
                        last_err = Some(format_status(&s));
                        let wait = Duration::from_millis(50)
                            .min(deadline.saturating_duration_since(Instant::now()));
                        if !wait.is_zero() {
                            tokio::time::sleep(wait).await;
                        }
                        continue;
                    }
                    Ok(Err(s)) => {
                        return Err(anyhow!("get machine {machine_id}: {}", format_status(&s)));
                    }
                    Err(_) => {
                        last_err =
                            Some(format!("RPC timed out after {}ms", rpc_timeout.as_millis()));
                        let wait = Duration::from_millis(50)
                            .min(deadline.saturating_duration_since(Instant::now()));
                        if !wait.is_zero() {
                            tokio::time::sleep(wait).await;
                        }
                        continue;
                    }
                };
            if m.phase() == target {
                return Ok(m);
            }
            if let Some(off) = &m.called_off {
                bail!(
                    "machine {machine_id} called off ({:?}): {}",
                    off.doing(),
                    off.why
                );
            }
            last_placed = Some(m);
            let wait =
                Duration::from_millis(50).min(deadline.saturating_duration_since(Instant::now()));
            if wait.is_zero() {
                let state = last_placed
                    .as_ref()
                    .map_or_else(|| "state=unknown".to_owned(), format_placed_summary);
                bail!(
                    "timed out after {:.1}s waiting for machine {machine_id} to reach {target:?} ({state})",
                    started.elapsed().as_secs_f64()
                );
            }
            tokio::time::sleep(wait).await;
        }
    }

    pub async fn machine_remove(&self, machine_id: &str) -> Result<()> {
        match tokio::time::timeout(
            STOP_REMOVE_RPC_TIMEOUT,
            self.remove_machine(machine_id, STOP_REMOVE_RPC_TIMEOUT),
        )
        .await
        {
            Ok(Ok(())) => Ok(()),
            Ok(Err(s)) if s.code() == tonic::Code::NotFound => Ok(()),
            Ok(Err(s)) => Err(anyhow!(
                "remove machine {machine_id}: {}",
                format_status(&s)
            )),
            Err(_) => Err(anyhow!(
                "timed out after {}s removing machine {machine_id}",
                STOP_REMOVE_RPC_TIMEOUT.as_secs()
            )),
        }
    }

    pub async fn stop_and_remove_machine(&self, machine_id: &str) -> Result<()> {
        stop_and_remove_machine_with_config(self, machine_id, STOP_REMOVE_RETRY).await
    }

    pub async fn machine_capture(
        &self,
        machine_id: &str,
        name: &str,
        labels: &[(&str, &str)],
    ) -> Result<Point> {
        let mut c = self.machine.clone();
        Ok(c.capture(CaptureRequest {
            machine: machine_id.to_owned(),
            described: described(name, labels),
        })
        .await
        .with_context(|| format!("capture point {name} of machine {machine_id}"))?
        .into_inner())
    }

    pub async fn point_ready(&self, point_id: &str) -> Result<Point> {
        let mut c = self.point.clone();
        let p = c
            .ready(PointReadyRequest {
                point: point_id.to_owned(),
            })
            .await
            .with_context(|| format!("wait point ready {point_id}"))?
            .into_inner();
        if let Some(why) = &p.failed {
            bail!("point {point_id} failed: {why}");
        }
        if let Some(why) = &p.doubtful {
            bail!("point {point_id} is doubtful: {why}");
        }
        Ok(p)
    }

    pub async fn point_get(&self, point_id: &str) -> Result<Point> {
        let mut c = self.point.clone();
        Ok(c.get(PointGetRequest {
            point: point_id.to_owned(),
        })
        .await?
        .into_inner())
    }

    pub async fn point_pin(&self, point_id: &str) -> Result<Point> {
        let mut c = self.point.clone();
        Ok(c.pin(PinRequest {
            point: point_id.to_owned(),
            on: Vec::new(),
        })
        .await
        .with_context(|| format!("pin point {point_id}"))?
        .into_inner())
    }

    pub async fn point_unpin(&self, point_id: &str) -> Result<()> {
        let mut c = self.point.clone();
        match c
            .unpin(UnpinRequest {
                point: point_id.to_owned(),
            })
            .await
        {
            Ok(_) => Ok(()),
            Err(s)
                if s.code() == tonic::Code::NotFound
                    || s.code() == tonic::Code::FailedPrecondition =>
            {
                Ok(())
            }
            Err(s) => Err(anyhow!("unpin point {point_id}: {s}")),
        }
    }

    pub async fn point_remove(&self, point_id: &str) -> Result<()> {
        let _ = self.point_unpin(point_id).await;
        let mut c = self.point.clone();
        match c
            .remove(PointRemoveRequest {
                point: point_id.to_owned(),
            })
            .await
        {
            Ok(_) => Ok(()),
            Err(s) if s.code() == tonic::Code::NotFound => Ok(()),
            Err(s) => Err(anyhow!("remove point {point_id}: {s}")),
        }
    }

    pub async fn list_points(&self) -> Result<Vec<Point>> {
        let mut c = self.point.clone();
        Ok(c.list(PointListRequest {
            of: None,
            matching: None,
        })
        .await?
        .into_inner()
        .points)
    }

    pub async fn machine_hibernate(&self, machine_id: &str) -> Result<()> {
        let mut c = self.machine.clone();
        c.hibernate(HibernateRequest {
            machine: machine_id.to_owned(),
        })
        .await
        .with_context(|| format!("hibernate machine {machine_id}"))?;
        Ok(())
    }

    pub async fn machine_wake(&self, machine_id: &str) -> Result<()> {
        let mut c = self.machine.clone();
        c.wake(WakeRequest {
            machine: machine_id.to_owned(),
        })
        .await
        .with_context(|| format!("wake machine {machine_id}"))?;
        Ok(())
    }

    pub async fn inside_exec(
        &self,
        machine_id: &str,
        command: Vec<String>,
        env: HashMap<String, String>,
        timeout_secs: Option<u64>,
    ) -> Result<ExecOutput> {
        let mut c = self.inside.clone();
        let start = ExecRequest {
            request: Some(exec_request::Request::Start(ExecStart {
                machine: machine_id.to_owned(),
                exec: Some(Exec {
                    command,
                    cwd: None,
                    env,
                    user: None,
                    terminal: None,
                    timeout: timeout_secs,
                    r#as: None,
                    keep: None,
                }),
            })),
        };
        let mut stream = c
            .exec(tokio_stream::iter([start]))
            .await
            .with_context(|| format!("inside.exec on {machine_id}"))?
            .into_inner();
        let mut stdout = Vec::new();
        let mut stderr = Vec::new();
        let mut exit_code = 0;
        while let Some(msg) = stream.message().await? {
            match msg.written {
                Some(written::Written::Output(b)) => stdout.extend(b),
                Some(written::Written::Errors(b)) => stderr.extend(b),
                Some(written::Written::Exited(ex)) => match ex.exited {
                    Some(warmbranch_proto::virtax::control::inside::exited::Exited::Code(code)) => {
                        exit_code = code;
                    }
                    Some(warmbranch_proto::virtax::control::inside::exited::Exited::Signal(_)) => {
                        exit_code = 128;
                    }
                    None => {}
                },
                Some(written::Written::Taken(_)) | None => {}
            }
        }
        Ok(ExecOutput {
            exit_code,
            stdout: String::from_utf8_lossy(&stdout).into_owned(),
            stderr: String::from_utf8_lossy(&stderr).into_owned(),
        })
    }

    pub async fn inside_call<Req: Message, Resp: Message + Default>(
        &self,
        machine_id: &str,
        service: &str,
        method: &str,
        request: &Req,
    ) -> Result<Resp> {
        let mut c = self.inside.clone();
        let start = CallRequest {
            request: Some(call_request::Request::Start(CallStart {
                machine: machine_id.to_owned(),
                service: service.to_owned(),
                method: method.to_owned(),
            })),
        };
        let chunk = CallRequest {
            request: Some(call_request::Request::Chunk(Chunk {
                bytes: request.encode_to_vec(),
            })),
        };
        let mut stream = c
            .call(tokio_stream::iter([start, chunk]))
            .await
            .with_context(|| format!("inside.call {service}{method} on {machine_id}"))?
            .into_inner();
        let mut buf = Vec::new();
        while let Some(piece) = stream.message().await? {
            buf.extend(piece.bytes);
        }
        Resp::decode(buf.as_slice())
            .with_context(|| format!("decode reply from {service}{method} on {machine_id}"))
    }

    pub async fn inside_tunnel(
        &self,
        machine_id: &str,
        port: u16,
        stream: TcpStream,
    ) -> Result<()> {
        let _ = stream.set_nodelay(true);
        let (mut reader, mut writer) = stream.into_split();
        let (tx, rx) = mpsc::channel::<TunnelRequest>(32);
        tx.send(TunnelRequest {
            request: Some(tunnel_request::Request::Start(TunnelStart {
                machine: machine_id.to_owned(),
                to: Some(tunnel_start::To::Port(Port {
                    port: u32::from(port),
                    address: None,
                })),
            })),
        })
        .await
        .map_err(|_| anyhow!("tunnel start channel closed"))?;

        let mut c = self.inside.clone();
        let mut answers = c
            .tunnel(ReceiverStream::new(rx))
            .await
            .with_context(|| format!("inside.tunnel {machine_id}:{port}"))?
            .into_inner();

        let up = async move {
            let mut buf = vec![0u8; TUNNEL_CHUNK];
            loop {
                match reader.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        let req = TunnelRequest {
                            request: Some(tunnel_request::Request::Chunk(Chunk {
                                bytes: buf[..n].to_vec(),
                            })),
                        };
                        if tx.send(req).await.is_err() {
                            break;
                        }
                    }
                }
            }
        };

        let down = async move {
            while let Some(chunk) = answers.message().await? {
                if writer.write_all(&chunk.bytes).await.is_err() {
                    break;
                }
            }
            let _ = writer.shutdown().await;
            Ok::<(), anyhow::Error>(())
        };

        let ((), down_res) = tokio::join!(up, down);
        down_res
    }

    pub async fn watch_events(&self, after: Option<u64>) -> Result<tonic::Streaming<Event>> {
        let mut c = self.cluster.clone();
        Ok(c.events(EventsRequest {
            after,
            follow: Some(true),
            machine: None,
            node: None,
        })
        .await?
        .into_inner())
    }
}

impl CleanupRpc for VirtaxClient {
    async fn get_machine(
        &self,
        machine_id: &str,
        timeout: Duration,
    ) -> std::result::Result<Placed, Status> {
        let mut c = self.machine.clone();
        let mut req = Request::new(MachineGetRequest {
            machine: machine_id.to_owned(),
        });
        req.set_timeout(timeout);
        c.get(req).await.map(tonic::Response::into_inner)
    }

    async fn stop_machine(
        &self,
        machine_id: &str,
        force: bool,
        timeout: Duration,
    ) -> std::result::Result<(), Status> {
        let mut c = self.machine.clone();
        let mut req = Request::new(StopRequest {
            machine: machine_id.to_owned(),
            force: Some(force),
            grace: if force { None } else { Some(5) },
        });
        req.set_timeout(timeout);
        c.stop(req).await.map(|_| ())
    }

    async fn remove_machine(
        &self,
        machine_id: &str,
        timeout: Duration,
    ) -> std::result::Result<(), Status> {
        let mut c = self.machine.clone();
        let mut req = Request::new(MachineRemoveRequest {
            machine: machine_id.to_owned(),
        });
        req.set_timeout(timeout);
        c.remove(req).await.map(|_| ())
    }

    async fn remove_disk(
        &self,
        disk_id: &str,
        timeout: Duration,
    ) -> std::result::Result<(), Status> {
        let mut c = self.disk.clone();
        let mut req = Request::new(DiskRemoveRequest {
            disk: disk_id.to_owned(),
        });
        req.set_timeout(timeout);
        c.remove(req).await.map(|_| ())
    }
}

pub fn extract_point_disks(point: &Point) -> Result<(String, String)> {
    let mut boot_disk = None;
    let mut data_disk = None;
    for d in &point.disks {
        if d.name == "pgdata" {
            data_disk = Some(d.disk.clone());
        } else if boot_disk.is_none() {
            boot_disk = Some(d.disk.clone());
        }
    }
    let boot = boot_disk.ok_or_else(|| anyhow!("point {} has no boot disk", point.id))?;
    let data = data_disk.ok_or_else(|| anyhow!("point {} has no pgdata block disk", point.id))?;
    Ok((boot, data))
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::Mutex;

    use bytes::Bytes;
    use warmbranch_proto::virtax::cluster::{Arriving, Doing, LastCalledOff};
    use warmbranch_proto::virtax::machine::PointDisk;

    use super::*;

    enum MockStep<T> {
        Once(std::result::Result<T, Status>),
        Repeat(fn() -> std::result::Result<T, Status>),
        Pending,
    }

    #[derive(Default)]
    struct MockCleanupRpc {
        get_steps: Mutex<VecDeque<MockStep<Placed>>>,
        stop_steps: Mutex<VecDeque<MockStep<()>>>,
        remove_steps: Mutex<VecDeque<MockStep<()>>>,
        disk_remove_steps: Mutex<VecDeque<MockStep<()>>>,
        get_calls: Mutex<Vec<String>>,
        stop_calls: Mutex<Vec<(String, bool)>>,
        remove_calls: Mutex<Vec<String>>,
        disk_remove_calls: Mutex<Vec<String>>,
    }

    fn pop_step<T>(queue: &Mutex<VecDeque<MockStep<T>>>, label: &str) -> MockStep<T> {
        let mut q = queue.lock().expect("mock queue mutex poisoned");
        match q.front() {
            Some(MockStep::Pending) => MockStep::Pending,
            Some(MockStep::Repeat(f)) => MockStep::Repeat(*f),
            Some(MockStep::Once(_)) => q.pop_front().expect("checked front"),
            None => panic!("unexpected {label} call"),
        }
    }

    impl CleanupRpc for MockCleanupRpc {
        async fn get_machine(
            &self,
            machine_id: &str,
            _timeout: Duration,
        ) -> std::result::Result<Placed, Status> {
            self.get_calls
                .lock()
                .expect("get_calls poisoned")
                .push(machine_id.to_owned());
            match pop_step(&self.get_steps, "get_machine") {
                MockStep::Once(res) => res,
                MockStep::Repeat(f) => f(),
                MockStep::Pending => std::future::pending().await,
            }
        }

        async fn stop_machine(
            &self,
            machine_id: &str,
            force: bool,
            _timeout: Duration,
        ) -> std::result::Result<(), Status> {
            self.stop_calls
                .lock()
                .expect("stop_calls poisoned")
                .push((machine_id.to_owned(), force));
            match pop_step(&self.stop_steps, "stop_machine") {
                MockStep::Once(res) => res,
                MockStep::Repeat(f) => f(),
                MockStep::Pending => std::future::pending().await,
            }
        }

        async fn remove_machine(
            &self,
            machine_id: &str,
            _timeout: Duration,
        ) -> std::result::Result<(), Status> {
            self.remove_calls
                .lock()
                .expect("remove_calls poisoned")
                .push(machine_id.to_owned());
            match pop_step(&self.remove_steps, "remove_machine") {
                MockStep::Once(res) => res,
                MockStep::Repeat(f) => f(),
                MockStep::Pending => std::future::pending().await,
            }
        }

        async fn remove_disk(
            &self,
            disk_id: &str,
            _timeout: Duration,
        ) -> std::result::Result<(), Status> {
            self.disk_remove_calls
                .lock()
                .expect("disk_remove_calls poisoned")
                .push(disk_id.to_owned());
            match pop_step(&self.disk_remove_steps, "remove_disk") {
                MockStep::Once(res) => res,
                MockStep::Repeat(f) => f(),
                MockStep::Pending => std::future::pending().await,
            }
        }
    }

    fn placed_state(phase: Phase, wanted: Phase) -> Placed {
        Placed {
            id: "mch_fork".to_owned(),
            phase: phase as i32,
            wanted: wanted as i32,
            ..Default::default()
        }
    }

    fn fast_retry_cfg() -> CleanupRetryConfig {
        CleanupRetryConfig {
            overall_timeout: Duration::from_millis(80),
            per_rpc_timeout: Duration::from_millis(25),
            initial_poll: Duration::from_millis(1),
            max_poll: Duration::from_millis(4),
        }
    }

    #[test]
    fn normalizes_virtax_api_uri() {
        assert_eq!(normalize_api_uri("127.0.0.1"), "http://127.0.0.1:7400");
        assert_eq!(normalize_api_uri("127.0.0.1:7400"), "http://127.0.0.1:7400");
        assert_eq!(
            normalize_api_uri("https://api.example.com:7400/"),
            "https://api.example.com:7400"
        );
    }

    #[test]
    fn extracts_boot_and_pgdata_from_point() {
        let p = Point {
            id: "pnt_1".to_owned(),
            disks: vec![
                PointDisk {
                    name: "boot".to_owned(),
                    disk: "dsk_boot".to_owned(),
                },
                PointDisk {
                    name: "pgdata".to_owned(),
                    disk: "dsk_data".to_owned(),
                },
            ],
            ..Default::default()
        };
        assert_eq!(
            extract_point_disks(&p).unwrap(),
            ("dsk_boot".to_owned(), "dsk_data".to_owned())
        );
    }

    #[test]
    fn classifies_machine_removal_readiness_from_actual_and_desired_state() {
        assert_eq!(
            classify_machine_for_removal(&placed_state(Phase::Stopped, Phase::Stopped)),
            MachineRemoveState::ReadyToRemove
        );
        assert_eq!(
            classify_machine_for_removal(&placed_state(Phase::Hibernated, Phase::Hibernated)),
            MachineRemoveState::ReadyToRemove
        );
        assert_eq!(
            classify_machine_for_removal(&placed_state(Phase::Stopped, Phase::Running)),
            MachineRemoveState::NeedsStop
        );
        assert_eq!(
            classify_machine_for_removal(&placed_state(Phase::Hibernated, Phase::Running)),
            MachineRemoveState::NeedsStop
        );
        assert_eq!(
            classify_machine_for_removal(&placed_state(Phase::Running, Phase::Running)),
            MachineRemoveState::NeedsStop
        );
        assert_eq!(
            classify_machine_for_removal(&placed_state(Phase::Paused, Phase::Paused)),
            MachineRemoveState::NeedsStop
        );
        assert_eq!(
            classify_machine_for_removal(&placed_state(Phase::Running, Phase::Stopped)),
            MachineRemoveState::WaitingToSettle
        );

        let mut gentle = placed_state(Phase::Running, Phase::Stopped);
        gentle.gently = Some(5);
        assert_eq!(
            classify_machine_for_removal(&gentle),
            MachineRemoveState::NeedsStop
        );

        let mut moving = placed_state(Phase::Stopped, Phase::Stopped);
        moving.moving = Some("worker-2".to_owned());
        assert_eq!(
            classify_machine_for_removal(&moving),
            MachineRemoveState::WaitingToSettle
        );

        let mut arriving = placed_state(Phase::Stopped, Phase::Stopped);
        arriving.arriving = Some(Arriving {
            from: "worker-1".to_owned(),
        });
        assert_eq!(
            classify_machine_for_removal(&arriving),
            MachineRemoveState::WaitingToSettle
        );
    }

    #[tokio::test]
    async fn stop_and_remove_stops_when_stopped_but_wanted_running() {
        let mock = MockCleanupRpc::default();
        mock.get_steps.lock().unwrap().extend([
            MockStep::Once(Ok(placed_state(Phase::Stopped, Phase::Running))),
            MockStep::Once(Ok(placed_state(Phase::Stopped, Phase::Stopped))),
        ]);
        mock.stop_steps
            .lock()
            .unwrap()
            .push_back(MockStep::Once(Ok(())));
        mock.remove_steps
            .lock()
            .unwrap()
            .push_back(MockStep::Once(Ok(())));

        stop_and_remove_machine_with_config(&mock, "mch_fork", fast_retry_cfg())
            .await
            .unwrap();

        assert_eq!(mock.get_calls.lock().unwrap().len(), 2);
        assert_eq!(
            *mock.stop_calls.lock().unwrap(),
            vec![("mch_fork".to_owned(), true)]
        );
        assert_eq!(
            *mock.remove_calls.lock().unwrap(),
            vec!["mch_fork".to_owned()]
        );
    }

    #[tokio::test]
    async fn stop_and_remove_reevaluates_on_remove_race_and_ignores_called_off() {
        let mock = MockCleanupRpc::default();
        let mut stopped_with_called_off = placed_state(Phase::Stopped, Phase::Stopped);
        stopped_with_called_off.called_off = Some(LastCalledOff {
            doing: Doing::Start as i32,
            why: "start cancelled during stop".to_owned(),
            ..Default::default()
        });

        mock.get_steps.lock().unwrap().extend([
            MockStep::Once(Ok(placed_state(Phase::Stopped, Phase::Stopped))),
            MockStep::Once(Ok(placed_state(Phase::Running, Phase::Running))),
            MockStep::Once(Ok(placed_state(Phase::Running, Phase::Stopped))),
            MockStep::Once(Ok(stopped_with_called_off)),
        ]);
        mock.stop_steps
            .lock()
            .unwrap()
            .push_back(MockStep::Once(Ok(())));
        mock.remove_steps.lock().unwrap().extend([
            MockStep::Once(Err(Status::failed_precondition(
                "wrong phase: machine started",
            ))),
            MockStep::Once(Ok(())),
        ]);

        stop_and_remove_machine_with_config(&mock, "mch_race", fast_retry_cfg())
            .await
            .unwrap();

        assert_eq!(mock.get_calls.lock().unwrap().len(), 4);
        assert_eq!(
            *mock.stop_calls.lock().unwrap(),
            vec![("mch_race".to_owned(), true)]
        );
        assert_eq!(mock.remove_calls.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn stop_and_remove_retries_transient_stop_precondition_race() {
        let mock = MockCleanupRpc::default();
        mock.get_steps.lock().unwrap().extend([
            MockStep::Once(Ok(placed_state(Phase::Stopped, Phase::Running))),
            MockStep::Once(Ok(placed_state(Phase::Running, Phase::Running))),
            MockStep::Once(Ok(placed_state(Phase::Stopped, Phase::Stopped))),
        ]);
        mock.stop_steps.lock().unwrap().extend([
            MockStep::Once(Err(Status::failed_precondition("transient startup race"))),
            MockStep::Once(Ok(())),
        ]);
        mock.remove_steps
            .lock()
            .unwrap()
            .push_back(MockStep::Once(Ok(())));

        stop_and_remove_machine_with_config(&mock, "mch_start_race", fast_retry_cfg())
            .await
            .unwrap();

        assert_eq!(mock.stop_calls.lock().unwrap().len(), 2);
        assert_eq!(mock.remove_calls.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn handles_not_found_safely_at_every_stage() {
        // NotFound on Get
        let mock = MockCleanupRpc::default();
        mock.get_steps
            .lock()
            .unwrap()
            .push_back(MockStep::Once(Err(Status::not_found("gone"))));
        stop_and_remove_machine_with_config(&mock, "mch_1", fast_retry_cfg())
            .await
            .unwrap();
        assert!(mock.stop_calls.lock().unwrap().is_empty());
        assert!(mock.remove_calls.lock().unwrap().is_empty());

        // NotFound on Stop
        let mock = MockCleanupRpc::default();
        mock.get_steps
            .lock()
            .unwrap()
            .push_back(MockStep::Once(Ok(placed_state(
                Phase::Stopped,
                Phase::Running,
            ))));
        mock.stop_steps
            .lock()
            .unwrap()
            .push_back(MockStep::Once(Err(Status::not_found("gone during stop"))));
        stop_and_remove_machine_with_config(&mock, "mch_2", fast_retry_cfg())
            .await
            .unwrap();
        assert!(mock.remove_calls.lock().unwrap().is_empty());

        // NotFound on Machine Remove
        let mock = MockCleanupRpc::default();
        mock.get_steps
            .lock()
            .unwrap()
            .push_back(MockStep::Once(Ok(placed_state(
                Phase::Hibernated,
                Phase::Hibernated,
            ))));
        mock.remove_steps
            .lock()
            .unwrap()
            .push_back(MockStep::Once(Err(Status::not_found("already removed"))));
        stop_and_remove_machine_with_config(&mock, "mch_3", fast_retry_cfg())
            .await
            .unwrap();
        assert!(mock.stop_calls.lock().unwrap().is_empty());

        // NotFound on Disk Remove
        let mock = MockCleanupRpc::default();
        mock.disk_remove_steps
            .lock()
            .unwrap()
            .push_back(MockStep::Once(Err(Status::not_found("no such disk"))));
        disk_remove_with_config(&mock, "dsk_gone", fast_retry_cfg())
            .await
            .unwrap();
        assert_eq!(mock.disk_remove_calls.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn disk_remove_tolerates_lagging_release_until_cleared_or_gone() {
        let mock = MockCleanupRpc::default();
        mock.disk_remove_steps.lock().unwrap().extend([
            MockStep::Once(Err(Status::with_details(
                tonic::Code::FailedPrecondition,
                "worker w1 still holds volume",
                Bytes::from_static(b"type.googleapis.com/virtax.machine.DiskNotLetGo"),
            ))),
            MockStep::Once(Err(Status::failed_precondition("disk still in use"))),
            MockStep::Once(Err(Status::aborted("concurrent volume drop"))),
            MockStep::Once(Err(Status::unavailable("worker w1 has not let go"))),
            MockStep::Once(Ok(())),
        ]);

        disk_remove_with_config(&mock, "dsk_lag", fast_retry_cfg())
            .await
            .unwrap();
        assert_eq!(mock.disk_remove_calls.lock().unwrap().len(), 5);

        // Lagging release followed by NotFound is also safe.
        let mock = MockCleanupRpc::default();
        mock.disk_remove_steps.lock().unwrap().extend([
            MockStep::Once(Err(Status::failed_precondition("disk not let go"))),
            MockStep::Once(Err(Status::not_found("already deleted"))),
        ]);
        disk_remove_with_config(&mock, "dsk_lag_nf", fast_retry_cfg())
            .await
            .unwrap();
        assert_eq!(mock.disk_remove_calls.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn propagates_real_failures_immediately_without_retrying() {
        // PermissionDenied on Get
        let mock = MockCleanupRpc::default();
        mock.get_steps
            .lock()
            .unwrap()
            .push_back(MockStep::Once(Err(Status::permission_denied("forbidden"))));
        let err = stop_and_remove_machine_with_config(&mock, "mch_perm", fast_retry_cfg())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("PermissionDenied"));
        assert_eq!(mock.get_calls.lock().unwrap().len(), 1);

        // Internal on Stop
        let mock = MockCleanupRpc::default();
        mock.get_steps
            .lock()
            .unwrap()
            .push_back(MockStep::Once(Ok(placed_state(
                Phase::Running,
                Phase::Running,
            ))));
        mock.stop_steps
            .lock()
            .unwrap()
            .push_back(MockStep::Once(Err(Status::internal("control plane bug"))));
        let err = stop_and_remove_machine_with_config(&mock, "mch_int", fast_retry_cfg())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("Internal"));
        assert_eq!(mock.stop_calls.lock().unwrap().len(), 1);

        // InvalidArgument on Remove
        let mock = MockCleanupRpc::default();
        mock.get_steps
            .lock()
            .unwrap()
            .push_back(MockStep::Once(Ok(placed_state(
                Phase::Stopped,
                Phase::Stopped,
            ))));
        mock.remove_steps
            .lock()
            .unwrap()
            .push_back(MockStep::Once(Err(Status::invalid_argument("bad id"))));
        let err = stop_and_remove_machine_with_config(&mock, "mch_bad", fast_retry_cfg())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("InvalidArgument"));
        assert_eq!(mock.remove_calls.lock().unwrap().len(), 1);

        // Permanent disk failures: PermissionDenied, DiskFrozen, DiskHeld, generic Unavailable
        for status in [
            Status::permission_denied("no access"),
            Status::with_details(
                tonic::Code::FailedPrecondition,
                "frozen backing disk",
                Bytes::from_static(b"type.googleapis.com/virtax.machine.DiskFrozen"),
            ),
            Status::with_details(
                tonic::Code::FailedPrecondition,
                "referenced by point",
                Bytes::from_static(b"type.googleapis.com/virtax.machine.DiskHeld"),
            ),
            Status::unavailable("transport error: connection refused"),
        ] {
            let mock = MockCleanupRpc::default();
            mock.disk_remove_steps
                .lock()
                .unwrap()
                .push_back(MockStep::Once(Err(status)));
            assert!(
                disk_remove_with_config(&mock, "dsk_perm", fast_retry_cfg())
                    .await
                    .is_err()
            );
            assert_eq!(mock.disk_remove_calls.lock().unwrap().len(), 1);
        }
    }

    #[tokio::test]
    async fn stop_and_remove_bounds_hung_rpc_and_reports_actionable_timeout() {
        // Unsettled state timeout includes actual/desired phases, waiting reason, and last error.
        let mock = MockCleanupRpc::default();
        mock.get_steps
            .lock()
            .unwrap()
            .push_back(MockStep::Repeat(|| {
                let mut m = placed_state(Phase::Stopped, Phase::Running);
                m.waiting = Some("worker-1 starting VM".to_owned());
                Ok(m)
            }));
        mock.stop_steps
            .lock()
            .unwrap()
            .push_back(MockStep::Repeat(|| {
                Err(Status::failed_precondition("wrong phase during start"))
            }));

        let cfg = CleanupRetryConfig {
            overall_timeout: Duration::from_millis(35),
            per_rpc_timeout: Duration::from_millis(15),
            initial_poll: Duration::from_millis(2),
            max_poll: Duration::from_millis(5),
        };
        let err = stop_and_remove_machine_with_config(&mock, "mch_stuck", cfg)
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("mch_stuck"), "err={err}");
        assert!(err.contains("phase=Stopped"), "err={err}");
        assert!(err.contains("wanted=Running"), "err={err}");
        assert!(err.contains("worker-1 starting VM"), "err={err}");
        assert!(err.contains("FailedPrecondition"), "err={err}");

        // Hung RPC is bounded by per_rpc_timeout and overall_timeout.
        let mock = MockCleanupRpc::default();
        mock.get_steps.lock().unwrap().push_back(MockStep::Pending);
        let t0 = Instant::now();
        let err = stop_and_remove_machine_with_config(&mock, "mch_hung", cfg)
            .await
            .unwrap_err()
            .to_string();
        assert!(t0.elapsed() < Duration::from_secs(1));
        assert!(err.contains("mch_hung"), "err={err}");
        assert!(err.contains("timed out"), "err={err}");
    }

    #[tokio::test]
    async fn disk_remove_bounds_hung_rpc_and_reports_actionable_timeout() {
        let cfg = CleanupRetryConfig {
            overall_timeout: Duration::from_millis(35),
            per_rpc_timeout: Duration::from_millis(15),
            initial_poll: Duration::from_millis(2),
            max_poll: Duration::from_millis(5),
        };

        // Persistent lagging disk release times out with disk id and last status.
        let mock = MockCleanupRpc::default();
        mock.disk_remove_steps
            .lock()
            .unwrap()
            .push_back(MockStep::Repeat(|| {
                Err(Status::failed_precondition("worker w1 has not let go"))
            }));
        let err = disk_remove_with_config(&mock, "dsk_stuck", cfg)
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("dsk_stuck"), "err={err}");
        assert!(err.contains("timed out"), "err={err}");
        assert!(err.contains("worker w1 has not let go"), "err={err}");

        // Hung disk remove RPC is bounded and returns actionable timeout error.
        let mock = MockCleanupRpc::default();
        mock.disk_remove_steps
            .lock()
            .unwrap()
            .push_back(MockStep::Pending);
        let t0 = Instant::now();
        let err = disk_remove_with_config(&mock, "dsk_hung", cfg)
            .await
            .unwrap_err()
            .to_string();
        assert!(t0.elapsed() < Duration::from_secs(1));
        assert!(err.contains("dsk_hung"), "err={err}");
        assert!(err.contains("timed out"), "err={err}");
    }
}
