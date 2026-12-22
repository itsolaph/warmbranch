use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde::Deserialize;
use tonic::{Request, Response, Status};
use tracing::{info, warn};
use warmbranch_proto::virtax::init::guest_server::Guest;
use warmbranch_proto::virtax::init::{
    ConfigureAnswer, ConfigureRequest, Hook, HookAnswer, HookRequest,
};
use warmbranch_proto::warmbranch::v1::agent_server::Agent;
use warmbranch_proto::warmbranch::v1::{
    InspectReply, InspectRequest, PrepareCaptureReply, PrepareCaptureRequest, VerifyBranchReply,
    VerifyBranchRequest,
};

use crate::pg::{
    PgConnConfig, inspect_pg, pg_isready, probe_writable, run_checkpoint,
    terminate_external_backends,
};
use crate::whoami::fetch_attested_machine_id;

pub const DEFAULT_HOST_SERVICE: &str = "http://169.254.169.253:8080";
const LIFECYCLE_FILE: &str = "/run/warmbranch/lifecycle.json";

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct GuestConfig {
    pub host_service_endpoint: Option<String>,
    pub pg_host: Option<String>,
    pub pg_port: Option<u16>,
    pub pg_user: Option<String>,
    pub pg_password: Option<String>,
    pub database: Option<String>,
    pub target_relation: Option<String>,
    pub branch_name: Option<String>,
}

#[derive(Debug)]
struct InnerState {
    machine_id: String,
    branch_name: String,
    state: String,
    cfg: GuestConfig,
    hooks_seen: Vec<String>,
}

impl Default for InnerState {
    fn default() -> Self {
        Self {
            machine_id: String::new(),
            branch_name: "main".to_owned(),
            state: "starting".to_owned(),
            cfg: GuestConfig::default(),
            hooks_seen: Vec::new(),
        }
    }
}

#[derive(Clone, Default)]
pub struct WarmBranchGuestService {
    inner: Arc<Mutex<InnerState>>,
}

impl WarmBranchGuestService {
    pub fn new() -> Self {
        Self::default()
    }

    fn pg_cfg(&self) -> (PgConnConfig, String, String, String) {
        let g = self.inner.lock().expect("guest mutex poisoned");
        let pg = PgConnConfig {
            host: g
                .cfg
                .pg_host
                .clone()
                .unwrap_or_else(|| "127.0.0.1".to_owned()),
            port: g.cfg.pg_port.unwrap_or(5432),
            user: g
                .cfg
                .pg_user
                .clone()
                .unwrap_or_else(|| "postgres".to_owned()),
            password: g
                .cfg
                .pg_password
                .clone()
                .unwrap_or_else(|| "warmbranch".to_owned()),
        };
        let db = g.cfg.database.clone().unwrap_or_else(|| "bench".to_owned());
        let rel = g
            .cfg
            .target_relation
            .clone()
            .unwrap_or_else(|| "pgbench_accounts".to_owned());
        let host_ep = g
            .cfg
            .host_service_endpoint
            .clone()
            .unwrap_or_else(|| DEFAULT_HOST_SERVICE.to_owned());
        (pg, db, rel, host_ep)
    }

    fn write_lifecycle_marker(&self, moment: &str, extra: serde_json::Value) {
        let (machine_id, branch_name, state, hooks) = {
            let g = self.inner.lock().expect("guest mutex poisoned");
            (
                g.machine_id.clone(),
                g.branch_name.clone(),
                g.state.clone(),
                g.hooks_seen.clone(),
            )
        };
        let path = Path::new(LIFECYCLE_FILE);
        if let Some(parent) = path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        let doc = serde_json::json!({
            "machine_id": machine_id,
            "branch_name": branch_name,
            "state": state,
            "last_moment": moment,
            "hooks_seen": hooks,
            "detail": extra,
        });
        let tmp = path.with_extension("json.tmp");
        if let Ok(bytes) = serde_json::to_vec_pretty(&doc)
            && std::fs::write(&tmp, bytes).is_ok()
        {
            let _ = std::fs::rename(&tmp, path);
        }
    }
}

#[tonic::async_trait]
impl Guest for WarmBranchGuestService {
    async fn configure(
        &self,
        request: Request<ConfigureRequest>,
    ) -> Result<Response<ConfigureAnswer>, Status> {
        let req = request.into_inner();
        let trimmed = req.config.trim();
        let parsed = if trimmed.is_empty() || trimmed == "null" {
            GuestConfig::default()
        } else {
            serde_json::from_str::<GuestConfig>(trimmed)
                .map_err(|e| Status::invalid_argument(format!("invalid warmbranch-guest JSON: {e}")))?
        };
        info!(
            machine = %req.machine,
            branch = ?parsed.branch_name,
            database = ?parsed.database,
            "configured warmbranch-guest"
        );
        {
            let mut g = self.inner.lock().expect("guest mutex poisoned");
            g.machine_id = req.machine;
            if let Some(b) = &parsed.branch_name {
                g.branch_name = b.clone();
            }
            g.state = "serving".to_owned();
            g.cfg = parsed;
        }
        self.write_lifecycle_marker("configure", serde_json::json!({}));
        Ok(Response::new(ConfigureAnswer { configured: true }))
    }

    async fn hook(&self, request: Request<HookRequest>) -> Result<Response<HookAnswer>, Status> {
        let moment = request.into_inner().moment();
        let moment_name = moment.as_str_name().to_owned();
        {
            let mut g = self.inner.lock().expect("guest mutex poisoned");
            g.hooks_seen.push(moment_name.clone());
        }
        let (pg_cfg, db, _, _) = self.pg_cfg();

        match moment {
            Hook::BeforeCapture => {
                // Hard 5s hook cap: strictly fast local readiness check, NEVER CHECKPOINT here!
                let ready = pg_isready(&pg_cfg, &db, Duration::from_millis(800)).await;
                {
                    let mut g = self.inner.lock().expect("guest mutex poisoned");
                    g.state = if ready {
                        "captured".to_owned()
                    } else {
                        "capture_pg_not_ready".to_owned()
                    };
                }
                info!(ready, "HOOK_BEFORE_CAPTURE complete");
                self.write_lifecycle_marker(&moment_name, serde_json::json!({ "pg_ready": ready }));
            }
            Hook::AfterStartFromPoint => {
                // Terminate inherited external client TCP sessions cleanly (< 1.5s budget).
                let terminated = match terminate_external_backends(
                    &pg_cfg,
                    &db,
                    Duration::from_millis(1500),
                )
                .await
                {
                    Ok(n) => {
                        info!(terminated = n, "HOOK_AFTER_START_FROM_POINT cleaned stale backends");
                        n
                    }
                    Err(err) => {
                        warn!(%err, "HOOK_AFTER_START_FROM_POINT backend cleanup warning");
                        0
                    }
                };
                {
                    let mut g = self.inner.lock().expect("guest mutex poisoned");
                    g.state = "post_fork_ready".to_owned();
                }
                self.write_lifecycle_marker(
                    &moment_name,
                    serde_json::json!({ "terminated_stale_backends": terminated }),
                );
            }
            Hook::AfterWake => {
                let ready = pg_isready(&pg_cfg, &db, Duration::from_millis(1000)).await;
                {
                    let mut g = self.inner.lock().expect("guest mutex poisoned");
                    g.state = if ready {
                        "post_wake_ready".to_owned()
                    } else {
                        "wake_pg_not_ready".to_owned()
                    };
                }
                info!(ready, "HOOK_AFTER_WAKE complete");
                self.write_lifecycle_marker(&moment_name, serde_json::json!({ "pg_ready": ready }));
            }
        }

        Ok(Response::new(HookAnswer { done: true }))
    }
}

#[tonic::async_trait]
impl Agent for WarmBranchGuestService {
    async fn inspect(
        &self,
        request: Request<InspectRequest>,
    ) -> Result<Response<InspectReply>, Status> {
        let req = request.into_inner();
        let (pg_cfg, default_db, default_rel, host_ep) = self.pg_cfg();
        let db = if req.database.is_empty() {
            default_db
        } else {
            req.database
        };
        let rel = if req.target_relation.is_empty() {
            default_rel
        } else {
            req.target_relation
        };

        let attested_id = fetch_attested_machine_id(&host_ep, Duration::from_secs(2))
            .await
            .ok();
        let (machine_id, branch_name, state, hooks_seen) = {
            let mut g = self.inner.lock().expect("guest mutex poisoned");
            if let Some(id) = attested_id {
                g.machine_id = id;
            }
            (
                g.machine_id.clone(),
                g.branch_name.clone(),
                g.state.clone(),
                g.hooks_seen.clone(),
            )
        };

        match inspect_pg(&pg_cfg, &db, &rel, Duration::from_secs(4)).await {
            Ok(data) => Ok(Response::new(InspectReply {
                ok: true,
                machine_id,
                branch_name,
                state,
                pg_version: data.pg_version,
                postmaster_start_time: data.postmaster_start_time,
                current_wal_lsn: data.current_wal_lsn,
                in_recovery: data.in_recovery,
                database_size_bytes: data.database_size_bytes,
                shared_buffers: data.shared_buffers,
                active_client_backends: data.active_client_backends,
                resident_buffers_total: data.resident_buffers_total,
                resident_buffers_target: data.resident_buffers_target,
                hooks_seen,
                error: String::new(),
            })),
            Err(err) => Ok(Response::new(InspectReply {
                ok: false,
                machine_id,
                branch_name,
                state,
                hooks_seen,
                error: err,
                ..Default::default()
            })),
        }
    }

    async fn prepare_capture(
        &self,
        request: Request<PrepareCaptureRequest>,
    ) -> Result<Response<PrepareCaptureReply>, Status> {
        let req = request.into_inner();
        let (pg_cfg, default_db, default_rel, _) = self.pg_cfg();
        let db = if req.database.is_empty() {
            default_db
        } else {
            req.database
        };
        let rel = if req.target_relation.is_empty() {
            default_rel
        } else {
            req.target_relation
        };

        // Optional bounded wait for active write backends to drain outside the 5s capture hook.
        let drain_budget = Duration::from_millis(u64::from(req.drain_timeout_ms.min(10_000)));
        let deadline = Instant::now() + drain_budget;
        loop {
            match inspect_pg(&pg_cfg, &db, &rel, Duration::from_secs(3)).await {
                Ok(data) if data.active_client_backends == 0 || Instant::now() >= deadline => break,
                Ok(_) => tokio::time::sleep(Duration::from_millis(50)).await,
                Err(err) => {
                    return Ok(Response::new(PrepareCaptureReply {
                        ok: false,
                        error: err,
                        ..Default::default()
                    }));
                }
            }
        }

        let checkpoint_ms = if req.run_checkpoint {
            match run_checkpoint(&pg_cfg, &db, Duration::from_secs(30)).await {
                Ok(ms) => ms,
                Err(err) => {
                    return Ok(Response::new(PrepareCaptureReply {
                        ok: false,
                        error: format!("checkpoint failed: {err}"),
                        ..Default::default()
                    }));
                }
            }
        } else {
            0
        };

        match inspect_pg(&pg_cfg, &db, &rel, Duration::from_secs(4)).await {
            Ok(data) => {
                {
                    let mut g = self.inner.lock().expect("guest mutex poisoned");
                    g.state = "quiesced".to_owned();
                }
                Ok(Response::new(PrepareCaptureReply {
                    ok: true,
                    postmaster_start_time: data.postmaster_start_time,
                    current_wal_lsn: data.current_wal_lsn,
                    active_client_backends: data.active_client_backends,
                    resident_buffers_target: data.resident_buffers_target,
                    checkpoint_ms,
                    error: String::new(),
                }))
            }
            Err(err) => Ok(Response::new(PrepareCaptureReply {
                ok: false,
                checkpoint_ms,
                error: err,
                ..Default::default()
            })),
        }
    }

    async fn verify_branch(
        &self,
        request: Request<VerifyBranchRequest>,
    ) -> Result<Response<VerifyBranchReply>, Status> {
        let req = request.into_inner();
        let (pg_cfg, default_db, default_rel, host_ep) = self.pg_cfg();
        let db = if req.database.is_empty() {
            default_db
        } else {
            req.database
        };
        let rel = if req.target_relation.is_empty() {
            default_rel
        } else {
            req.target_relation
        };

        // 1. Authoritative worker identity via Hosted.WhoIs (fail closed; never trust inherited parent RAM!).
        let attested_machine_id = match fetch_attested_machine_id(&host_ep, Duration::from_secs(3)).await {
            Ok(id) => id,
            Err(err) => {
                warn!(%err, "whoami attestation failed; failing branch verification closed");
                return Ok(Response::new(VerifyBranchReply {
                    ok: false,
                    error: format!("worker Hosted.WhoIs attestation failed: {err}"),
                    ..Default::default()
                }));
            }
        };

        // 2. Clean any lingering inherited external TCP sessions.
        let terminated_stale_backends =
            terminate_external_backends(&pg_cfg, &db, Duration::from_secs(3))
                .await
                .unwrap_or(0);

        // 3. Inspect live postmaster & shared_buffers residency.
        let data = match inspect_pg(&pg_cfg, &db, &rel, Duration::from_secs(4)).await {
            Ok(d) => d,
            Err(err) => {
                return Ok(Response::new(VerifyBranchReply {
                    ok: false,
                    attested_machine_id,
                    terminated_stale_backends,
                    error: err,
                    ..Default::default()
                }));
            }
        };

        // 4. Non-mutating transaction write probe.
        let writable = if req.check_writable {
            match probe_writable(&pg_cfg, &db, Duration::from_secs(4)).await {
                Ok(w) => w,
                Err(err) => {
                    return Ok(Response::new(VerifyBranchReply {
                        ok: false,
                        attested_machine_id,
                        postmaster_start_time: data.postmaster_start_time,
                        in_recovery: data.in_recovery,
                        terminated_stale_backends,
                        resident_buffers_target: data.resident_buffers_target,
                        error: format!("write probe failed: {err}"),
                        ..Default::default()
                    }));
                }
            }
        } else {
            true
        };

        let postmaster_preserved = req.expected_postmaster_start_time.is_empty()
            || data.postmaster_start_time == req.expected_postmaster_start_time;

        let hooks_seen = {
            let mut g = self.inner.lock().expect("guest mutex poisoned");
            g.machine_id = attested_machine_id.clone();
            if !req.branch_name.is_empty() {
                g.branch_name = req.branch_name.clone();
            }
            g.state = "published".to_owned();
            g.hooks_seen.clone()
        };

        self.write_lifecycle_marker(
            "verify_branch",
            serde_json::json!({
                "attested_machine_id": attested_machine_id,
                "postmaster_preserved": postmaster_preserved,
                "writable": writable,
                "resident_buffers_target": data.resident_buffers_target,
            }),
        );

        let ok = !data.in_recovery && writable && postmaster_preserved;
        let error = if ok {
            String::new()
        } else {
            format!(
                "verification failed: in_recovery={}, writable={}, postmaster_preserved={}",
                data.in_recovery, writable, postmaster_preserved
            )
        };

        Ok(Response::new(VerifyBranchReply {
            ok,
            attested_machine_id,
            postmaster_start_time: data.postmaster_start_time,
            postmaster_preserved,
            in_recovery: data.in_recovery,
            writable,
            terminated_stale_backends,
            resident_buffers_target: data.resident_buffers_target,
            hooks_seen,
            error,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn configure_accepts_valid_json_and_rejects_malformed() {
        let svc = WarmBranchGuestService::new();
        let ok_resp = svc
            .configure(Request::new(ConfigureRequest {
                config: r#"{"database":"bench","branch_name":"main","host_service_endpoint":"http://169.254.169.253:8080"}"#.to_owned(),
                machine: "mch_1".to_owned(),
                why: 0,
            }))
            .await
            .unwrap()
            .into_inner();
        assert!(ok_resp.configured);

        let err = svc
            .configure(Request::new(ConfigureRequest {
                config: "{not-json".to_owned(),
                machine: "mch_1".to_owned(),
                why: 0,
            }))
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
    }
}
