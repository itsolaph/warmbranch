use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use http::{Method, Request, Response, StatusCode, header};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use prost::Message;
use serde::{Deserialize, Serialize};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};
use warmbranch_proto::warmbranch::v1::{
    InspectReply, InspectRequest, PrepareCaptureReply, PrepareCaptureRequest, VerifyBranchReply,
    VerifyBranchRequest,
};

use crate::worker_client::{GuestCallError, WhoIsError, WorkerDirectory};

const MAX_BODY_BYTES: usize = 1 << 20;
const GUEST_SERVICE_NAME: &str = "warmbranch-guest";
const METHOD_INSPECT: &str = "/warmbranch.v1.Agent/Inspect";
const METHOD_PREPARE: &str = "/warmbranch.v1.Agent/PrepareCapture";
const METHOD_VERIFY: &str = "/warmbranch.v1.Agent/VerifyBranch";

#[derive(Default)]
pub struct HostMetrics {
    pub whois_total: AtomicU64,
    pub whois_errors: AtomicU64,
    pub guest_calls_total: AtomicU64,
    pub guest_calls_errors: AtomicU64,
}

pub struct HostState {
    pub worker: Arc<dyn WorkerDirectory>,
    pub node_name: String,
    pub data_addr: SocketAddr,
    pub admin_token: Option<String>,
    pub metrics: HostMetrics,
}

#[derive(Deserialize)]
struct AdminInspectReq {
    machine_id: String,
    #[serde(default)]
    database: String,
    #[serde(default)]
    target_relation: String,
}

#[derive(Deserialize)]
struct AdminPrepareReq {
    machine_id: String,
    #[serde(default)]
    database: String,
    #[serde(default)]
    target_relation: String,
    #[serde(default)]
    run_checkpoint: bool,
    #[serde(default = "default_drain_ms")]
    drain_timeout_ms: u32,
}

fn default_drain_ms() -> u32 {
    3000
}

#[derive(Deserialize)]
struct AdminVerifyReq {
    machine_id: String,
    #[serde(default)]
    branch_name: String,
    #[serde(default)]
    database: String,
    #[serde(default)]
    target_relation: String,
    #[serde(default)]
    expected_postmaster_start_time: String,
    #[serde(default = "default_true")]
    check_writable: bool,
}

fn default_true() -> bool {
    true
}

fn json_response(status: StatusCode, body: &impl Serialize) -> Response<Full<Bytes>> {
    let payload = serde_json::to_vec(body)
        .unwrap_or_else(|_| br#"{"error":"SERIALIZATION_FAILED"}"#.to_vec());
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Full::new(Bytes::from(payload)))
        .expect("valid HTTP response")
}

fn error_response(
    status: StatusCode,
    code: &str,
    message: impl Into<String>,
) -> Response<Full<Bytes>> {
    json_response(
        status,
        &serde_json::json!({ "error": code, "message": message.into() }),
    )
}

async fn read_json<T: for<'de> Deserialize<'de>>(
    req: Request<Incoming>,
) -> Result<T, Response<Full<Bytes>>> {
    let collected = req
        .into_body()
        .collect()
        .await
        .map_err(|e| error_response(StatusCode::BAD_REQUEST, "BODY_READ_FAILED", e.to_string()))?;
    let bytes = collected.to_bytes();
    if bytes.len() > MAX_BODY_BYTES {
        return Err(error_response(
            StatusCode::PAYLOAD_TOO_LARGE,
            "BODY_TOO_LARGE",
            "request body exceeds 1 MiB",
        ));
    }
    serde_json::from_slice(&bytes)
        .map_err(|e| error_response(StatusCode::BAD_REQUEST, "INVALID_JSON", e.to_string()))
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

fn check_admin_auth(
    req: &Request<Incoming>,
    expected: Option<&str>,
) -> Result<(), Response<Full<Bytes>>> {
    let Some(expected) = expected else {
        return Err(error_response(
            StatusCode::SERVICE_UNAVAILABLE,
            "ADMIN_TOKEN_UNCONFIGURED",
            "WARMBRANCH_ADMIN_TOKEN is not set",
        ));
    };
    let supplied = req
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "));
    match supplied {
        Some(tok) if constant_time_eq(tok.as_bytes(), expected.as_bytes()) => Ok(()),
        _ => Err(error_response(
            StatusCode::UNAUTHORIZED,
            "UNAUTHORIZED",
            "missing or invalid admin bearer token",
        )),
    }
}

fn map_guest_call_err(err: GuestCallError) -> Response<Full<Bytes>> {
    match err {
        GuestCallError::NotFound(_) => {
            error_response(StatusCode::NOT_FOUND, "MACHINE_NOT_FOUND", err.to_string())
        }
        GuestCallError::Rpc { .. } => {
            error_response(StatusCode::BAD_GATEWAY, "GUEST_CALL_FAILED", err.to_string())
        }
    }
}

pub async fn handle_data_request(
    req: Request<Incoming>,
    peer: SocketAddr,
    state: Arc<HostState>,
) -> Response<Full<Bytes>> {
    match (req.method(), req.uri().path()) {
        (&Method::GET, "/healthz") => json_response(
            StatusCode::OK,
            &serde_json::json!({
                "ok": true,
                "service": "warmbranch-host",
                "node": state.node_name,
                "listen": state.data_addr.to_string(),
            }),
        ),
        (&Method::GET, "/v1/whoami") => {
            state.metrics.whois_total.fetch_add(1, Ordering::Relaxed);
            match state.worker.who_is(peer.ip()).await {
                Ok(identity) => json_response(
                    StatusCode::OK,
                    &serde_json::json!({
                        "peer_ip": peer.ip().to_canonical().to_string(),
                        "node": state.node_name,
                        "identity": identity,
                    }),
                ),
                Err(WhoIsError::NotFound(addr)) => {
                    state.metrics.whois_errors.fetch_add(1, Ordering::Relaxed);
                    error_response(
                        StatusCode::NOT_FOUND,
                        "UNKNOWN_CALLER",
                        format!("no machine at {addr}"),
                    )
                }
                Err(WhoIsError::Rpc { message, .. }) => {
                    state.metrics.whois_errors.fetch_add(1, Ordering::Relaxed);
                    error_response(StatusCode::BAD_GATEWAY, "WORKER_UNAVAILABLE", message)
                }
            }
        }
        (&Method::GET, "/metrics") => {
            let text = format!(
                "# TYPE warmbranch_host_whois_total counter\nwarmbranch_host_whois_total {}\n\
                 # TYPE warmbranch_host_whois_errors counter\nwarmbranch_host_whois_errors {}\n\
                 # TYPE warmbranch_host_guest_calls_total counter\nwarmbranch_host_guest_calls_total {}\n\
                 # TYPE warmbranch_host_guest_calls_errors counter\nwarmbranch_host_guest_calls_errors {}\n",
                state.metrics.whois_total.load(Ordering::Relaxed),
                state.metrics.whois_errors.load(Ordering::Relaxed),
                state.metrics.guest_calls_total.load(Ordering::Relaxed),
                state.metrics.guest_calls_errors.load(Ordering::Relaxed),
            );
            Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_TYPE, "text/plain; version=0.0.4")
                .body(Full::new(Bytes::from(text)))
                .expect("valid metrics response")
        }
        _ => error_response(StatusCode::NOT_FOUND, "NOT_FOUND", "route not found"),
    }
}

pub async fn handle_admin_request(
    req: Request<Incoming>,
    state: Arc<HostState>,
) -> Response<Full<Bytes>> {
    if req.method() == Method::GET && req.uri().path() == "/healthz" {
        return json_response(
            StatusCode::OK,
            &serde_json::json!({ "ok": true, "plane": "admin", "node": state.node_name }),
        );
    }

    if let Err(resp) = check_admin_auth(&req, state.admin_token.as_deref()) {
        return resp;
    }

    match (req.method().clone(), req.uri().path()) {
        (Method::POST, "/admin/v1/guest/inspect") => {
            let body: AdminInspectReq = match read_json(req).await {
                Ok(v) => v,
                Err(resp) => return resp,
            };
            state.metrics.guest_calls_total.fetch_add(1, Ordering::Relaxed);
            let payload = InspectRequest {
                database: body.database,
                target_relation: body.target_relation,
            }
            .encode_to_vec();
            match state
                .worker
                .call_guest(
                    body.machine_id,
                    GUEST_SERVICE_NAME.to_owned(),
                    METHOD_INSPECT.to_owned(),
                    payload,
                )
                .await
            {
                Ok(bytes) => match InspectReply::decode(bytes.as_slice()) {
                    Ok(r) => json_response(
                        StatusCode::OK,
                        &serde_json::json!({
                            "ok": r.ok,
                            "machine_id": r.machine_id,
                            "branch_name": r.branch_name,
                            "state": r.state,
                            "pg_version": r.pg_version,
                            "postmaster_start_time": r.postmaster_start_time,
                            "current_wal_lsn": r.current_wal_lsn,
                            "in_recovery": r.in_recovery,
                            "database_size_bytes": r.database_size_bytes,
                            "shared_buffers": r.shared_buffers,
                            "active_client_backends": r.active_client_backends,
                            "resident_buffers_total": r.resident_buffers_total,
                            "resident_buffers_target": r.resident_buffers_target,
                            "hooks_seen": r.hooks_seen,
                            "error": r.error,
                        }),
                    ),
                    Err(e) => {
                        state.metrics.guest_calls_errors.fetch_add(1, Ordering::Relaxed);
                        error_response(StatusCode::BAD_GATEWAY, "DECODE_FAILED", e.to_string())
                    }
                },
                Err(e) => {
                    state.metrics.guest_calls_errors.fetch_add(1, Ordering::Relaxed);
                    map_guest_call_err(e)
                }
            }
        }
        (Method::POST, "/admin/v1/guest/prepare") => {
            let body: AdminPrepareReq = match read_json(req).await {
                Ok(v) => v,
                Err(resp) => return resp,
            };
            state.metrics.guest_calls_total.fetch_add(1, Ordering::Relaxed);
            let payload = PrepareCaptureRequest {
                database: body.database,
                target_relation: body.target_relation,
                run_checkpoint: body.run_checkpoint,
                drain_timeout_ms: body.drain_timeout_ms,
            }
            .encode_to_vec();
            match state
                .worker
                .call_guest(
                    body.machine_id,
                    GUEST_SERVICE_NAME.to_owned(),
                    METHOD_PREPARE.to_owned(),
                    payload,
                )
                .await
            {
                Ok(bytes) => match PrepareCaptureReply::decode(bytes.as_slice()) {
                    Ok(r) => json_response(
                        StatusCode::OK,
                        &serde_json::json!({
                            "ok": r.ok,
                            "postmaster_start_time": r.postmaster_start_time,
                            "current_wal_lsn": r.current_wal_lsn,
                            "active_client_backends": r.active_client_backends,
                            "resident_buffers_target": r.resident_buffers_target,
                            "checkpoint_ms": r.checkpoint_ms,
                            "error": r.error,
                        }),
                    ),
                    Err(e) => {
                        state.metrics.guest_calls_errors.fetch_add(1, Ordering::Relaxed);
                        error_response(StatusCode::BAD_GATEWAY, "DECODE_FAILED", e.to_string())
                    }
                },
                Err(e) => {
                    state.metrics.guest_calls_errors.fetch_add(1, Ordering::Relaxed);
                    map_guest_call_err(e)
                }
            }
        }
        (Method::POST, "/admin/v1/guest/verify") => {
            let body: AdminVerifyReq = match read_json(req).await {
                Ok(v) => v,
                Err(resp) => return resp,
            };
            state.metrics.guest_calls_total.fetch_add(1, Ordering::Relaxed);
            let payload = VerifyBranchRequest {
                branch_name: body.branch_name,
                database: body.database,
                target_relation: body.target_relation,
                expected_postmaster_start_time: body.expected_postmaster_start_time,
                check_writable: body.check_writable,
            }
            .encode_to_vec();
            match state
                .worker
                .call_guest(
                    body.machine_id,
                    GUEST_SERVICE_NAME.to_owned(),
                    METHOD_VERIFY.to_owned(),
                    payload,
                )
                .await
            {
                Ok(bytes) => match VerifyBranchReply::decode(bytes.as_slice()) {
                    Ok(r) => json_response(
                        StatusCode::OK,
                        &serde_json::json!({
                            "ok": r.ok,
                            "attested_machine_id": r.attested_machine_id,
                            "postmaster_start_time": r.postmaster_start_time,
                            "postmaster_preserved": r.postmaster_preserved,
                            "in_recovery": r.in_recovery,
                            "writable": r.writable,
                            "terminated_stale_backends": r.terminated_stale_backends,
                            "resident_buffers_target": r.resident_buffers_target,
                            "hooks_seen": r.hooks_seen,
                            "error": r.error,
                        }),
                    ),
                    Err(e) => {
                        state.metrics.guest_calls_errors.fetch_add(1, Ordering::Relaxed);
                        error_response(StatusCode::BAD_GATEWAY, "DECODE_FAILED", e.to_string())
                    }
                },
                Err(e) => {
                    state.metrics.guest_calls_errors.fetch_add(1, Ordering::Relaxed);
                    map_guest_call_err(e)
                }
            }
        }
        _ => error_response(StatusCode::NOT_FOUND, "NOT_FOUND", "admin route not found"),
    }
}

pub async fn serve_data_plane(
    listener: TcpListener,
    state: Arc<HostState>,
    stop: CancellationToken,
) -> std::io::Result<()> {
    let local = listener.local_addr()?;
    info!(%local, "warmbranch-host data plane listening");
    loop {
        tokio::select! {
            () = stop.cancelled() => return Ok(()),
            accepted = listener.accept() => {
                let (stream, peer) = accepted?;
                let _ = stream.set_nodelay(true);
                let state = Arc::clone(&state);
                tokio::spawn(async move {
                    let svc = service_fn(move |req| {
                        let state = Arc::clone(&state);
                        async move { Ok::<_, Infallible>(handle_data_request(req, peer, state).await) }
                    });
                    if let Err(err) = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), svc)
                        .await
                    {
                        warn!(%peer, %err, "data plane connection ended");
                    }
                });
            }
        }
    }
}

pub async fn serve_admin_plane(
    listener: TcpListener,
    state: Arc<HostState>,
    stop: CancellationToken,
) -> std::io::Result<()> {
    let local = listener.local_addr()?;
    info!(%local, "warmbranch-host admin plane listening");
    loop {
        tokio::select! {
            () = stop.cancelled() => return Ok(()),
            accepted = listener.accept() => {
                let (stream, peer) = accepted?;
                let _ = stream.set_nodelay(true);
                let state = Arc::clone(&state);
                tokio::spawn(async move {
                    let svc = service_fn(move |req| {
                        let state = Arc::clone(&state);
                        async move { Ok::<_, Infallible>(handle_admin_request(req, state).await) }
                    });
                    if let Err(err) = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), svc)
                        .await
                    {
                        error!(%peer, %err, "admin plane connection ended");
                    }
                });
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::net::{IpAddr, Ipv4Addr};

    use http_body_util::{BodyExt, Full};
    use tokio::net::TcpStream;
    use warmbranch_proto::warmbranch::v1::InspectReply;

    use super::*;
    use crate::worker_client::{BoxFuture, CallerIdentity, GuestCallError, WhoIsError};

    struct FakeWorker;

    impl WorkerDirectory for FakeWorker {
        fn who_is(&self, peer_ip: IpAddr) -> BoxFuture<'_, Result<CallerIdentity, WhoIsError>> {
            Box::pin(async move {
                if peer_ip == IpAddr::V4(Ipv4Addr::LOCALHOST) {
                    Ok(CallerIdentity {
                        machine_id: "mch_test_1".to_owned(),
                        name: "wb-src-main".to_owned(),
                        phase: "PHASE_RUNNING".to_owned(),
                        on: Some("worker-0".to_owned()),
                        from: None,
                        labels: BTreeMap::new(),
                    })
                } else {
                    Err(WhoIsError::NotFound(peer_ip.to_string()))
                }
            })
        }

        fn call_guest(
            &self,
            machine_id: String,
            service: String,
            method: String,
            _payload: Vec<u8>,
        ) -> BoxFuture<'_, Result<Vec<u8>, GuestCallError>> {
            Box::pin(async move {
                if machine_id != "mch_test_1" {
                    return Err(GuestCallError::NotFound(machine_id));
                }
                assert_eq!(service, "warmbranch-guest");
                assert_eq!(method, "/warmbranch.v1.Agent/Inspect");
                Ok(InspectReply {
                    ok: true,
                    machine_id,
                    branch_name: "main".to_owned(),
                    postmaster_start_time: "2026-12-22 16:00:00+00".to_owned(),
                    resident_buffers_target: 28717,
                    ..Default::default()
                }
                .encode_to_vec())
            })
        }
    }

    async fn http_req(
        addr: SocketAddr,
        req: Request<Full<Bytes>>,
    ) -> (StatusCode, serde_json::Value) {
        let stream = TcpStream::connect(addr).await.unwrap();
        let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
            .await
            .unwrap();
        tokio::spawn(async move {
            let _ = conn.await;
        });
        let resp = sender.send_request(req).await.unwrap();
        let status = resp.status();
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        let json = serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null);
        (status, json)
    }

    #[tokio::test]
    async fn data_plane_whoami_and_admin_plane_bearer_auth_work() {
        let data_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let data_addr = data_listener.local_addr().unwrap();
        let admin_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let admin_addr = admin_listener.local_addr().unwrap();

        let state = Arc::new(HostState {
            worker: Arc::new(FakeWorker),
            node_name: "worker-0".to_owned(),
            data_addr,
            admin_token: Some("top-secret-test".to_owned()),
            metrics: HostMetrics::default(),
        });
        let stop = CancellationToken::new();
        tokio::spawn(serve_data_plane(data_listener, Arc::clone(&state), stop.clone()));
        tokio::spawn(serve_admin_plane(admin_listener, Arc::clone(&state), stop.clone()));

        let (st, body) = http_req(
            data_addr,
            Request::builder()
                .method(Method::GET)
                .uri("/v1/whoami")
                .header("host", data_addr.to_string())
                .body(Full::new(Bytes::new()))
                .unwrap(),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(body["identity"]["machine_id"], "mch_test_1");

        // Unauthenticated admin request fails closed with 401.
        let (st_unauth, _) = http_req(
            admin_addr,
            Request::builder()
                .method(Method::POST)
                .uri("/admin/v1/guest/inspect")
                .header("host", admin_addr.to_string())
                .body(Full::new(Bytes::from(r#"{"machine_id":"mch_test_1"}"#)))
                .unwrap(),
        )
        .await;
        assert_eq!(st_unauth, StatusCode::UNAUTHORIZED);

        // Valid bearer token invokes Hosted.Call and decodes InspectReply.
        let (st_ok, body_ok) = http_req(
            admin_addr,
            Request::builder()
                .method(Method::POST)
                .uri("/admin/v1/guest/inspect")
                .header("host", admin_addr.to_string())
                .header(header::AUTHORIZATION, "Bearer top-secret-test")
                .body(Full::new(Bytes::from(r#"{"machine_id":"mch_test_1"}"#)))
                .unwrap(),
        )
        .await;
        assert_eq!(st_ok, StatusCode::OK);
        assert_eq!(body_ok["ok"], true);
        assert_eq!(body_ok["resident_buffers_target"], 28717);

        stop.cancel();
    }
}
