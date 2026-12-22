use std::time::Duration;

use bytes::Bytes;
use http::{Method, Request, StatusCode, header};
use http_body_util::{BodyExt, Full};
use hyper_util::rt::TokioIo;
use serde::Deserialize;
use tokio::net::TcpStream;
use tokio::time::timeout;

#[derive(Debug, Deserialize)]
struct WhoAmIResp {
    identity: Identity,
}

#[derive(Debug, Deserialize)]
struct Identity {
    machine_id: String,
}

/// Asks `warmbranch-host` (`Hosted.WhoIs`) for this VM's authoritative Virtax `machine_id`.
/// Uses a fresh `Connection: close` TCP socket so nothing stale survives across forks.
pub async fn fetch_attested_machine_id(endpoint: &str, limit: Duration) -> Result<String, String> {
    let stripped = endpoint
        .trim()
        .trim_start_matches("http://")
        .trim_end_matches('/');
    if stripped.is_empty() || stripped.contains('/') {
        return Err(format!("invalid host_service endpoint: {endpoint:?}"));
    }
    let host_port = if stripped.contains(':') {
        stripped.to_owned()
    } else {
        format!("{stripped}:80")
    };

    let fut = async move {
        let stream = TcpStream::connect(&host_port)
            .await
            .map_err(|e| format!("connect {host_port}: {e}"))?;
        let _ = stream.set_nodelay(true);
        let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
            .await
            .map_err(|e| format!("http1 handshake: {e}"))?;
        let conn_task = tokio::spawn(async move {
            let _ = conn.await;
        });

        let req = Request::builder()
            .method(Method::GET)
            .uri("/v1/whoami")
            .header(header::HOST, &host_port)
            .header(header::CONNECTION, "close")
            .body(Full::new(Bytes::new()))
            .map_err(|e| format!("build request: {e}"))?;

        let resp = sender
            .send_request(req)
            .await
            .map_err(|e| format!("send /v1/whoami: {e}"))?;
        let status = resp.status();
        let bytes = resp
            .into_body()
            .collect()
            .await
            .map_err(|e| format!("read /v1/whoami body: {e}"))?
            .to_bytes();
        let _ = conn_task.await;

        if status != StatusCode::OK {
            return Err(format!(
                "/v1/whoami returned {status}: {}",
                String::from_utf8_lossy(&bytes)
            ));
        }
        let parsed: WhoAmIResp = serde_json::from_slice(&bytes)
            .map_err(|e| format!("parse /v1/whoami JSON: {e}"))?;
        Ok(parsed.identity.machine_id)
    };

    timeout(limit, fut)
        .await
        .map_err(|_| format!("/v1/whoami timed out after {}ms", limit.as_millis()))?
}
