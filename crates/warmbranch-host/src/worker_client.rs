use std::collections::BTreeMap;
use std::future::Future;
use std::net::IpAddr;
use std::path::PathBuf;
use std::pin::Pin;

use hyper_util::rt::TokioIo;
use serde::Serialize;
use thiserror::Error;
use tonic::transport::{Channel, Endpoint, Uri};
use warmbranch_proto::virtax::cluster::hosted_client::HostedClient;
use warmbranch_proto::virtax::cluster::{
    HostedCallRequest, HostedCallStart, HostedChunk, Placed, WhoIsRequest, hosted_call_request,
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CallerIdentity {
    pub machine_id: String,
    pub name: String,
    pub phase: String,
    pub on: Option<String>,
    pub from: Option<String>,
    pub labels: BTreeMap<String, String>,
}

impl From<Placed> for CallerIdentity {
    fn from(placed: Placed) -> Self {
        let phase = placed.phase().as_str_name().to_owned();
        let labels = placed.labels.into_iter().collect();
        Self {
            machine_id: placed.id,
            name: placed.name,
            phase,
            on: placed.on,
            from: placed.from,
            labels,
        }
    }
}

#[derive(Debug, Error)]
pub enum WhoIsError {
    #[error("no machine on this worker has address {0}")]
    NotFound(String),
    #[error("worker Hosted.WhoIs RPC failed ({code}): {message}")]
    Rpc { code: tonic::Code, message: String },
}

#[derive(Debug, Error)]
pub enum GuestCallError {
    #[error("machine {0} is not on this worker")]
    NotFound(String),
    #[error("worker Hosted.Call RPC failed ({code}): {message}")]
    Rpc { code: tonic::Code, message: String },
}

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

pub trait WorkerDirectory: Send + Sync + 'static {
    fn who_is(&self, peer_ip: IpAddr) -> BoxFuture<'_, Result<CallerIdentity, WhoIsError>>;

    fn call_guest(
        &self,
        machine_id: String,
        service: String,
        method: String,
        payload: Vec<u8>,
    ) -> BoxFuture<'_, Result<Vec<u8>, GuestCallError>>;
}

#[derive(Clone)]
pub struct HostedWorkerClient {
    client: HostedClient<Channel>,
}

impl HostedWorkerClient {
    #[cfg(unix)]
    pub fn connect_unix(socket_path: impl Into<PathBuf>) -> Self {
        let path = socket_path.into();
        let channel = Endpoint::from_static("http://localhost").connect_with_connector_lazy(
            tower::service_fn(move |_: Uri| {
                let path = path.clone();
                async move {
                    tokio::net::UnixStream::connect(path)
                        .await
                        .map(TokioIo::new)
                }
            }),
        );
        Self {
            client: HostedClient::new(channel),
        }
    }

    #[cfg(not(unix))]
    pub fn connect_unix(_socket_path: impl Into<PathBuf>) -> Self {
        let channel = Endpoint::from_static("http://127.0.0.1:1").connect_lazy();
        Self {
            client: HostedClient::new(channel),
        }
    }
}

impl WorkerDirectory for HostedWorkerClient {
    fn who_is(&self, peer_ip: IpAddr) -> BoxFuture<'_, Result<CallerIdentity, WhoIsError>> {
        let mut client = self.client.clone();
        let address = peer_ip.to_canonical().to_string();
        Box::pin(async move {
            match client
                .who_is(WhoIsRequest {
                    address: address.clone(),
                })
                .await
            {
                Ok(resp) => Ok(CallerIdentity::from(resp.into_inner())),
                Err(status) if status.code() == tonic::Code::NotFound => {
                    Err(WhoIsError::NotFound(address))
                }
                Err(status) => Err(WhoIsError::Rpc {
                    code: status.code(),
                    message: status.message().to_owned(),
                }),
            }
        })
    }

    fn call_guest(
        &self,
        machine_id: String,
        service: String,
        method: String,
        payload: Vec<u8>,
    ) -> BoxFuture<'_, Result<Vec<u8>, GuestCallError>> {
        let mut client = self.client.clone();
        Box::pin(async move {
            let start = HostedCallRequest {
                request: Some(hosted_call_request::Request::Start(HostedCallStart {
                    machine: machine_id.clone(),
                    service,
                    method,
                })),
            };
            let chunk = HostedCallRequest {
                request: Some(hosted_call_request::Request::Chunk(HostedChunk {
                    bytes: payload,
                })),
            };
            let mut stream = match client.call(tokio_stream::iter([start, chunk])).await {
                Ok(resp) => resp.into_inner(),
                Err(status) if status.code() == tonic::Code::NotFound => {
                    return Err(GuestCallError::NotFound(machine_id));
                }
                Err(status) => {
                    return Err(GuestCallError::Rpc {
                        code: status.code(),
                        message: status.message().to_owned(),
                    });
                }
            };
            let mut out = Vec::new();
            loop {
                match stream.message().await {
                    Ok(Some(piece)) => out.extend(piece.bytes),
                    Ok(None) => break,
                    Err(status) => {
                        return Err(GuestCallError::Rpc {
                            code: status.code(),
                            message: status.message().to_owned(),
                        });
                    }
                }
            }
            Ok(out)
        })
    }
}
