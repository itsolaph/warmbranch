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
        let mut c = self.disk.clone();
        match c
            .remove(DiskRemoveRequest {
                disk: disk_id.to_owned(),
            })
            .await
        {
            Ok(_) => Ok(()),
            Err(s) if s.code() == tonic::Code::NotFound => Ok(()),
            Err(s) => Err(anyhow!("remove disk {disk_id}: {s}")),
        }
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
        let mut c = self.machine.clone();
        match c
            .stop(StopRequest {
                machine: machine_id.to_owned(),
                force: Some(force),
                grace: if force { None } else { Some(5) },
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
            Err(s) => Err(anyhow!("stop machine {machine_id}: {s}")),
        }
    }

    pub async fn machine_wait_phase(
        &self,
        machine_id: &str,
        target: Phase,
        limit: Duration,
    ) -> Result<Placed> {
        let deadline = Instant::now() + limit;
        loop {
            let m = self.machine_get(machine_id).await?;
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
            if Instant::now() >= deadline {
                bail!(
                    "timed out waiting for machine {machine_id} to reach {:?} (currently {:?}, wanted {:?}, waiting={:?})",
                    target,
                    m.phase(),
                    m.wanted(),
                    m.waiting
                );
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    pub async fn machine_remove(&self, machine_id: &str) -> Result<()> {
        let mut c = self.machine.clone();
        match c
            .remove(MachineRemoveRequest {
                machine: machine_id.to_owned(),
            })
            .await
        {
            Ok(_) => Ok(()),
            Err(s) if s.code() == tonic::Code::NotFound => Ok(()),
            Err(s) => Err(anyhow!("remove machine {machine_id}: {s}")),
        }
    }

    pub async fn stop_and_remove_machine(&self, machine_id: &str) -> Result<()> {
        let mut c = self.machine.clone();
        let m = match c
            .get(MachineGetRequest {
                machine: machine_id.to_owned(),
            })
            .await
        {
            Ok(resp) => resp.into_inner(),
            Err(s) if s.code() == tonic::Code::NotFound => return Ok(()),
            Err(s) => return Err(anyhow!("get machine {machine_id}: {s}")),
        };
        if m.phase() != Phase::Stopped && m.phase() != Phase::Hibernated {
            self.machine_stop(machine_id, true).await?;
            self.machine_wait_phase(machine_id, Phase::Stopped, Duration::from_secs(20))
                .await?;
        }
        self.machine_remove(machine_id).await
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
    use super::*;
    use warmbranch_proto::virtax::machine::PointDisk;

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
}
