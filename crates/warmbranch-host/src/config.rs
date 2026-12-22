use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use serde::Deserialize;

/// Cloud instance metadata address that must not be bound on GCP/AWS hosts
/// unless explicitly opted in for bare-metal clusters.
pub const IMDS_IPV4: IpAddr = IpAddr::V4(Ipv4Addr::new(169, 254, 169, 254));
pub const DEFAULT_PORT: u16 = 8080;
pub const DEFAULT_ADMIN_LISTEN: &str = "127.0.0.1:18080";

#[derive(Debug, Clone)]
pub struct Flags {
    pub listen: IpAddr,
    pub config: PathBuf,
    pub worker: PathBuf,
    pub port_override: Option<u16>,
    pub admin_listen_override: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct FileConfig {
    pub port: Option<u16>,
    pub admin_listen: Option<String>,
    pub allow_imds_ip: bool,
}

#[derive(Debug, Clone)]
pub struct RuntimeConfig {
    pub data_addr: SocketAddr,
    pub admin_addr: Option<SocketAddr>,
    pub worker_socket: PathBuf,
    pub node_name: String,
    pub admin_token: Option<String>,
}

impl Flags {
    pub fn parse_from<I, S>(args: I) -> Result<Self>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let mut listen = None;
        let mut config = None;
        let mut worker = None;
        let mut port_override = None;
        let mut admin_listen_override = None;

        for arg in args {
            let arg = arg.as_ref();
            if let Some(val) = arg.strip_prefix("--listen=") {
                listen = Some(
                    val.parse::<IpAddr>()
                        .with_context(|| format!("invalid --listen IP: {val:?}"))?,
                );
            } else if let Some(val) = arg.strip_prefix("--config=") {
                config = Some(PathBuf::from(val));
            } else if let Some(val) = arg.strip_prefix("--worker=") {
                worker = Some(PathBuf::from(val));
            } else if let Some(val) = arg.strip_prefix("--port=") {
                port_override = Some(
                    val.parse::<u16>()
                        .with_context(|| format!("invalid --port value: {val:?}"))?,
                );
            } else if let Some(val) = arg.strip_prefix("--admin-listen=") {
                admin_listen_override = Some(val.to_owned());
            } else {
                bail!("unknown argument: {arg:?}");
            }
        }

        Ok(Self {
            listen: listen.context("missing required --listen=<ip>")?,
            config: config.context("missing required --config=<path>")?,
            worker: worker.context("missing required --worker=<socket>")?,
            port_override,
            admin_listen_override,
        })
    }
}

pub fn load_file_config(path: &Path) -> Result<FileConfig> {
    let raw = std::fs::read_to_string(path)
        .with_context(|| format!("failed to read config file {}", path.display()))?;
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed == "null" {
        return Ok(FileConfig::default());
    }
    serde_json::from_str::<FileConfig>(trimmed)
        .with_context(|| format!("invalid JSON in config file {}", path.display()))
}

pub fn build_runtime_config(
    flags: &Flags,
    file_cfg: &FileConfig,
    node_name: String,
    admin_token: Option<String>,
) -> Result<RuntimeConfig> {
    if flags.listen == IMDS_IPV4 && !file_cfg.allow_imds_ip {
        bail!(
            "refusing to bind {IMDS_IPV4} without allow_imds_ip=true: binding 169.254.169.254 on cloud VMs hijacks host IMDS routing; use 169.254.169.253 or 10.64.255.254"
        );
    }

    let port = flags
        .port_override
        .or(file_cfg.port)
        .unwrap_or(DEFAULT_PORT);
    let data_addr = SocketAddr::new(flags.listen, port);

    let admin_raw = flags
        .admin_listen_override
        .as_deref()
        .or(file_cfg.admin_listen.as_deref())
        .unwrap_or(DEFAULT_ADMIN_LISTEN);
    let admin_addr = if admin_raw.is_empty() || admin_raw == "disabled" {
        None
    } else {
        let addr: SocketAddr = admin_raw
            .parse()
            .with_context(|| format!("invalid admin_listen address {admin_raw:?}"))?;
        if !addr.ip().is_loopback() {
            bail!(
                "refusing non-loopback admin_listen address {addr}: admin plane must stay unreachable from guest VMs"
            );
        }
        Some(addr)
    };

    let admin_token = admin_token.and_then(|t| {
        let trimmed = t.trim().to_owned();
        (!trimmed.is_empty()).then_some(trimmed)
    });

    Ok(RuntimeConfig {
        data_addr,
        admin_addr,
        worker_socket: flags.worker.clone(),
        node_name,
        admin_token,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn refuses_imds_ip_and_non_loopback_admin() {
        let bad_ip = Flags::parse_from([
            "--listen=169.254.169.254",
            "--config=/tmp/config.json",
            "--worker=/tmp/worker.sock",
        ])
        .unwrap();
        assert!(build_runtime_config(&bad_ip, &FileConfig::default(), "w0".into(), None).is_err());

        let bad_admin = Flags::parse_from([
            "--listen=169.254.169.253",
            "--config=/tmp/config.json",
            "--worker=/tmp/worker.sock",
            "--admin-listen=0.0.0.0:18080",
        ])
        .unwrap();
        assert!(
            build_runtime_config(&bad_admin, &FileConfig::default(), "w0".into(), None).is_err()
        );
    }
}
