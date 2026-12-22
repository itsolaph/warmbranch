use std::time::{Duration, Instant};

use serde::Deserialize;
use tokio::process::Command;
use tokio::time::timeout;

#[derive(Debug, Clone)]
pub struct PgConnConfig {
    pub host: String,
    pub port: u16,
    pub user: String,
    pub password: String,
}

impl Default for PgConnConfig {
    fn default() -> Self {
        Self {
            host: "127.0.0.1".to_owned(),
            port: 5432,
            user: "postgres".to_owned(),
            password: "warmbranch".to_owned(),
        }
    }
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct PgInspectData {
    pub pg_version: String,
    pub postmaster_start_time: String,
    pub current_wal_lsn: String,
    pub in_recovery: bool,
    pub database_size_bytes: u64,
    pub shared_buffers: String,
    pub active_client_backends: u32,
    pub resident_buffers_total: u64,
    pub resident_buffers_target: u64,
}

pub fn is_safe_ident(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 63
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

async fn run_psql(
    cfg: &PgConnConfig,
    database: &str,
    sql: &str,
    limit: Duration,
) -> Result<String, String> {
    if !is_safe_ident(database) {
        return Err(format!("invalid database identifier: {database:?}"));
    }
    let mut cmd = Command::new("psql");
    cmd.env("PGPASSWORD", &cfg.password)
        .args([
            "-h",
            &cfg.host,
            "-p",
            &cfg.port.to_string(),
            "-U",
            &cfg.user,
            "-d",
            database,
            "-X",
            "-q",
            "-t",
            "-A",
            "-v",
            "ON_ERROR_STOP=1",
            "-c",
            sql,
        ])
        .kill_on_drop(true);

    let out = timeout(limit, cmd.output())
        .await
        .map_err(|_| format!("psql timed out after {}ms", limit.as_millis()))?
        .map_err(|e| format!("failed to spawn psql: {e}"))?;

    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr).trim().to_owned();
        return Err(format!("psql exited {}: {stderr}", out.status));
    }
    Ok(String::from_utf8_lossy(&out.stdout).trim().to_owned())
}

pub async fn pg_isready(cfg: &PgConnConfig, database: &str, limit: Duration) -> bool {
    let mut cmd = Command::new("pg_isready");
    cmd.args([
        "-h",
        &cfg.host,
        "-p",
        &cfg.port.to_string(),
        "-U",
        &cfg.user,
        "-d",
        database,
    ])
    .kill_on_drop(true);
    matches!(timeout(limit, cmd.status()).await, Ok(Ok(s)) if s.success())
}

pub async fn inspect_pg(
    cfg: &PgConnConfig,
    database: &str,
    target_relation: &str,
    limit: Duration,
) -> Result<PgInspectData, String> {
    let rel_expr = if !target_relation.is_empty() && is_safe_ident(target_relation) {
        format!("'{target_relation}'")
    } else {
        "''".to_owned()
    };

    // Inspect base PG metadata + optional pg_buffercache residency cleanly even if
    // pg_buffercache is not installed yet.
    let base_sql = "SELECT json_build_object(
        'pg_version', current_setting('server_version'),
        'postmaster_start_time', pg_postmaster_start_time()::text,
        'current_wal_lsn', CASE WHEN pg_is_in_recovery() THEN pg_last_wal_replay_lsn()::text ELSE pg_current_wal_lsn()::text END,
        'in_recovery', pg_is_in_recovery(),
        'database_size_bytes', pg_database_size(current_database()),
        'shared_buffers', current_setting('shared_buffers'),
        'active_client_backends', (
            SELECT count(*)::int FROM pg_stat_activity
            WHERE backend_type = 'client backend'
              AND pid <> pg_backend_pid()
              AND state IS NOT NULL AND state <> 'idle'
        ),
        'resident_buffers_total', 0,
        'resident_buffers_target', 0
    )::text;";

    let raw = run_psql(cfg, database, base_sql, limit).await?;
    let mut data: PgInspectData =
        serde_json::from_str(&raw).map_err(|e| format!("parse pg inspect JSON: {e} (raw={raw})"))?;

    let buf_sql = format!(
        "SELECT CASE WHEN EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'pg_buffercache') THEN (
            SELECT json_build_object(
                'total', (SELECT count(*) FROM pg_buffercache WHERE relfilenode IS NOT NULL),
                'target', CASE WHEN {rel_expr} = '' OR to_regclass({rel_expr}) IS NULL THEN 0 ELSE (
                    SELECT count(*) FROM pg_buffercache
                    WHERE relfilenode IN (
                        SELECT relfilenode FROM pg_class
                        WHERE oid = to_regclass({rel_expr})
                           OR oid IN (SELECT indexrelid FROM pg_index WHERE indrelid = to_regclass({rel_expr}))
                    )
                ) END
            )::text
        ) ELSE '{{\"total\":0,\"target\":0}}' END;"
    );

    if let Ok(buf_raw) = run_psql(cfg, database, &buf_sql, limit).await
        && let Ok(v) = serde_json::from_str::<serde_json::Value>(&buf_raw)
    {
        data.resident_buffers_total = v["total"].as_u64().unwrap_or(0);
        data.resident_buffers_target = v["target"].as_u64().unwrap_or(0);
    }

    Ok(data)
}

pub async fn run_checkpoint(
    cfg: &PgConnConfig,
    database: &str,
    limit: Duration,
) -> Result<u64, String> {
    let t0 = Instant::now();
    run_psql(cfg, database, "CHECKPOINT;", limit).await?;
    Ok(u64::try_from(t0.elapsed().as_millis()).unwrap_or(u64::MAX))
}

/// Terminates any inherited external TCP client backends so a forked branch starts
/// with zero dangling client sessions from the parent VM.
pub async fn terminate_external_backends(
    cfg: &PgConnConfig,
    database: &str,
    limit: Duration,
) -> Result<u32, String> {
    let sql = "SELECT count(*)::int FROM (
        SELECT pg_terminate_backend(pid)
        FROM pg_stat_activity
        WHERE backend_type = 'client backend'
          AND pid <> pg_backend_pid()
          AND client_addr IS NOT NULL
    ) t;";
    let raw = run_psql(cfg, database, sql, limit).await?;
    raw.parse::<u32>()
        .map_err(|e| format!("parse terminated count {raw:?}: {e}"))
}

/// Verifies the branch can execute a real write transaction without mutating user tables.
pub async fn probe_writable(
    cfg: &PgConnConfig,
    database: &str,
    limit: Duration,
) -> Result<bool, String> {
    let sql = "BEGIN; CREATE TEMP TABLE _wb_probe(v int); INSERT INTO _wb_probe VALUES (1); SELECT count(*) FROM _wb_probe; ROLLBACK;";
    let out = run_psql(cfg, database, sql, limit).await?;
    Ok(out.lines().any(|l| l.trim() == "1"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_pg_identifiers_strictly() {
        assert!(is_safe_ident("bench"));
        assert!(is_safe_ident("pgbench_accounts"));
        assert!(!is_safe_ident(""));
        assert!(!is_safe_ident("bench; DROP TABLE x;--"));
        assert!(!is_safe_ident("a'b"));
    }
}
