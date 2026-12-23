use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};

pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
        .unwrap_or(0)
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SourceRecord {
    pub name: String,
    pub machine_id: String,
    pub network_id: String,
    pub boot_disk_id: String,
    pub data_disk_id: String,
    pub database: String,
    pub target_relation: String,
    pub pg_user: String,
    pub pg_password: String,
    pub postmaster_start_time: String,
    pub proxy_port: u16,
    pub state: String,
    pub created_at_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SnapshotRecord {
    pub name: String,
    pub source_name: String,
    pub point_id: String,
    pub boot_disk_id: String,
    pub data_disk_id: String,
    pub postmaster_start_time: String,
    pub wal_lsn: String,
    pub resident_buffers_target: u64,
    pub pinned: bool,
    pub state: String,
    pub created_at_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct BranchRecord {
    pub name: String,
    pub source_name: String,
    pub snapshot_name: String,
    pub machine_id: String,
    pub network_id: String,
    pub boot_disk_id: String,
    pub data_disk_id: String,
    pub proxy_port: u16,
    pub state: String,
    pub postmaster_start_time: String,
    pub resident_buffers_target: u64,
    pub created_at_ms: i64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct OperationResources {
    pub machine_ids: Vec<String>,
    pub point_ids: Vec<String>,
    pub disk_ids: Vec<String>,
    pub network_ids: Vec<String>,
    pub source_to_restore: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct OperationRecord {
    pub op_id: String,
    pub kind: String,
    pub target_name: String,
    pub state: String,
    pub resources: OperationResources,
    pub error: Option<String>,
    pub updated_at_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct EndpointEntry {
    pub name: String,
    pub kind: String,
    pub machine_id: String,
    pub database: String,
    pub target_relation: String,
    pub proxy_port: u16,
    pub state: String,
}

pub struct Journal {
    conn: Connection,
}

impl Journal {
    pub fn open(path: &Path) -> Result<Self> {
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("create journal parent dir {}", parent.display()))?;
        }
        let conn = Connection::open(path)
            .with_context(|| format!("open SQLite journal at {}", path.display()))?;
        Self::init(conn)
    }

    pub fn open_in_memory() -> Result<Self> {
        let conn = Connection::open_in_memory().context("open in-memory SQLite journal")?;
        Self::init(conn)
    }

    fn init(conn: Connection) -> Result<Self> {
        conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA synchronous = FULL;
             PRAGMA foreign_keys = ON;
             PRAGMA busy_timeout = 5000;

             CREATE TABLE IF NOT EXISTS sources (
                 name TEXT PRIMARY KEY,
                 machine_id TEXT NOT NULL,
                 network_id TEXT NOT NULL,
                 boot_disk_id TEXT NOT NULL,
                 data_disk_id TEXT NOT NULL,
                 database TEXT NOT NULL,
                 target_relation TEXT NOT NULL,
                 pg_user TEXT NOT NULL,
                 pg_password TEXT NOT NULL,
                 postmaster_start_time TEXT NOT NULL,
                 proxy_port INTEGER NOT NULL,
                 state TEXT NOT NULL,
                 created_at_ms INTEGER NOT NULL
             );

             CREATE TABLE IF NOT EXISTS snapshots (
                 name TEXT PRIMARY KEY,
                 source_name TEXT NOT NULL,
                 point_id TEXT NOT NULL,
                 boot_disk_id TEXT NOT NULL,
                 data_disk_id TEXT NOT NULL,
                 postmaster_start_time TEXT NOT NULL,
                 wal_lsn TEXT NOT NULL,
                 resident_buffers_target INTEGER NOT NULL,
                 pinned INTEGER NOT NULL,
                 state TEXT NOT NULL,
                 created_at_ms INTEGER NOT NULL
             );

             CREATE TABLE IF NOT EXISTS branches (
                 name TEXT PRIMARY KEY,
                 source_name TEXT NOT NULL,
                 snapshot_name TEXT NOT NULL,
                 machine_id TEXT NOT NULL,
                 network_id TEXT NOT NULL,
                 boot_disk_id TEXT NOT NULL,
                 data_disk_id TEXT NOT NULL,
                 proxy_port INTEGER NOT NULL,
                 state TEXT NOT NULL,
                 postmaster_start_time TEXT NOT NULL,
                 resident_buffers_target INTEGER NOT NULL,
                 created_at_ms INTEGER NOT NULL
             );

             CREATE TABLE IF NOT EXISTS operations (
                 op_id TEXT PRIMARY KEY,
                 kind TEXT NOT NULL,
                 target_name TEXT NOT NULL,
                 state TEXT NOT NULL,
                 resources_json TEXT NOT NULL,
                 error TEXT,
                 updated_at_ms INTEGER NOT NULL
             );",
        )
        .context("initialize SQLite WAL schema")?;
        Ok(Self { conn })
    }

    pub fn upsert_source(&self, rec: &SourceRecord) -> Result<()> {
        self.conn.execute(
            "INSERT INTO sources (
                 name, machine_id, network_id, boot_disk_id, data_disk_id,
                 database, target_relation, pg_user, pg_password,
                 postmaster_start_time, proxy_port, state, created_at_ms
             ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13)
             ON CONFLICT(name) DO UPDATE SET
                 machine_id=excluded.machine_id,
                 network_id=excluded.network_id,
                 boot_disk_id=excluded.boot_disk_id,
                 data_disk_id=excluded.data_disk_id,
                 database=excluded.database,
                 target_relation=excluded.target_relation,
                 pg_user=excluded.pg_user,
                 pg_password=excluded.pg_password,
                 postmaster_start_time=excluded.postmaster_start_time,
                 proxy_port=excluded.proxy_port,
                 state=excluded.state",
            params![
                rec.name,
                rec.machine_id,
                rec.network_id,
                rec.boot_disk_id,
                rec.data_disk_id,
                rec.database,
                rec.target_relation,
                rec.pg_user,
                rec.pg_password,
                rec.postmaster_start_time,
                i64::from(rec.proxy_port),
                rec.state,
                rec.created_at_ms,
            ],
        )?;
        Ok(())
    }

    pub fn get_source(&self, name: &str) -> Result<Option<SourceRecord>> {
        self.conn
            .query_row(
                "SELECT name, machine_id, network_id, boot_disk_id, data_disk_id,
                        database, target_relation, pg_user, pg_password,
                        postmaster_start_time, proxy_port, state, created_at_ms
                 FROM sources WHERE name = ?1",
                params![name],
                |row| {
                    Ok(SourceRecord {
                        name: row.get(0)?,
                        machine_id: row.get(1)?,
                        network_id: row.get(2)?,
                        boot_disk_id: row.get(3)?,
                        data_disk_id: row.get(4)?,
                        database: row.get(5)?,
                        target_relation: row.get(6)?,
                        pg_user: row.get(7)?,
                        pg_password: row.get(8)?,
                        postmaster_start_time: row.get(9)?,
                        proxy_port: u16::try_from(row.get::<_, i64>(10)?).unwrap_or(15432),
                        state: row.get(11)?,
                        created_at_ms: row.get(12)?,
                    })
                },
            )
            .optional()
            .context("query source")
    }

    pub fn list_sources(&self) -> Result<Vec<SourceRecord>> {
        let mut stmt = self.conn.prepare(
            "SELECT name, machine_id, network_id, boot_disk_id, data_disk_id,
                    database, target_relation, pg_user, pg_password,
                    postmaster_start_time, proxy_port, state, created_at_ms
             FROM sources ORDER BY created_at_ms ASC",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok(SourceRecord {
                name: row.get(0)?,
                machine_id: row.get(1)?,
                network_id: row.get(2)?,
                boot_disk_id: row.get(3)?,
                data_disk_id: row.get(4)?,
                database: row.get(5)?,
                target_relation: row.get(6)?,
                pg_user: row.get(7)?,
                pg_password: row.get(8)?,
                postmaster_start_time: row.get(9)?,
                proxy_port: u16::try_from(row.get::<_, i64>(10)?).unwrap_or(15432),
                state: row.get(11)?,
                created_at_ms: row.get(12)?,
            })
        })?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    pub fn set_source_state(&self, name: &str, state: &str) -> Result<()> {
        self.conn.execute(
            "UPDATE sources SET state = ?1 WHERE name = ?2",
            params![state, name],
        )?;
        Ok(())
    }

    pub fn delete_source(&self, name: &str) -> Result<()> {
        self.conn
            .execute("DELETE FROM sources WHERE name = ?1", params![name])?;
        Ok(())
    }

    pub fn upsert_snapshot(&self, rec: &SnapshotRecord) -> Result<()> {
        self.conn.execute(
            "INSERT INTO snapshots (
                 name, source_name, point_id, boot_disk_id, data_disk_id,
                 postmaster_start_time, wal_lsn, resident_buffers_target,
                 pinned, state, created_at_ms
             ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)
             ON CONFLICT(name) DO UPDATE SET
                 point_id=excluded.point_id,
                 boot_disk_id=excluded.boot_disk_id,
                 data_disk_id=excluded.data_disk_id,
                 postmaster_start_time=excluded.postmaster_start_time,
                 wal_lsn=excluded.wal_lsn,
                 resident_buffers_target=excluded.resident_buffers_target,
                 pinned=excluded.pinned,
                 state=excluded.state",
            params![
                rec.name,
                rec.source_name,
                rec.point_id,
                rec.boot_disk_id,
                rec.data_disk_id,
                rec.postmaster_start_time,
                rec.wal_lsn,
                i64::try_from(rec.resident_buffers_target).unwrap_or(i64::MAX),
                i64::from(rec.pinned),
                rec.state,
                rec.created_at_ms,
            ],
        )?;
        Ok(())
    }

    pub fn get_snapshot(&self, name: &str) -> Result<Option<SnapshotRecord>> {
        self.conn
            .query_row(
                "SELECT name, source_name, point_id, boot_disk_id, data_disk_id,
                        postmaster_start_time, wal_lsn, resident_buffers_target,
                        pinned, state, created_at_ms
                 FROM snapshots WHERE name = ?1",
                params![name],
                |row| {
                    Ok(SnapshotRecord {
                        name: row.get(0)?,
                        source_name: row.get(1)?,
                        point_id: row.get(2)?,
                        boot_disk_id: row.get(3)?,
                        data_disk_id: row.get(4)?,
                        postmaster_start_time: row.get(5)?,
                        wal_lsn: row.get(6)?,
                        resident_buffers_target: u64::try_from(row.get::<_, i64>(7)?).unwrap_or(0),
                        pinned: row.get::<_, i64>(8)? != 0,
                        state: row.get(9)?,
                        created_at_ms: row.get(10)?,
                    })
                },
            )
            .optional()
            .context("query snapshot")
    }

    pub fn list_snapshots(&self) -> Result<Vec<SnapshotRecord>> {
        let mut stmt = self.conn.prepare(
            "SELECT name, source_name, point_id, boot_disk_id, data_disk_id,
                    postmaster_start_time, wal_lsn, resident_buffers_target,
                    pinned, state, created_at_ms
             FROM snapshots ORDER BY created_at_ms ASC",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok(SnapshotRecord {
                name: row.get(0)?,
                source_name: row.get(1)?,
                point_id: row.get(2)?,
                boot_disk_id: row.get(3)?,
                data_disk_id: row.get(4)?,
                postmaster_start_time: row.get(5)?,
                wal_lsn: row.get(6)?,
                resident_buffers_target: u64::try_from(row.get::<_, i64>(7)?).unwrap_or(0),
                pinned: row.get::<_, i64>(8)? != 0,
                state: row.get(9)?,
                created_at_ms: row.get(10)?,
            })
        })?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    pub fn delete_snapshot(&self, name: &str) -> Result<()> {
        self.conn
            .execute("DELETE FROM snapshots WHERE name = ?1", params![name])?;
        Ok(())
    }

    pub fn upsert_branch(&self, rec: &BranchRecord) -> Result<()> {
        self.conn.execute(
            "INSERT INTO branches (
                 name, source_name, snapshot_name, machine_id, network_id,
                 boot_disk_id, data_disk_id, proxy_port, state,
                 postmaster_start_time, resident_buffers_target, created_at_ms
             ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12)
             ON CONFLICT(name) DO UPDATE SET
                 machine_id=excluded.machine_id,
                 network_id=excluded.network_id,
                 boot_disk_id=excluded.boot_disk_id,
                 data_disk_id=excluded.data_disk_id,
                 proxy_port=excluded.proxy_port,
                 state=excluded.state,
                 postmaster_start_time=excluded.postmaster_start_time,
                 resident_buffers_target=excluded.resident_buffers_target",
            params![
                rec.name,
                rec.source_name,
                rec.snapshot_name,
                rec.machine_id,
                rec.network_id,
                rec.boot_disk_id,
                rec.data_disk_id,
                i64::from(rec.proxy_port),
                rec.state,
                rec.postmaster_start_time,
                i64::try_from(rec.resident_buffers_target).unwrap_or(i64::MAX),
                rec.created_at_ms,
            ],
        )?;
        Ok(())
    }

    pub fn get_branch(&self, name: &str) -> Result<Option<BranchRecord>> {
        self.conn
            .query_row(
                "SELECT name, source_name, snapshot_name, machine_id, network_id,
                        boot_disk_id, data_disk_id, proxy_port, state,
                        postmaster_start_time, resident_buffers_target, created_at_ms
                 FROM branches WHERE name = ?1",
                params![name],
                |row| {
                    Ok(BranchRecord {
                        name: row.get(0)?,
                        source_name: row.get(1)?,
                        snapshot_name: row.get(2)?,
                        machine_id: row.get(3)?,
                        network_id: row.get(4)?,
                        boot_disk_id: row.get(5)?,
                        data_disk_id: row.get(6)?,
                        proxy_port: u16::try_from(row.get::<_, i64>(7)?).unwrap_or(15433),
                        state: row.get(8)?,
                        postmaster_start_time: row.get(9)?,
                        resident_buffers_target: u64::try_from(row.get::<_, i64>(10)?).unwrap_or(0),
                        created_at_ms: row.get(11)?,
                    })
                },
            )
            .optional()
            .context("query branch")
    }

    pub fn list_branches(&self) -> Result<Vec<BranchRecord>> {
        let mut stmt = self.conn.prepare(
            "SELECT name, source_name, snapshot_name, machine_id, network_id,
                    boot_disk_id, data_disk_id, proxy_port, state,
                    postmaster_start_time, resident_buffers_target, created_at_ms
             FROM branches ORDER BY created_at_ms ASC",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok(BranchRecord {
                name: row.get(0)?,
                source_name: row.get(1)?,
                snapshot_name: row.get(2)?,
                machine_id: row.get(3)?,
                network_id: row.get(4)?,
                boot_disk_id: row.get(5)?,
                data_disk_id: row.get(6)?,
                proxy_port: u16::try_from(row.get::<_, i64>(7)?).unwrap_or(15433),
                state: row.get(8)?,
                postmaster_start_time: row.get(9)?,
                resident_buffers_target: u64::try_from(row.get::<_, i64>(10)?).unwrap_or(0),
                created_at_ms: row.get(11)?,
            })
        })?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    pub fn set_branch_state(&self, name: &str, state: &str) -> Result<()> {
        self.conn.execute(
            "UPDATE branches SET state = ?1 WHERE name = ?2",
            params![state, name],
        )?;
        Ok(())
    }

    pub fn delete_branch(&self, name: &str) -> Result<()> {
        self.conn
            .execute("DELETE FROM branches WHERE name = ?1", params![name])?;
        Ok(())
    }

    pub fn next_free_port(&self, preferred_start: u16) -> Result<u16> {
        let mut used = std::collections::BTreeSet::new();
        for s in self.list_sources()? {
            used.insert(s.proxy_port);
        }
        for b in self.list_branches()? {
            used.insert(b.proxy_port);
        }
        let mut p = preferred_start;
        while used.contains(&p) {
            p = p.checked_add(1).context("exhausted local proxy ports")?;
        }
        Ok(p)
    }

    pub fn list_endpoints(&self) -> Result<Vec<EndpointEntry>> {
        let sources = self.list_sources()?;
        let source_map: std::collections::HashMap<String, &SourceRecord> =
            sources.iter().map(|s| (s.name.clone(), s)).collect();
        let mut out = Vec::new();
        for s in &sources {
            out.push(EndpointEntry {
                name: s.name.clone(),
                kind: "source".to_owned(),
                machine_id: s.machine_id.clone(),
                database: s.database.clone(),
                target_relation: s.target_relation.clone(),
                proxy_port: s.proxy_port,
                state: s.state.clone(),
            });
        }
        for b in self.list_branches()? {
            let (db, rel) = source_map
                .get(&b.source_name)
                .map(|s| (s.database.clone(), s.target_relation.clone()))
                .unwrap_or_else(|| ("bench".to_owned(), "pgbench_accounts".to_owned()));
            out.push(EndpointEntry {
                name: b.name,
                kind: "branch".to_owned(),
                machine_id: b.machine_id,
                database: db,
                target_relation: rel,
                proxy_port: b.proxy_port,
                state: b.state,
            });
        }
        Ok(out)
    }

    pub fn begin_op(&self, op_id: &str, kind: &str, target_name: &str, state: &str) -> Result<()> {
        let resources_json = serde_json::to_string(&OperationResources::default())?;
        self.conn.execute(
            "INSERT INTO operations (op_id, kind, target_name, state, resources_json, error, updated_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, NULL, ?6)",
            params![op_id, kind, target_name, state, resources_json, now_ms()],
        )?;
        Ok(())
    }

    pub fn update_op(
        &self,
        op_id: &str,
        state: &str,
        resources: &OperationResources,
        error: Option<&str>,
    ) -> Result<()> {
        let resources_json = serde_json::to_string(resources)?;
        let changed = self.conn.execute(
            "UPDATE operations SET state = ?1, resources_json = ?2, error = ?3, updated_at_ms = ?4
             WHERE op_id = ?5",
            params![state, resources_json, error, now_ms(), op_id],
        )?;
        anyhow::ensure!(changed == 1, "missing journal operation");
        // Only the opt-in laboratory binary can stop at durable WAL boundaries.
        #[cfg(feature = "fault-injection")]
        if matches!(
            state,
            "POINT_CREATED" | "DISK_ALLOCATED" | "MACHINE_CREATED"
        ) && std::env::var("WARMBRANCH_EXIT_AFTER").as_deref() == Ok(state)
        {
            std::process::exit(86);
        }
        Ok(())
    }

    pub fn list_incomplete_ops(&self) -> Result<Vec<OperationRecord>> {
        let mut stmt = self.conn.prepare(
            "SELECT op_id, kind, target_name, state, resources_json, error, updated_at_ms
             FROM operations
             WHERE state NOT IN ('COMMITTED', 'ROLLED_BACK')
             ORDER BY updated_at_ms ASC",
        )?;
        let rows = stmt.query_map([], |row| {
            let res_str: String = row.get(4)?;
            let resources: OperationResources = serde_json::from_str(&res_str).unwrap_or_default();
            Ok(OperationRecord {
                op_id: row.get(0)?,
                kind: row.get(1)?,
                target_name: row.get(2)?,
                state: row.get(3)?,
                resources,
                error: row.get(5)?,
                updated_at_ms: row.get(6)?,
            })
        })?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    pub fn list_all_ops(&self) -> Result<Vec<OperationRecord>> {
        let mut stmt = self.conn.prepare(
            "SELECT op_id, kind, target_name, state, resources_json, error, updated_at_ms
             FROM operations ORDER BY updated_at_ms DESC LIMIT 25",
        )?;
        let rows = stmt.query_map([], |row| {
            let res_str: String = row.get(4)?;
            let resources: OperationResources = serde_json::from_str(&res_str).unwrap_or_default();
            Ok(OperationRecord {
                op_id: row.get(0)?,
                kind: row.get(1)?,
                target_name: row.get(2)?,
                state: row.get(3)?,
                resources,
                error: row.get(5)?,
                updated_at_ms: row.get(6)?,
            })
        })?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn crash_boundary_keeps_durable_intent() {
        use std::process::Command;
        if let Some(path) = std::env::var_os("WB_CHILD_TEST_DB") {
            let j = Journal::open(std::path::Path::new(&path)).unwrap();
            let state = std::env::var("WARMBRANCH_EXIT_AFTER").unwrap();
            j.begin_op("test", "trial", "fixture", "REQUESTED").unwrap();
            let resources = OperationResources {
                point_ids: if state == "POINT_CREATED" {
                    vec!["point".into()]
                } else {
                    vec![]
                },
                disk_ids: if state != "POINT_CREATED" {
                    vec!["boot".into(), "data".into()]
                } else {
                    vec![]
                },
                machine_ids: if state == "MACHINE_CREATED" {
                    vec!["child".into()]
                } else {
                    vec![]
                },
                ..Default::default()
            };
            j.update_op("test", &state, &resources, None).unwrap();
            return;
        }
        for state in ["POINT_CREATED", "DISK_ALLOCATED", "MACHINE_CREATED"] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("journal.db");
            let status = Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "journal::tests::crash_boundary_keeps_durable_intent",
                ])
                .env("WB_CHILD_TEST_DB", &path)
                .env("WARMBRANCH_EXIT_AFTER", state)
                .output()
                .unwrap()
                .status;
            assert_eq!(
                status.code(),
                Some(if cfg!(feature = "fault-injection") {
                    86
                } else {
                    0
                })
            );
            let journal = Journal::open(&path).unwrap();
            let pending = journal.list_incomplete_ops().unwrap();
            assert_eq!(pending.len(), 1);
            assert_eq!(pending[0].state, state);
            let r = &pending[0].resources;
            assert_eq!(r.point_ids.len(), usize::from(state == "POINT_CREATED"));
            assert_eq!(r.machine_ids.len(), usize::from(state == "MACHINE_CREATED"));
            assert_eq!(
                r.disk_ids.len(),
                if state == "POINT_CREATED" { 0 } else { 2 }
            );
            journal.update_op("test", "ROLLED_BACK", r, None).unwrap();
            assert!(journal.list_incomplete_ops().unwrap().is_empty());
        }
    }

    use super::*;

    #[test]
    fn wal_journal_tracks_lifecycle_and_incomplete_ops() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("warmbranch.db");
        let j = Journal::open(&db).unwrap();

        j.begin_op("op-1", "init-source", "main", "REQUESTED")
            .unwrap();
        let mut res = OperationResources::default();
        res.network_ids.push("net_1".to_owned());
        res.disk_ids.push("dsk_boot".to_owned());
        j.update_op("op-1", "DISK_ALLOCATED", &res, None).unwrap();

        let pending = j.list_incomplete_ops().unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].resources.disk_ids, vec!["dsk_boot"]);

        j.upsert_source(&SourceRecord {
            name: "main".to_owned(),
            machine_id: "mch_1".to_owned(),
            network_id: "net_1".to_owned(),
            boot_disk_id: "dsk_boot".to_owned(),
            data_disk_id: "dsk_data".to_owned(),
            database: "bench".to_owned(),
            target_relation: "pgbench_accounts".to_owned(),
            pg_user: "postgres".to_owned(),
            pg_password: "secret".to_owned(),
            postmaster_start_time: "2026-12-22 15:00:00+00".to_owned(),
            proxy_port: 15432,
            state: "SERVING".to_owned(),
            created_at_ms: 1,
        })
        .unwrap();
        j.update_op("op-1", "COMMITTED", &res, None).unwrap();
        assert!(j.list_incomplete_ops().unwrap().is_empty());

        // Port allocation skips already used ports.
        assert_eq!(j.next_free_port(15432).unwrap(), 15433);

        // Simulate crash mid-branch (kill -9 before COMMITTED).
        j.begin_op("op-crash", "branch", "exp-1", "DISK_ALLOCATED")
            .unwrap();
        let crash_res = OperationResources {
            disk_ids: vec!["dsk_orphan_boot".into(), "dsk_orphan_data".into()],
            ..Default::default()
        };
        j.update_op("op-crash", "DISK_ALLOCATED", &crash_res, None)
            .unwrap();
        drop(j);

        // Reopen journal after simulated process crash.
        let j2 = Journal::open(&db).unwrap();
        let recovered = j2.list_incomplete_ops().unwrap();
        assert_eq!(recovered.len(), 1);
        assert_eq!(recovered[0].op_id, "op-crash");
        assert_eq!(recovered[0].resources.disk_ids.len(), 2);
    }
}
