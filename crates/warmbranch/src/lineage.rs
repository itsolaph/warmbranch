use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::{self, BufRead, IsTerminal, Write};
use std::path::Path;
use std::sync::mpsc::{self, RecvTimeoutError};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Result, anyhow, bail};
use rusqlite::{Connection, OpenFlags, Transaction, TransactionBehavior};

const REFRESH_INTERVAL: Duration = Duration::from_secs(2);
const COMPACT_WIDTH_THRESHOLD: usize = 80;
const DEFAULT_WIDTH: usize = 100;
const MIN_WIDTH: usize = 40;
const MAX_WIDTH: usize = 240;
const MAX_LABEL_CHARS: usize = 64;
const REDACTED: &str = "[redacted]";

pub fn run(path: &Path, once: bool, filter: Option<&str>) -> Result<()> {
    let data = load_journal(path)?;
    let initial_filter = filter
        .map(sanitize_filter_input)
        .filter(|value| !value.is_empty());
    let interactive = !once && io::stdin().is_terminal() && io::stdout().is_terminal();

    if !interactive {
        let width = detect_terminal_width(DEFAULT_WIDTH);
        let opts = RenderOptions {
            width,
            ansi: false,
            interactive: false,
            show_details: false,
            show_help: false,
            compact: width < COMPACT_WIDTH_THRESHOLD,
        };
        let state = DashboardState::new(initial_filter);
        let output = render_dashboard(&data, &state, &opts);
        let mut stdout = io::stdout().lock();
        stdout
            .write_all(output.as_bytes())
            .map_err(|_| anyhow!("failed to write lineage output"))?;
        stdout
            .flush()
            .map_err(|_| anyhow!("failed to flush lineage output"))?;
        return Ok(());
    }

    run_interactive(path, data, initial_filter)
}

#[derive(Debug, Clone)]
struct SourceRow {
    raw_name: String,
    database: String,
    target_relation: String,
    postmaster_start_time: String,
    proxy_port: Option<u16>,
    state: String,
    created_at_ms: i64,
}

#[derive(Debug, Clone)]
struct SnapshotRow {
    raw_name: String,
    raw_source_name: String,
    postmaster_start_time: String,
    wal_lsn: String,
    resident_buffers_target: u64,
    pinned: bool,
    state: String,
    created_at_ms: i64,
}

#[derive(Debug, Clone)]
struct BranchRow {
    raw_name: String,
    raw_source_name: String,
    raw_snapshot_name: String,
    proxy_port: Option<u16>,
    state: String,
    postmaster_start_time: String,
    resident_buffers_target: u64,
    created_at_ms: i64,
}

#[derive(Debug, Clone)]
struct PendingOpRow {
    kind: String,
    raw_target_name: String,
    state: String,
    updated_at_ms: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum NodeKind {
    Source,
    MissingSource,
    Snapshot,
    MissingSnapshot,
    Branch,
    PendingOp,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct NodeKey {
    kind: NodeKind,
    fingerprint: u64,
}

impl NodeKey {
    fn new(kind: NodeKind, raw: &str) -> Self {
        Self {
            kind,
            fingerprint: fnv1a_64(raw.as_bytes()),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Anomaly {
    OrphanMissingSource,
    OrphanMissingSnapshot,
    OrphanMissingBoth,
    ParentMismatch {
        branch_source: String,
        snapshot_source: String,
    },
    OrphanAndMismatch {
        branch_source: String,
        snapshot_source: String,
    },
}

impl Anomaly {
    fn tag(&self) -> &'static str {
        match self {
            Self::OrphanMissingSource | Self::OrphanMissingSnapshot | Self::OrphanMissingBoth => {
                "ORPHAN"
            }
            Self::ParentMismatch { .. } => "MISMATCH",
            Self::OrphanAndMismatch { .. } => "ORPHAN+MISMATCH",
        }
    }

    fn summary(&self) -> String {
        match self {
            Self::OrphanMissingSource => "missing source".to_owned(),
            Self::OrphanMissingSnapshot => "missing snapshot".to_owned(),
            Self::OrphanMissingBoth => "missing source and snapshot".to_owned(),
            Self::ParentMismatch {
                branch_source,
                snapshot_source,
            } => format!("source mismatch: branch={branch_source}, snapshot={snapshot_source}"),
            Self::OrphanAndMismatch {
                branch_source,
                snapshot_source,
            } => format!(
                "missing source and mismatch: branch={branch_source}, snapshot={snapshot_source}"
            ),
        }
    }
}

#[derive(Debug, Clone)]
struct TreeNode {
    key: NodeKey,
    kind: NodeKind,
    label: String,
    state: String,
    database: Option<String>,
    target_relation: Option<String>,
    proxy_port: Option<u16>,
    resident_buffers: Option<u64>,
    pinned: Option<bool>,
    wal_lsn: Option<String>,
    postmaster_start_time: Option<String>,
    postmaster_preserved: Option<bool>,
    created_at_ms: Option<i64>,
    anomaly: Option<Anomaly>,
    attached_ops: Vec<String>,
    children: Vec<TreeNode>,
    direct_match: bool,
    ancestor_context: bool,
}

#[derive(Debug, Clone)]
struct PendingOpItem {
    key: NodeKey,
    kind: String,
    target: String,
    state: String,
    updated_at_ms: i64,
}

#[derive(Debug, Clone)]
struct LineageStats {
    sources: usize,
    snapshots: usize,
    pinned_snapshots: usize,
    branches: usize,
    hibernated_branches: usize,
    pending_ops: usize,
    orphans: usize,
    mismatches: usize,
}

#[derive(Debug, Clone)]
struct LineageData {
    roots: Vec<TreeNode>,
    pending_ops: Vec<PendingOpItem>,
    stats: LineageStats,
    refreshed_at_ms: i64,
}

#[derive(Debug, Clone)]
struct FlatEntry<'a> {
    index: usize,
    prefix: String,
    item: FlatItem<'a>,
}

#[derive(Debug, Clone, Copy)]
enum FlatItem<'a> {
    Node(&'a TreeNode),
    Op(&'a PendingOpItem),
}

#[derive(Debug, Clone)]
struct RenderOptions {
    width: usize,
    ansi: bool,
    interactive: bool,
    show_details: bool,
    show_help: bool,
    compact: bool,
}

#[derive(Debug, Clone)]
struct DashboardState {
    filter: Option<String>,
    selected_index: usize,
    selected_key: Option<NodeKey>,
    show_details: bool,
    force_compact: Option<bool>,
    show_help: bool,
    status_notice: Option<String>,
}

impl DashboardState {
    fn new(filter: Option<String>) -> Self {
        Self {
            filter,
            selected_index: 0,
            selected_key: None,
            show_details: true,
            force_compact: None,
            show_help: false,
            status_notice: None,
        }
    }

    fn sync_selection(&mut self, keys: &[NodeKey]) {
        if keys.is_empty() {
            self.selected_index = 0;
            self.selected_key = None;
            return;
        }
        if let Some(target) = self.selected_key
            && let Some(pos) = keys.iter().position(|k| *k == target)
        {
            self.selected_index = pos;
            return;
        }
        if self.selected_index >= keys.len() {
            self.selected_index = keys.len() - 1;
        }
        self.selected_key = Some(keys[self.selected_index]);
    }

    fn select_at(&mut self, idx: usize, keys: &[NodeKey]) {
        if keys.is_empty() {
            self.selected_index = 0;
            self.selected_key = None;
            return;
        }
        let clamped = idx.min(keys.len() - 1);
        self.selected_index = clamped;
        self.selected_key = Some(keys[clamped]);
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Command {
    Refresh,
    Next,
    Prev,
    First,
    Last,
    SelectIndex(usize),
    ToggleDetails,
    ToggleCompact,
    ToggleHelp,
    SetFilter(String),
    ClearFilter,
    Quit,
    Unknown,
}

enum InputEvent {
    Line(String),
    Eof,
}

struct TerminalGuard {
    active: bool,
}

impl TerminalGuard {
    fn enter() -> Self {
        let mut stdout = io::stdout().lock();
        let active = stdout.write_all(b"\x1b[?1049h").is_ok() && stdout.flush().is_ok();
        Self { active }
    }
}

impl Drop for TerminalGuard {
    fn drop(&mut self) {
        if self.active {
            let mut stdout = io::stdout().lock();
            let _ = stdout.write_all(b"\x1b[0m\x1b[?1049l");
            let _ = stdout.flush();
        }
    }
}

fn run_interactive(
    path: &Path,
    mut data: LineageData,
    initial_filter: Option<String>,
) -> Result<()> {
    let _guard = TerminalGuard::enter();
    let use_color = std::env::var_os("NO_COLOR").is_none_or(|v| v.is_empty());
    let mut state = DashboardState::new(initial_filter);
    let (tx, rx) = mpsc::channel();

    thread::spawn(move || {
        let stdin = io::stdin();
        let mut locked = stdin.lock();
        let mut buf = String::new();
        loop {
            buf.clear();
            match locked.read_line(&mut buf) {
                Ok(0) | Err(_) => {
                    let _ = tx.send(InputEvent::Eof);
                    break;
                }
                Ok(_) => {
                    if tx.send(InputEvent::Line(buf.clone())).is_err() {
                        break;
                    }
                }
            }
        }
    });

    let mut next_refresh = Instant::now() + REFRESH_INTERVAL;

    loop {
        let width = detect_terminal_width(DEFAULT_WIDTH);
        let filtered = apply_filter(&data, state.filter.as_deref());
        let keys = collect_keys(&filtered);
        state.sync_selection(&keys);

        let opts = RenderOptions {
            width,
            ansi: use_color,
            interactive: true,
            show_details: state.show_details,
            show_help: state.show_help,
            compact: state
                .force_compact
                .unwrap_or(width < COMPACT_WIDTH_THRESHOLD),
        };
        let frame = render_filtered(&filtered, &data.stats, data.refreshed_at_ms, &state, &opts);

        {
            let mut stdout = io::stdout().lock();
            let _ = stdout.write_all(b"\x1b[H\x1b[2J");
            stdout
                .write_all(frame.as_bytes())
                .map_err(|_| anyhow!("failed to render lineage frame"))?;
            stdout
                .write_all(b"Command> ")
                .map_err(|_| anyhow!("failed to write command prompt"))?;
            stdout
                .flush()
                .map_err(|_| anyhow!("failed to flush lineage frame"))?;
        }

        let wait = next_refresh.saturating_duration_since(Instant::now());
        match rx.recv_timeout(wait) {
            Ok(InputEvent::Line(line)) => {
                let cmd = parse_command(&line);
                if apply_command(cmd, &mut state, &keys, path, &mut data) {
                    break;
                }
                if Instant::now() >= next_refresh {
                    next_refresh = Instant::now() + REFRESH_INTERVAL;
                }
            }
            Ok(InputEvent::Eof) | Err(RecvTimeoutError::Disconnected) => break,
            Err(RecvTimeoutError::Timeout) => {
                refresh_journal(path, &mut data, &mut state);
                next_refresh = Instant::now() + REFRESH_INTERVAL;
            }
        }
    }

    Ok(())
}

fn apply_command(
    cmd: Command,
    state: &mut DashboardState,
    keys: &[NodeKey],
    path: &Path,
    data: &mut LineageData,
) -> bool {
    state.status_notice = None;
    match cmd {
        Command::Quit => return true,
        Command::Refresh => refresh_journal(path, data, state),
        Command::Next => {
            if !keys.is_empty() {
                let next = (state.selected_index + 1) % keys.len();
                state.select_at(next, keys);
            }
        }
        Command::Prev => {
            if !keys.is_empty() {
                let prev = if state.selected_index == 0 {
                    keys.len() - 1
                } else {
                    state.selected_index - 1
                };
                state.select_at(prev, keys);
            }
        }
        Command::First => state.select_at(0, keys),
        Command::Last => {
            if !keys.is_empty() {
                state.select_at(keys.len() - 1, keys);
            }
        }
        Command::SelectIndex(idx) => {
            if idx < keys.len() {
                state.select_at(idx, keys);
            } else {
                state.status_notice = Some("Selection index out of range.".to_owned());
            }
        }
        Command::ToggleDetails => state.show_details = !state.show_details,
        Command::ToggleCompact => {
            state.force_compact = match state.force_compact {
                None => Some(true),
                Some(true) => Some(false),
                Some(false) => None,
            };
        }
        Command::ToggleHelp => state.show_help = !state.show_help,
        Command::SetFilter(raw) => {
            let cleaned = sanitize_filter_input(&raw);
            if cleaned.is_empty() {
                state.filter = None;
            } else {
                state.filter = Some(cleaned);
            }
        }
        Command::ClearFilter => state.filter = None,
        Command::Unknown => {
            state.status_notice = Some("Unknown command. Enter '?' for help.".to_owned());
        }
    }
    false
}

fn refresh_journal(path: &Path, data: &mut LineageData, state: &mut DashboardState) {
    match load_journal(path) {
        Ok(fresh) => {
            *data = fresh;
            state.status_notice = None;
        }
        Err(_) => {
            state.status_notice =
                Some("Refresh failed: journal temporarily unavailable.".to_owned());
        }
    }
}

fn parse_command(input: &str) -> Command {
    let trimmed = input.trim();
    if trimmed.is_empty() {
        return Command::Refresh;
    }
    if let Some(rest) = trimmed.strip_prefix('/') {
        let q = rest.trim();
        return if q.is_empty() {
            Command::ClearFilter
        } else {
            Command::SetFilter(q.to_owned())
        };
    }
    if trimmed == "G" {
        return Command::Last;
    }
    if let Ok(num) = trimmed.parse::<usize>()
        && num > 0
    {
        return Command::SelectIndex(num - 1);
    }

    let mut parts = trimmed.splitn(2, char::is_whitespace);
    let head = parts.next().unwrap_or("").to_ascii_lowercase();
    let tail = parts.next().map(str::trim).unwrap_or("");

    match head.as_str() {
        "q" | "quit" | "exit" => Command::Quit,
        "j" | "n" | "down" | "next" => Command::Next,
        "k" | "p" | "up" | "prev" => Command::Prev,
        "g" | "top" | "first" => Command::First,
        "end" | "bottom" | "last" => Command::Last,
        "d" | "detail" | "details" => Command::ToggleDetails,
        "w" | "compact" | "narrow" => Command::ToggleCompact,
        "r" | "refresh" | "reload" => Command::Refresh,
        "c" | "clear" => Command::ClearFilter,
        "h" | "?" | "help" => Command::ToggleHelp,
        "f" | "filter" => {
            if tail.is_empty() {
                Command::ClearFilter
            } else {
                Command::SetFilter(tail.to_owned())
            }
        }
        _ => Command::Unknown,
    }
}

fn load_journal(path: &Path) -> Result<LineageData> {
    match std::fs::metadata(path) {
        Ok(meta) if meta.is_file() => {}
        _ => bail!("journal database is unavailable"),
    }

    let flags = OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX;
    let mut conn = Connection::open_with_flags(path, flags)
        .map_err(|_| anyhow!("unable to open journal database"))?;
    let _ = conn.busy_timeout(Duration::from_millis(1000));
    conn.execute_batch("PRAGMA query_only = ON;")
        .map_err(|_| anyhow!("unable to configure read-only journal access"))?;

    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Deferred)
        .map_err(|_| anyhow!("unable to start read transaction on journal"))?;

    let sources = query_sources(&tx)?;
    let snapshots = query_snapshots(&tx)?;
    let branches = query_branches(&tx)?;
    let ops = query_pending_ops(&tx)?;

    tx.finish()
        .map_err(|_| anyhow!("unable to complete read transaction on journal"))?;

    Ok(build_lineage(sources, snapshots, branches, ops, now_ms()))
}

fn query_sources(tx: &Transaction<'_>) -> Result<Vec<SourceRow>> {
    let mut stmt = tx
        .prepare(
            "SELECT name, database, target_relation, postmaster_start_time, proxy_port, state, created_at_ms
             FROM sources
             ORDER BY created_at_ms ASC, name ASC",
        )
        .map_err(|_| anyhow!("journal schema is unavailable or invalid"))?;
    let rows = stmt
        .query_map([], |row| {
            let port_raw: i64 = row.get(4)?;
            Ok(SourceRow {
                raw_name: row.get(0)?,
                database: row.get(1)?,
                target_relation: row.get(2)?,
                postmaster_start_time: row.get(3)?,
                proxy_port: u16::try_from(port_raw).ok(),
                state: row.get(5)?,
                created_at_ms: row.get(6)?,
            })
        })
        .map_err(|_| anyhow!("failed to read sources from journal"))?;

    let mut out = Vec::new();
    for row in rows {
        out.push(row.map_err(|_| anyhow!("failed to decode source record"))?);
    }
    Ok(out)
}

fn query_snapshots(tx: &Transaction<'_>) -> Result<Vec<SnapshotRow>> {
    let mut stmt = tx
        .prepare(
            "SELECT name, source_name, postmaster_start_time, wal_lsn, resident_buffers_target, pinned, state, created_at_ms
             FROM snapshots
             ORDER BY created_at_ms ASC, name ASC",
        )
        .map_err(|_| anyhow!("journal schema is unavailable or invalid"))?;
    let rows = stmt
        .query_map([], |row| {
            let bufs_raw: i64 = row.get(4)?;
            let pinned_raw: i64 = row.get(5)?;
            Ok(SnapshotRow {
                raw_name: row.get(0)?,
                raw_source_name: row.get(1)?,
                postmaster_start_time: row.get(2)?,
                wal_lsn: row.get(3)?,
                resident_buffers_target: u64::try_from(bufs_raw).unwrap_or(0),
                pinned: pinned_raw != 0,
                state: row.get(6)?,
                created_at_ms: row.get(7)?,
            })
        })
        .map_err(|_| anyhow!("failed to read snapshots from journal"))?;

    let mut out = Vec::new();
    for row in rows {
        out.push(row.map_err(|_| anyhow!("failed to decode snapshot record"))?);
    }
    Ok(out)
}

fn query_branches(tx: &Transaction<'_>) -> Result<Vec<BranchRow>> {
    let mut stmt = tx
        .prepare(
            "SELECT name, source_name, snapshot_name, proxy_port, state, postmaster_start_time, resident_buffers_target, created_at_ms
             FROM branches
             ORDER BY created_at_ms ASC, name ASC",
        )
        .map_err(|_| anyhow!("journal schema is unavailable or invalid"))?;
    let rows = stmt
        .query_map([], |row| {
            let port_raw: i64 = row.get(3)?;
            let bufs_raw: i64 = row.get(6)?;
            Ok(BranchRow {
                raw_name: row.get(0)?,
                raw_source_name: row.get(1)?,
                raw_snapshot_name: row.get(2)?,
                proxy_port: u16::try_from(port_raw).ok(),
                state: row.get(4)?,
                postmaster_start_time: row.get(5)?,
                resident_buffers_target: u64::try_from(bufs_raw).unwrap_or(0),
                created_at_ms: row.get(7)?,
            })
        })
        .map_err(|_| anyhow!("failed to read branches from journal"))?;

    let mut out = Vec::new();
    for row in rows {
        out.push(row.map_err(|_| anyhow!("failed to decode branch record"))?);
    }
    Ok(out)
}

fn query_pending_ops(tx: &Transaction<'_>) -> Result<Vec<PendingOpRow>> {
    let mut stmt = tx
        .prepare(
            "SELECT kind, target_name, state, updated_at_ms
             FROM operations
             WHERE state NOT IN ('COMMITTED', 'ROLLED_BACK')
             ORDER BY updated_at_ms ASC",
        )
        .map_err(|_| anyhow!("journal schema is unavailable or invalid"))?;
    let rows = stmt
        .query_map([], |row| {
            Ok(PendingOpRow {
                kind: row.get(0)?,
                raw_target_name: row.get(1)?,
                state: row.get(2)?,
                updated_at_ms: row.get(3)?,
            })
        })
        .map_err(|_| anyhow!("failed to read pending operations from journal"))?;

    let mut out = Vec::new();
    for row in rows {
        out.push(row.map_err(|_| anyhow!("failed to decode operation record"))?);
    }
    Ok(out)
}

fn build_lineage(
    sources: Vec<SourceRow>,
    snapshots: Vec<SnapshotRow>,
    branches: Vec<BranchRow>,
    ops: Vec<PendingOpRow>,
    refreshed_at_ms: i64,
) -> LineageData {
    let source_names: HashSet<String> = sources.iter().map(|s| s.raw_name.clone()).collect();
    let snapshot_names: HashSet<String> = snapshots.iter().map(|s| s.raw_name.clone()).collect();

    let mut ops_by_target: HashMap<String, Vec<String>> = HashMap::new();
    let mut pending_items = Vec::with_capacity(ops.len());
    for (idx, op) in ops.iter().enumerate() {
        let kind = sanitize_label(&op.kind);
        let target = sanitize_label(&op.raw_target_name);
        let state = sanitize_label(&op.state);
        ops_by_target
            .entry(op.raw_target_name.clone())
            .or_default()
            .push(format!("{kind}:{state}"));
        let key_seed = format!(
            "{idx}:{}:{}:{}",
            op.kind, op.raw_target_name, op.updated_at_ms
        );
        pending_items.push(PendingOpItem {
            key: NodeKey::new(NodeKind::PendingOp, &key_seed),
            kind,
            target,
            state,
            updated_at_ms: op.updated_at_ms,
        });
    }

    let mut snaps_by_source: HashMap<String, Vec<&SnapshotRow>> = HashMap::new();
    let mut orphan_snaps_by_source: BTreeMap<String, Vec<&SnapshotRow>> = BTreeMap::new();
    for snap in &snapshots {
        if source_names.contains(&snap.raw_source_name) {
            snaps_by_source
                .entry(snap.raw_source_name.clone())
                .or_default()
                .push(snap);
        } else {
            orphan_snaps_by_source
                .entry(snap.raw_source_name.clone())
                .or_default()
                .push(snap);
        }
    }

    let mut branches_by_snap: HashMap<String, Vec<&BranchRow>> = HashMap::new();
    let mut orphan_branches_known_src: HashMap<String, BTreeMap<String, Vec<&BranchRow>>> =
        HashMap::new();
    let mut orphan_branches_missing_src: BTreeMap<String, BTreeMap<String, Vec<&BranchRow>>> =
        BTreeMap::new();

    for branch in &branches {
        if snapshot_names.contains(&branch.raw_snapshot_name) {
            branches_by_snap
                .entry(branch.raw_snapshot_name.clone())
                .or_default()
                .push(branch);
        } else if source_names.contains(&branch.raw_source_name) {
            orphan_branches_known_src
                .entry(branch.raw_source_name.clone())
                .or_default()
                .entry(branch.raw_snapshot_name.clone())
                .or_default()
                .push(branch);
        } else {
            orphan_branches_missing_src
                .entry(branch.raw_source_name.clone())
                .or_default()
                .entry(branch.raw_snapshot_name.clone())
                .or_default()
                .push(branch);
        }
    }

    let mut stats = LineageStats {
        sources: sources.len(),
        snapshots: snapshots.len(),
        pinned_snapshots: snapshots.iter().filter(|s| s.pinned).count(),
        branches: branches.len(),
        hibernated_branches: branches
            .iter()
            .filter(|b| b.state.eq_ignore_ascii_case("HIBERNATED"))
            .count(),
        pending_ops: pending_items.len(),
        orphans: 0,
        mismatches: 0,
    };

    let mut roots = Vec::new();

    for src in &sources {
        let mut children = Vec::new();
        if let Some(snaps) = snaps_by_source.get(&src.raw_name) {
            for snap in snaps {
                children.push(build_snapshot_node(
                    snap,
                    false,
                    &branches_by_snap,
                    &ops_by_target,
                    &mut stats,
                ));
            }
        }
        if let Some(missing_snaps) = orphan_branches_known_src.get(&src.raw_name) {
            for (missing_snap_raw, brs) in missing_snaps {
                children.push(build_missing_snapshot_node(
                    &src.raw_name,
                    missing_snap_raw,
                    brs,
                    false,
                    &ops_by_target,
                    &mut stats,
                ));
            }
        }

        roots.push(TreeNode {
            key: NodeKey::new(NodeKind::Source, &src.raw_name),
            kind: NodeKind::Source,
            label: sanitize_label(&src.raw_name),
            state: sanitize_label(&src.state),
            database: Some(sanitize_label(&src.database)),
            target_relation: Some(sanitize_label(&src.target_relation)),
            proxy_port: src.proxy_port,
            resident_buffers: None,
            pinned: None,
            wal_lsn: None,
            postmaster_start_time: Some(sanitize_timestamp(&src.postmaster_start_time)),
            postmaster_preserved: None,
            created_at_ms: Some(src.created_at_ms),
            anomaly: None,
            attached_ops: ops_by_target
                .get(&src.raw_name)
                .cloned()
                .unwrap_or_default(),
            children,
            direct_match: false,
            ancestor_context: false,
        });
    }

    let mut missing_source_keys: BTreeMap<String, ()> = BTreeMap::new();
    for k in orphan_snaps_by_source.keys() {
        missing_source_keys.insert(k.clone(), ());
    }
    for k in orphan_branches_missing_src.keys() {
        missing_source_keys.insert(k.clone(), ());
    }

    for missing_src_raw in missing_source_keys.keys() {
        let mut children = Vec::new();
        if let Some(snaps) = orphan_snaps_by_source.get(missing_src_raw) {
            for snap in snaps {
                children.push(build_snapshot_node(
                    snap,
                    true,
                    &branches_by_snap,
                    &ops_by_target,
                    &mut stats,
                ));
            }
        }
        if let Some(missing_snaps) = orphan_branches_missing_src.get(missing_src_raw) {
            for (missing_snap_raw, brs) in missing_snaps {
                children.push(build_missing_snapshot_node(
                    missing_src_raw,
                    missing_snap_raw,
                    brs,
                    true,
                    &ops_by_target,
                    &mut stats,
                ));
            }
        }

        roots.push(TreeNode {
            key: NodeKey::new(NodeKind::MissingSource, missing_src_raw),
            kind: NodeKind::MissingSource,
            label: sanitize_label(missing_src_raw),
            state: "MISSING".to_owned(),
            database: None,
            target_relation: None,
            proxy_port: None,
            resident_buffers: None,
            pinned: None,
            wal_lsn: None,
            postmaster_start_time: None,
            postmaster_preserved: None,
            created_at_ms: None,
            anomaly: Some(Anomaly::OrphanMissingSource),
            attached_ops: Vec::new(),
            children,
            direct_match: false,
            ancestor_context: false,
        });
    }

    LineageData {
        roots,
        pending_ops: pending_items,
        stats,
        refreshed_at_ms,
    }
}

fn build_snapshot_node(
    snap: &SnapshotRow,
    orphan_source: bool,
    branches_by_snap: &HashMap<String, Vec<&BranchRow>>,
    ops_by_target: &HashMap<String, Vec<String>>,
    stats: &mut LineageStats,
) -> TreeNode {
    let snap_anomaly = if orphan_source {
        stats.orphans += 1;
        Some(Anomaly::OrphanMissingSource)
    } else {
        None
    };

    let mut branch_nodes = Vec::new();
    if let Some(brs) = branches_by_snap.get(&snap.raw_name) {
        for br in brs {
            let mismatch = br.raw_source_name != snap.raw_source_name;
            let br_anomaly = match (orphan_source, mismatch) {
                (true, true) => {
                    stats.orphans += 1;
                    stats.mismatches += 1;
                    Some(Anomaly::OrphanAndMismatch {
                        branch_source: sanitize_label(&br.raw_source_name),
                        snapshot_source: sanitize_label(&snap.raw_source_name),
                    })
                }
                (true, false) => {
                    stats.orphans += 1;
                    Some(Anomaly::OrphanMissingSource)
                }
                (false, true) => {
                    stats.mismatches += 1;
                    Some(Anomaly::ParentMismatch {
                        branch_source: sanitize_label(&br.raw_source_name),
                        snapshot_source: sanitize_label(&snap.raw_source_name),
                    })
                }
                (false, false) => None,
            };

            let pm_preserved = if !br.postmaster_start_time.trim().is_empty()
                && !snap.postmaster_start_time.trim().is_empty()
            {
                Some(br.postmaster_start_time.trim() == snap.postmaster_start_time.trim())
            } else {
                None
            };

            branch_nodes.push(TreeNode {
                key: NodeKey::new(NodeKind::Branch, &br.raw_name),
                kind: NodeKind::Branch,
                label: sanitize_label(&br.raw_name),
                state: sanitize_label(&br.state),
                database: None,
                target_relation: None,
                proxy_port: br.proxy_port,
                resident_buffers: Some(br.resident_buffers_target),
                pinned: None,
                wal_lsn: None,
                postmaster_start_time: Some(sanitize_timestamp(&br.postmaster_start_time)),
                postmaster_preserved: pm_preserved,
                created_at_ms: Some(br.created_at_ms),
                anomaly: br_anomaly,
                attached_ops: ops_by_target.get(&br.raw_name).cloned().unwrap_or_default(),
                children: Vec::new(),
                direct_match: false,
                ancestor_context: false,
            });
        }
    }

    TreeNode {
        key: NodeKey::new(NodeKind::Snapshot, &snap.raw_name),
        kind: NodeKind::Snapshot,
        label: sanitize_label(&snap.raw_name),
        state: sanitize_label(&snap.state),
        database: None,
        target_relation: None,
        proxy_port: None,
        resident_buffers: Some(snap.resident_buffers_target),
        pinned: Some(snap.pinned),
        wal_lsn: Some(sanitize_wal_lsn(&snap.wal_lsn)),
        postmaster_start_time: Some(sanitize_timestamp(&snap.postmaster_start_time)),
        postmaster_preserved: None,
        created_at_ms: Some(snap.created_at_ms),
        anomaly: snap_anomaly,
        attached_ops: ops_by_target
            .get(&snap.raw_name)
            .cloned()
            .unwrap_or_default(),
        children: branch_nodes,
        direct_match: false,
        ancestor_context: false,
    }
}

fn build_missing_snapshot_node(
    parent_src_raw: &str,
    missing_snap_raw: &str,
    brs: &[&BranchRow],
    source_missing: bool,
    ops_by_target: &HashMap<String, Vec<String>>,
    stats: &mut LineageStats,
) -> TreeNode {
    let mut children = Vec::with_capacity(brs.len());
    for br in brs {
        stats.orphans += 1;
        let anomaly = if source_missing {
            Anomaly::OrphanMissingBoth
        } else {
            Anomaly::OrphanMissingSnapshot
        };
        children.push(TreeNode {
            key: NodeKey::new(NodeKind::Branch, &br.raw_name),
            kind: NodeKind::Branch,
            label: sanitize_label(&br.raw_name),
            state: sanitize_label(&br.state),
            database: None,
            target_relation: None,
            proxy_port: br.proxy_port,
            resident_buffers: Some(br.resident_buffers_target),
            pinned: None,
            wal_lsn: None,
            postmaster_start_time: Some(sanitize_timestamp(&br.postmaster_start_time)),
            postmaster_preserved: None,
            created_at_ms: Some(br.created_at_ms),
            anomaly: Some(anomaly),
            attached_ops: ops_by_target.get(&br.raw_name).cloned().unwrap_or_default(),
            children: Vec::new(),
            direct_match: false,
            ancestor_context: false,
        });
    }

    let seed = format!("{parent_src_raw}\0{missing_snap_raw}");
    TreeNode {
        key: NodeKey::new(NodeKind::MissingSnapshot, &seed),
        kind: NodeKind::MissingSnapshot,
        label: sanitize_label(missing_snap_raw),
        state: "MISSING".to_owned(),
        database: None,
        target_relation: None,
        proxy_port: None,
        resident_buffers: None,
        pinned: None,
        wal_lsn: None,
        postmaster_start_time: None,
        postmaster_preserved: None,
        created_at_ms: None,
        anomaly: Some(if source_missing {
            Anomaly::OrphanMissingBoth
        } else {
            Anomaly::OrphanMissingSnapshot
        }),
        attached_ops: Vec::new(),
        children,
        direct_match: false,
        ancestor_context: false,
    }
}

struct FilteredView {
    roots: Vec<TreeNode>,
    pending_ops: Vec<PendingOpItem>,
    direct_matches: usize,
}

fn apply_filter(data: &LineageData, filter: Option<&str>) -> FilteredView {
    let query = filter
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| !s.is_empty());

    let Some(q) = query else {
        return FilteredView {
            roots: data.roots.clone(),
            pending_ops: data.pending_ops.clone(),
            direct_matches: 0,
        };
    };

    let mut direct_matches = 0;
    let mut roots = Vec::new();
    for root in &data.roots {
        if let Some(kept) = filter_node(root, &q, &mut direct_matches) {
            roots.push(kept);
        }
    }

    let mut pending_ops = Vec::new();
    for op in &data.pending_ops {
        if op_matches_query(op, &q) {
            direct_matches += 1;
            pending_ops.push(op.clone());
        }
    }

    FilteredView {
        roots,
        pending_ops,
        direct_matches,
    }
}

fn filter_node(node: &TreeNode, q: &str, direct_matches: &mut usize) -> Option<TreeNode> {
    let mut kept_children = Vec::new();
    for child in &node.children {
        if let Some(kept) = filter_node(child, q, direct_matches) {
            kept_children.push(kept);
        }
    }

    let self_match = node_matches_query(node, q);
    if self_match {
        *direct_matches += 1;
    }

    if self_match || !kept_children.is_empty() {
        let mut cloned = node.clone();
        cloned.children = kept_children;
        cloned.direct_match = self_match;
        cloned.ancestor_context = !self_match;
        Some(cloned)
    } else {
        None
    }
}

fn node_matches_query(node: &TreeNode, q: &str) -> bool {
    let kind_name = match node.kind {
        NodeKind::Source => "source",
        NodeKind::MissingSource => "orphan missing source",
        NodeKind::Snapshot => "snapshot",
        NodeKind::MissingSnapshot => "orphan missing snapshot",
        NodeKind::Branch => "branch",
        NodeKind::PendingOp => "pending operation",
    };

    if contains_ci(&node.label, q) || contains_ci(&node.state, q) || contains_ci(kind_name, q) {
        return true;
    }
    if node.database.as_deref().is_some_and(|v| contains_ci(v, q)) {
        return true;
    }
    if node
        .target_relation
        .as_deref()
        .is_some_and(|v| contains_ci(v, q))
    {
        return true;
    }
    if node.proxy_port.is_some_and(|p| p.to_string().contains(q)) {
        return true;
    }
    if node.wal_lsn.as_deref().is_some_and(|v| contains_ci(v, q)) {
        return true;
    }
    if let Some(pinned) = node.pinned {
        let pin_str = if pinned { "pinned" } else { "unpinned" };
        if contains_ci(pin_str, q) {
            return true;
        }
    }
    if let Some(ref anomaly) = node.anomaly
        && (contains_ci(anomaly.tag(), q) || contains_ci(&anomaly.summary(), q))
    {
        return true;
    }
    node.attached_ops.iter().any(|op| contains_ci(op, q))
}

fn op_matches_query(op: &PendingOpItem, q: &str) -> bool {
    contains_ci(&op.kind, q)
        || contains_ci(&op.target, q)
        || contains_ci(&op.state, q)
        || contains_ci("pending op operation", q)
}

fn contains_ci(haystack: &str, needle_lower: &str) -> bool {
    haystack.to_ascii_lowercase().contains(needle_lower)
}

fn collect_keys(view: &FilteredView) -> Vec<NodeKey> {
    let mut keys = Vec::new();
    for root in &view.roots {
        collect_node_keys(root, &mut keys);
    }
    for op in &view.pending_ops {
        keys.push(op.key);
    }
    keys
}

fn collect_node_keys(node: &TreeNode, out: &mut Vec<NodeKey>) {
    out.push(node.key);
    for child in &node.children {
        collect_node_keys(child, out);
    }
}

fn flatten_entries<'a>(view: &'a FilteredView, compact: bool) -> Vec<FlatEntry<'a>> {
    let mut entries = Vec::new();
    for root in &view.roots {
        flatten_node(root, "", true, true, compact, &mut entries);
    }
    for op in &view.pending_ops {
        let index = entries.len();
        entries.push(FlatEntry {
            index,
            prefix: String::new(),
            item: FlatItem::Op(op),
        });
    }
    entries
}

fn flatten_node<'a>(
    node: &'a TreeNode,
    ancestor_prefix: &str,
    is_root: bool,
    is_last: bool,
    compact: bool,
    out: &mut Vec<FlatEntry<'a>>,
) {
    let prefix = if is_root {
        String::new()
    } else if compact {
        let branch = if is_last { "`-" } else { "|-" };
        format!("{ancestor_prefix}{branch}")
    } else {
        let branch = if is_last { "`-- " } else { "|-- " };
        format!("{ancestor_prefix}{branch}")
    };

    let index = out.len();
    out.push(FlatEntry {
        index,
        prefix,
        item: FlatItem::Node(node),
    });

    let child_prefix = if is_root {
        if compact { " " } else { "  " }.to_owned()
    } else if compact {
        let seg = if is_last { "  " } else { "| " };
        format!("{ancestor_prefix}{seg}")
    } else {
        let seg = if is_last { "    " } else { "|   " };
        format!("{ancestor_prefix}{seg}")
    };

    let count = node.children.len();
    for (idx, child) in node.children.iter().enumerate() {
        flatten_node(child, &child_prefix, false, idx + 1 == count, compact, out);
    }
}

fn render_dashboard(data: &LineageData, state: &DashboardState, opts: &RenderOptions) -> String {
    let filtered = apply_filter(data, state.filter.as_deref());
    render_filtered(&filtered, &data.stats, data.refreshed_at_ms, state, opts)
}

fn render_filtered(
    view: &FilteredView,
    stats: &LineageStats,
    refreshed_at_ms: i64,
    state: &DashboardState,
    opts: &RenderOptions,
) -> String {
    let mut lines = Vec::new();
    let rule = "-".repeat(opts.width.min(120));

    // Header
    if opts.compact {
        let title = if opts.interactive {
            "WarmBranch Lineage (compact)"
        } else {
            "WarmBranch Lineage"
        };
        lines.push(style(title, Style::Bold, opts.ansi));

        let mut summary = format!(
            "Src:{} Snap:{}({}p) Br:{} Ops:{}",
            stats.sources,
            stats.snapshots,
            stats.pinned_snapshots,
            stats.branches,
            stats.pending_ops
        );
        if stats.orphans > 0 || stats.mismatches > 0 {
            summary.push_str(&format!(" Warn:{}o/{}m", stats.orphans, stats.mismatches));
        }
        lines.push(summary);

        if let Some(ref flt) = state.filter {
            lines.push(format!(
                "Filter: \"{}\" ({} match{})",
                flt,
                view.direct_matches,
                if view.direct_matches == 1 { "" } else { "es" }
            ));
        }
    } else {
        let mut header = format!(
            "{}  |  Sources: {}  Snapshots: {} ({} pinned)  Branches: {}",
            style("WarmBranch Lineage", Style::Bold, opts.ansi),
            stats.sources,
            stats.snapshots,
            stats.pinned_snapshots,
            stats.branches
        );
        if stats.hibernated_branches > 0 {
            header.push_str(&format!(" ({} hibernated)", stats.hibernated_branches));
        }
        header.push_str(&format!("  Pending Ops: {}", stats.pending_ops));
        if stats.orphans > 0 || stats.mismatches > 0 {
            let warn_text = format!(
                "Anomalies: {} orphan, {} mismatch",
                stats.orphans, stats.mismatches
            );
            header.push_str(&format!("  {}", style(&warn_text, Style::Red, opts.ansi)));
        }
        lines.push(header);

        let filter_desc = match state.filter {
            Some(ref flt) => format!(
                "\"{}\" ({} match{})",
                flt,
                view.direct_matches,
                if view.direct_matches == 1 { "" } else { "es" }
            ),
            None => "none".to_owned(),
        };
        let mode_desc = if opts.interactive {
            format!("live ({}s)", REFRESH_INTERVAL.as_secs())
        } else {
            "snapshot".to_owned()
        };
        lines.push(format!(
            "Filter: {filter_desc}  |  Refreshed: {}  |  Mode: {mode_desc}",
            format_epoch_ms(refreshed_at_ms)
        ));
    }

    if let Some(ref notice) = state.status_notice {
        lines.push(style(notice, Style::Yellow, opts.ansi));
    }

    lines.push(rule.clone());

    let entries = flatten_entries(view, opts.compact);
    let tree_count = entries
        .iter()
        .filter(|e| matches!(e.item, FlatItem::Node(_)))
        .count();

    if entries.is_empty() {
        if let Some(ref flt) = state.filter {
            lines.push(format!("No lineage entries match filter \"{flt}\"."));
        } else {
            lines.push(
                "No sources, snapshots, branches, or pending operations recorded.".to_owned(),
            );
        }
    } else {
        lines.push(style("LINEAGE TREE", Style::Bold, opts.ansi));
        if tree_count == 0 {
            lines.push("  (no matching lineage nodes)".to_owned());
        } else {
            for entry in entries.iter().take(tree_count) {
                if let FlatItem::Node(node) = entry.item {
                    let selected = opts.interactive && entry.index == state.selected_index;
                    lines.push(render_tree_row(entry, node, selected, opts));
                }
            }
        }

        if entries.len() > tree_count {
            lines.push(String::new());
            lines.push(style("PENDING OPERATIONS", Style::Bold, opts.ansi));
            for entry in entries.iter().skip(tree_count) {
                if let FlatItem::Op(op) = entry.item {
                    let selected = opts.interactive && entry.index == state.selected_index;
                    lines.push(render_op_row(entry, op, selected, opts));
                }
            }
        } else if !opts.compact && state.filter.is_none() {
            lines.push(String::new());
            lines.push("Pending Operations: none".to_owned());
        }
    }

    if opts.show_details && !entries.is_empty() {
        let idx = state.selected_index.min(entries.len() - 1);
        lines.push(rule.clone());
        render_details(&entries[idx], opts, &mut lines);
    }

    if opts.show_help {
        lines.push(rule.clone());
        lines.push(style("COMMANDS", Style::Bold, opts.ansi));
        lines.push(
            "  j/k or n/p : move down/up     g/G or # : jump first/last/item number".to_owned(),
        );
        lines.push("  /text or f : filter (keeps ancestors)   c : clear filter".to_owned());
        lines.push(
            "  d : toggle details   w : toggle compact   r/Enter : refresh   q : quit".to_owned(),
        );
    }

    if opts.interactive {
        lines.push(rule);
        let footer = if opts.compact {
            "Cmd: j/k # d /flt c r w q ?"
        } else {
            "Commands: [j/k] move  [#] select  [d] details  [/text] filter  [c] clear  [r] refresh  [w] compact  [?] help  [q] quit"
        };
        lines.push(style(footer, Style::Dim, opts.ansi));
    }

    let mut out = String::new();
    for line in lines {
        let fitted = if opts.compact || opts.interactive {
            truncate_visible(&line, opts.width)
        } else {
            line
        };
        out.push_str(&fitted);
        out.push('\n');
    }
    out
}

fn render_tree_row(
    entry: &FlatEntry<'_>,
    node: &TreeNode,
    selected: bool,
    opts: &RenderOptions,
) -> String {
    let marker = if opts.interactive {
        let num = entry.index + 1;
        if selected {
            style(&format!(">{num:>2}. "), Style::Selected, opts.ansi)
        } else {
            format!(" {num:>2}. ")
        }
    } else {
        String::new()
    };

    let kind_badge = match (node.kind, opts.compact) {
        (NodeKind::Source, true) => "S",
        (NodeKind::Source, false) => "[SRC]",
        (NodeKind::MissingSource, true) => "S?",
        (NodeKind::MissingSource, false) => "[MISSING-SRC]",
        (NodeKind::Snapshot, true) => "P",
        (NodeKind::Snapshot, false) => "[SNAP]",
        (NodeKind::MissingSnapshot, true) => "P?",
        (NodeKind::MissingSnapshot, false) => "[MISSING-SNAP]",
        (NodeKind::Branch, true) => "B",
        (NodeKind::Branch, false) => "[BR]",
        (NodeKind::PendingOp, true) => "O",
        (NodeKind::PendingOp, false) => "[OP]",
    };

    let state_styled = style(
        &format!("[{}]", node.state),
        state_style(&node.state),
        opts.ansi,
    );
    let label_styled = if node.ancestor_context {
        style(&node.label, Style::Dim, opts.ansi)
    } else if selected || node.direct_match {
        style(&node.label, Style::Bold, opts.ansi)
    } else {
        node.label.clone()
    };

    let mut parts = Vec::new();
    parts.push(format!(
        "{marker}{}{kind_badge} {label_styled} {state_styled}",
        entry.prefix
    ));

    if let Some(port) = node.proxy_port {
        if opts.compact {
            parts.push(format!(":{port}"));
        } else {
            parts.push(format!("port :{port}"));
        }
    }

    if let Some(pinned) = node.pinned {
        if opts.compact {
            if pinned {
                parts.push(style("pin", Style::Cyan, opts.ansi));
            }
        } else if pinned {
            parts.push(style("pinned", Style::Cyan, opts.ansi));
        } else {
            parts.push("unpinned".to_owned());
        }
    }

    if let Some(bufs) = node.resident_buffers {
        if opts.compact {
            parts.push(format!("{bufs}b"));
        } else {
            parts.push(format!("buf={bufs} ({})", format_buffers_mib(bufs)));
        }
    }

    if !opts.compact {
        if let (Some(db), Some(rel)) = (&node.database, &node.target_relation) {
            parts.push(format!("db={db} rel={rel}"));
        }
        if let Some(ref lsn) = node.wal_lsn {
            parts.push(format!("lsn={lsn}"));
        }
        if let Some(preserved) = node.postmaster_preserved {
            if preserved {
                parts.push(style("pm=preserved", Style::Green, opts.ansi));
            } else {
                parts.push(style("pm=restarted", Style::Yellow, opts.ansi));
            }
        }
    }

    if let Some(ref anomaly) = node.anomaly {
        let tag = style(&format!("[{}]", anomaly.tag()), Style::Red, opts.ansi);
        if opts.compact {
            parts.push(tag);
        } else {
            parts.push(format!("{tag} ({})", anomaly.summary()));
        }
    }

    if !node.attached_ops.is_empty() {
        let op_summary = format!("[OP: {}]", node.attached_ops.join(", "));
        parts.push(style(&op_summary, Style::Yellow, opts.ansi));
    }

    if node.ancestor_context && !opts.compact {
        parts.push(style("(ancestor)", Style::Dim, opts.ansi));
    }

    parts.join(" ")
}

fn render_op_row(
    entry: &FlatEntry<'_>,
    op: &PendingOpItem,
    selected: bool,
    opts: &RenderOptions,
) -> String {
    let marker = if opts.interactive {
        let num = entry.index + 1;
        if selected {
            style(&format!(">{num:>2}. "), Style::Selected, opts.ansi)
        } else {
            format!(" {num:>2}. ")
        }
    } else {
        "  ".to_owned()
    };

    let state_styled = style(
        &format!("[{}]", op.state),
        state_style(&op.state),
        opts.ansi,
    );
    if opts.compact {
        format!("{marker}OP {} {} {state_styled}", op.kind, op.target)
    } else {
        format!(
            "{marker}[OP] kind={} target={} {state_styled} updated={}",
            op.kind,
            op.target,
            format_epoch_ms(op.updated_at_ms)
        )
    }
}

fn render_details(entry: &FlatEntry<'_>, opts: &RenderOptions, lines: &mut Vec<String>) {
    let num = entry.index + 1;
    match entry.item {
        FlatItem::Node(node) => {
            let kind_title = match node.kind {
                NodeKind::Source => "Source",
                NodeKind::MissingSource => "Missing Source",
                NodeKind::Snapshot => "Snapshot",
                NodeKind::MissingSnapshot => "Missing Snapshot",
                NodeKind::Branch => "Branch",
                NodeKind::PendingOp => "Pending Op",
            };
            lines.push(style(
                &format!("DETAILS (#{num}: {kind_title} {})", node.label),
                Style::Bold,
                opts.ansi,
            ));

            let mut line1 = format!("  State: {}", node.state);
            if let Some(port) = node.proxy_port {
                line1.push_str(&format!("  |  Proxy Port: {port}"));
            }
            if let Some(pinned) = node.pinned {
                line1.push_str(&format!(
                    "  |  Pinned: {}",
                    if pinned { "yes" } else { "no" }
                ));
            }
            lines.push(line1);

            if let (Some(db), Some(rel)) = (&node.database, &node.target_relation) {
                lines.push(format!("  Database: {db}  |  Relation: {rel}"));
            }
            if let Some(bufs) = node.resident_buffers {
                let mut buf_line =
                    format!("  Resident Buffers: {bufs} ({})", format_buffers_mib(bufs));
                if let Some(ref lsn) = node.wal_lsn {
                    buf_line.push_str(&format!("  |  WAL LSN: {lsn}"));
                }
                lines.push(buf_line);
            }
            if let Some(ref pm) = node.postmaster_start_time {
                let mut pm_line = format!("  Postmaster Start: {pm}");
                if let Some(preserved) = node.postmaster_preserved {
                    pm_line.push_str(if preserved {
                        " (preserved from snapshot)"
                    } else {
                        " (differs from snapshot)"
                    });
                }
                lines.push(pm_line);
            }
            if let Some(created) = node.created_at_ms {
                lines.push(format!("  Created: {}", format_epoch_ms(created)));
            }
            if let Some(ref anomaly) = node.anomaly {
                lines.push(style(
                    &format!(
                        "  Lineage Warning: {} ({})",
                        anomaly.tag(),
                        anomaly.summary()
                    ),
                    Style::Red,
                    opts.ansi,
                ));
            }
            if !node.attached_ops.is_empty() {
                lines.push(style(
                    &format!("  Pending Ops: {}", node.attached_ops.join(", ")),
                    Style::Yellow,
                    opts.ansi,
                ));
            }
        }
        FlatItem::Op(op) => {
            lines.push(style(
                &format!("DETAILS (#{num}: Pending Operation {})", op.kind),
                Style::Bold,
                opts.ansi,
            ));
            lines.push(format!(
                "  Target: {}  |  State: {}  |  Updated: {}",
                op.target,
                op.state,
                format_epoch_ms(op.updated_at_ms)
            ));
            let note = if is_error_state(&op.state) {
                "  Status: failed or awaiting reconciliation (error details omitted)"
            } else {
                "  Status: incomplete WAL intent operation (not COMMITTED/ROLLED_BACK)"
            };
            lines.push(style(note, Style::Yellow, opts.ansi));
        }
    }
}

#[derive(Debug, Clone, Copy)]
enum Style {
    Bold,
    Dim,
    Green,
    Yellow,
    Red,
    Cyan,
    Selected,
}

fn state_style(state: &str) -> Style {
    let upper = state.to_ascii_uppercase();
    match upper.as_str() {
        "SERVING" | "READY" | "PUBLISHED" => Style::Green,
        "HIBERNATED" => Style::Cyan,
        "DRAINING" | "CAPTURING" | "REQUESTED" | "NETWORK_CREATED" | "DISKS_CREATED"
        | "DISK_ALLOCATED" | "MACHINE_CREATED" | "POINT_CREATED" => Style::Yellow,
        s if is_error_state(s) || s == "MISSING" => Style::Red,
        _ => Style::Dim,
    }
}

fn is_error_state(state: &str) -> bool {
    let upper = state.to_ascii_uppercase();
    upper.contains("FAIL") || upper.contains("RETRY") || upper.contains("ERROR")
}

fn style(text: &str, style: Style, ansi: bool) -> String {
    if !ansi {
        return text.to_owned();
    }
    let code = match style {
        Style::Bold => "1",
        Style::Dim => "2",
        Style::Green => "32",
        Style::Yellow => "33",
        Style::Red => "31",
        Style::Cyan => "36",
        Style::Selected => "1;36",
    };
    format!("\x1b[{code}m{text}\x1b[0m")
}

fn format_buffers_mib(buffers: u64) -> String {
    // PostgreSQL shared buffers are 8 KiB each (128 buffers = 1 MiB).
    let tenths_mib = (u128::from(buffers) * 10) / 128;
    let whole = tenths_mib / 10;
    let frac = tenths_mib % 10;
    format!("{whole}.{frac} MiB")
}

fn sanitize_label(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return "(unnamed)".to_owned();
    }
    if contains_control_or_bidi(raw)
        || looks_like_credential(trimmed)
        || looks_like_path(trimmed)
        || looks_like_resource_id(trimmed)
    {
        return REDACTED.to_owned();
    }
    truncate_plain(trimmed, MAX_LABEL_CHARS)
}

fn sanitize_wal_lsn(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return "-".to_owned();
    }
    if contains_control_or_bidi(raw) {
        return REDACTED.to_owned();
    }
    if let Some((hi, lo)) = trimmed.split_once('/')
        && !hi.is_empty()
        && !lo.is_empty()
        && hi.len() <= 8
        && lo.len() <= 8
        && hi.chars().all(|c| c.is_ascii_hexdigit())
        && lo.chars().all(|c| c.is_ascii_hexdigit())
    {
        return format!("{hi}/{lo}");
    }
    REDACTED.to_owned()
}

fn sanitize_timestamp(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return "-".to_owned();
    }
    if contains_control_or_bidi(raw) || trimmed.len() > 40 {
        return REDACTED.to_owned();
    }
    let bytes = trimmed.as_bytes();
    let starts_with_year =
        bytes.len() >= 10 && bytes[0..4].iter().all(u8::is_ascii_digit) && bytes[4] == b'-';
    let valid_chars = trimmed.chars().all(|c| {
        c.is_ascii_digit() || matches!(c, '-' | ':' | '.' | '+' | ' ' | 'T' | 'Z' | 'U' | 'C')
    });
    if starts_with_year && valid_chars {
        trimmed.to_owned()
    } else {
        REDACTED.to_owned()
    }
}

fn sanitize_filter_input(raw: &str) -> String {
    let stripped = strip_ansi_sequences(raw);
    let cleaned: String = stripped
        .chars()
        .filter(|c| !is_control_or_bidi(*c))
        .collect();
    truncate_plain(cleaned.trim(), 48)
}

fn contains_control_or_bidi(s: &str) -> bool {
    s.chars().any(is_control_or_bidi)
}

fn is_control_or_bidi(c: char) -> bool {
    c.is_control()
        || matches!(
            c,
            '\u{061c}'
                | '\u{200e}'
                | '\u{200f}'
                | '\u{202a}'..='\u{202e}'
                | '\u{2066}'..='\u{2069}'
                | '\u{feff}'
        )
}

fn strip_ansi_sequences(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut chars = input.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '\x1b' {
            match chars.peek().copied() {
                Some('[') => {
                    chars.next();
                    for next in chars.by_ref() {
                        if ('@'..='~').contains(&next) {
                            break;
                        }
                    }
                }
                Some(']') => {
                    chars.next();
                    while let Some(next) = chars.next() {
                        if next == '\x07' {
                            break;
                        }
                        if next == '\x1b' && chars.peek() == Some(&'\\') {
                            chars.next();
                            break;
                        }
                    }
                }
                Some(_) => {
                    chars.next();
                }
                None => {}
            }
        } else {
            out.push(c);
        }
    }
    out
}

fn looks_like_path(s: &str) -> bool {
    if s.contains('/') || s.contains('\\') || s.contains("..") || s.starts_with('~') {
        return true;
    }
    let bytes = s.as_bytes();
    bytes.len() >= 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':'
}

fn looks_like_credential(s: &str) -> bool {
    let lower = s.to_ascii_lowercase();
    if lower.contains("://") || s.contains('@') {
        return true;
    }
    const SENSITIVE_SUBSTRINGS: &[&str] = &[
        "password",
        "passwd",
        "pgpassword",
        "secret",
        "api_key",
        "apikey",
        "access_key",
        "private_key",
        "client_secret",
        "auth_token",
        "access_token",
        "refresh_token",
        "api_token",
        "bearer ",
        "basic ",
        "-----begin",
        "token=",
        "token:",
        "pwd=",
        "key=",
        "auth=",
    ];
    if SENSITIVE_SUBSTRINGS.iter().any(|pat| lower.contains(pat)) {
        return true;
    }
    const SECRET_PREFIXES: &[&str] = &[
        "sk-",
        "sk_",
        "pk_",
        "ghp_",
        "gho_",
        "ghu_",
        "ghs_",
        "github_pat_",
        "xoxb-",
        "xoxp-",
        "xoxa-",
        "AKIA",
        "ASIA",
        "AIza",
        "ya29.",
        "eyJ",
    ];
    s.split(|c: char| c.is_whitespace() || matches!(c, ',' | ';' | '=' | ':'))
        .any(|tok| SECRET_PREFIXES.iter().any(|pfx| tok.starts_with(pfx)))
}

fn looks_like_resource_id(s: &str) -> bool {
    for tok in s.split(|c: char| c.is_whitespace() || matches!(c, ',' | ';')) {
        if tok.is_empty() {
            continue;
        }
        let lower = tok.to_ascii_lowercase();
        const ID_PREFIXES: &[&str] = &[
            "mch_", "net_", "dsk_", "pt_", "pnt_", "vol_", "vpc_", "eni_", "ami_", "arn:", "mch-",
            "net-", "dsk-", "pt-", "pnt-", "vpc-", "subnet-", "sg-", "eni-", "ami-", "op-", "op_",
        ];
        if ID_PREFIXES.iter().any(|pfx| lower.starts_with(pfx)) {
            return true;
        }
        if let Some(rest) = lower
            .strip_prefix("i-")
            .or_else(|| lower.strip_prefix("vol-"))
            .or_else(|| lower.strip_prefix("snap-"))
            && rest.len() >= 8
            && rest.chars().all(|c| c.is_ascii_hexdigit())
        {
            return true;
        }
        if is_uuid(tok) {
            return true;
        }
        if tok.len() >= 24 && tok.chars().all(|c| c.is_ascii_hexdigit()) {
            return true;
        }
    }
    false
}

fn is_uuid(s: &str) -> bool {
    let bytes = s.as_bytes();
    if bytes.len() != 36 {
        return false;
    }
    for (idx, &b) in bytes.iter().enumerate() {
        let is_dash = matches!(idx, 8 | 13 | 18 | 23);
        if is_dash {
            if b != b'-' {
                return false;
            }
        } else if !b.is_ascii_hexdigit() {
            return false;
        }
    }
    true
}

fn truncate_plain(s: &str, max_chars: usize) -> String {
    let count = s.chars().count();
    if count <= max_chars {
        return s.to_owned();
    }
    if max_chars <= 3 {
        return s.chars().take(max_chars).collect();
    }
    let mut out: String = s.chars().take(max_chars - 3).collect();
    out.push_str("...");
    out
}

fn truncate_visible(line: &str, max_width: usize) -> String {
    if max_width == 0 {
        return String::new();
    }
    let mut out = String::with_capacity(line.len());
    let mut visible = 0usize;
    let mut in_ansi = false;
    let mut used_ansi = false;
    let mut chars = line.chars().peekable();

    while let Some(c) = chars.next() {
        if c == '\x1b' && chars.peek() == Some(&'[') {
            in_ansi = true;
            used_ansi = true;
            out.push(c);
            if let Some(bracket) = chars.next() {
                out.push(bracket);
            }
            continue;
        }
        if in_ansi {
            out.push(c);
            if ('@'..='~').contains(&c) {
                in_ansi = false;
            }
            continue;
        }
        if visible >= max_width {
            if used_ansi {
                out.push_str("\x1b[0m");
            }
            return out;
        }
        out.push(c);
        visible += 1;
    }
    out
}

fn detect_terminal_width(default_width: usize) -> usize {
    std::env::var("COLUMNS")
        .ok()
        .and_then(|v| v.trim().parse::<usize>().ok())
        .map(|w| w.clamp(MIN_WIDTH, MAX_WIDTH))
        .unwrap_or(default_width)
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
        .unwrap_or(0)
}

fn format_epoch_ms(ms: i64) -> String {
    if ms <= 0 || ms > 253_402_300_799_999 {
        return "-".to_owned();
    }
    let secs = ms / 1000;
    let days = secs.div_euclid(86_400);
    let secs_of_day = secs.rem_euclid(86_400);
    let hour = secs_of_day / 3600;
    let minute = (secs_of_day % 3600) / 60;
    let second = secs_of_day % 60;

    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if m <= 2 { y + 1 } else { y };
    format!("{year:04}-{m:02}-{d:02} {hour:02}:{minute:02}:{second:02} UTC")
}

fn fnv1a_64(bytes: &[u8]) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in bytes {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    hash
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusqlite::params;

    fn init_synthetic_journal(path: &Path) -> Connection {
        let conn = Connection::open(path).unwrap();
        conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA synchronous = FULL;
             PRAGMA foreign_keys = ON;

             CREATE TABLE sources (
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

             CREATE TABLE snapshots (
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

             CREATE TABLE branches (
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

             CREATE TABLE operations (
                 op_id TEXT PRIMARY KEY,
                 kind TEXT NOT NULL,
                 target_name TEXT NOT NULL,
                 state TEXT NOT NULL,
                 resources_json TEXT NOT NULL,
                 error TEXT,
                 updated_at_ms INTEGER NOT NULL
             );",
        )
        .unwrap();
        conn
    }

    fn seed_full_lineage(conn: &Connection) {
        conn.execute(
            "INSERT INTO sources VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13)",
            params![
                "main",
                "mch_src_secret_1",
                "net_src_secret_1",
                "dsk_src_boot_1",
                "dsk_src_data_1",
                "bench",
                "pgbench_accounts",
                "pg_secret_user",
                "super_secret_pg_password",
                "2026-12-22 15:00:00+00",
                15432,
                "SERVING",
                1_766_415_600_000_i64
            ],
        )
        .unwrap();

        conn.execute(
            "INSERT INTO snapshots VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)",
            params![
                "snap-1",
                "main",
                "pt_secret_1",
                "dsk_pt_boot_1",
                "dsk_pt_data_1",
                "2026-12-22 15:00:00+00",
                "0/16B3748",
                20_000_i64,
                1_i64,
                "READY",
                1_766_415_610_000_i64
            ],
        )
        .unwrap();

        // Orphan snapshot referencing a missing source.
        conn.execute(
            "INSERT INTO snapshots VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)",
            params![
                "snap-orphan",
                "deleted-src",
                "pt_secret_2",
                "dsk_pt_boot_2",
                "dsk_pt_data_2",
                "2026-12-22 14:00:00+00",
                "0/12A0000",
                1024_i64,
                0_i64,
                "READY",
                1_766_415_620_000_i64
            ],
        )
        .unwrap();

        // Normal branch.
        conn.execute(
            "INSERT INTO branches VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12)",
            params![
                "exp-1",
                "main",
                "snap-1",
                "mch_br_secret_1",
                "net_src_secret_1",
                "dsk_br_boot_1",
                "dsk_br_data_1",
                15433,
                "PUBLISHED",
                "2026-12-22 15:00:00+00",
                20_000_i64,
                1_766_415_630_000_i64
            ],
        )
        .unwrap();

        // Mismatched parent branch (snapshot belongs to main, branch claims other-src).
        conn.execute(
            "INSERT INTO branches VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12)",
            params![
                "exp-mismatch",
                "other-src",
                "snap-1",
                "mch_br_secret_2",
                "net_src_secret_1",
                "dsk_br_boot_2",
                "dsk_br_data_2",
                15434,
                "HIBERNATED",
                "2026-12-22 15:05:00+00",
                4096_i64,
                1_766_415_640_000_i64
            ],
        )
        .unwrap();

        // Orphan branch whose snapshot is missing, while source exists.
        conn.execute(
            "INSERT INTO branches VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12)",
            params![
                "exp-orphan-snap",
                "main",
                "gone-snap",
                "mch_br_secret_3",
                "net_src_secret_1",
                "dsk_br_boot_3",
                "dsk_br_data_3",
                15435,
                "PUBLISHED",
                "2026-12-22 15:00:00+00",
                512_i64,
                1_766_415_650_000_i64
            ],
        )
        .unwrap();

        // Operations: committed/rolled-back must be excluded; pending must be shown without error/resources.
        conn.execute(
            "INSERT INTO operations VALUES (?1,?2,?3,?4,?5,?6,?7)",
            params![
                "op-done-secret",
                "init-source",
                "main",
                "COMMITTED",
                "{\"disk_ids\":[\"dsk_leak_done\"]}",
                Option::<String>::None,
                1_766_415_605_000_i64
            ],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO operations VALUES (?1,?2,?3,?4,?5,?6,?7)",
            params![
                "op-rb-secret",
                "branch",
                "old-failed",
                "ROLLED_BACK",
                "{\"disk_ids\":[\"dsk_leak_rb\"]}",
                Some("rolled back leak"),
                1_766_415_615_000_i64
            ],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO operations VALUES (?1,?2,?3,?4,?5,?6,?7)",
            params![
                "op-pending-secret",
                "branch",
                "exp-inflight",
                "DISK_ALLOCATED",
                "{\"disk_ids\":[\"dsk_leak_pending\"]}",
                Some("SENSITIVE_ERROR_STACK_TRACE"),
                1_766_415_660_000_i64
            ],
        )
        .unwrap();
    }

    #[test]
    fn renders_complete_lineage_and_never_leaks_sensitive_columns() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("warmbranch.db");
        let conn = init_synthetic_journal(&db);
        seed_full_lineage(&conn);
        drop(conn);

        let data = load_journal(&db).unwrap();
        let state = DashboardState::new(None);
        let opts = RenderOptions {
            width: 110,
            ansi: false,
            interactive: false,
            show_details: false,
            show_help: false,
            compact: false,
        };
        let rendered = render_dashboard(&data, &state, &opts);

        assert!(
            !rendered.contains('\x1b'),
            "plain output must contain no ANSI"
        );
        assert!(rendered.contains("[SRC] main [SERVING] port :15432"));
        assert!(rendered.contains("[SNAP] snap-1 [READY] pinned buf=20000"));
        assert!(rendered.contains("lsn=0/16B3748"));
        assert!(rendered.contains("[BR] exp-1 [PUBLISHED] port :15433 buf=20000"));
        assert!(rendered.contains("[BR] exp-mismatch [HIBERNATED]"));
        assert!(rendered.contains("[MISMATCH]"));
        assert!(rendered.contains("[MISSING-SRC] deleted-src"));
        assert!(rendered.contains("[SNAP] snap-orphan"));
        assert!(rendered.contains("[MISSING-SNAP] gone-snap"));
        assert!(rendered.contains("[BR] exp-orphan-snap"));
        assert!(rendered.contains("[ORPHAN]"));
        assert!(rendered.contains("target=exp-inflight [DISK_ALLOCATED]"));
        assert!(!rendered.contains("old-failed"));

        // Never leak secrets, resource IDs, op_ids, or error columns.
        for forbidden in [
            "super_secret_pg_password",
            "pg_secret_user",
            "mch_src_secret_1",
            "net_src_secret_1",
            "dsk_src_boot_1",
            "pt_secret_1",
            "mch_br_secret_1",
            "op-pending-secret",
            "dsk_leak_pending",
            "SENSITIVE_ERROR_STACK_TRACE",
        ] {
            assert!(
                !rendered.contains(forbidden),
                "output must not leak {forbidden}"
            );
        }
    }

    #[test]
    fn redacts_unsafe_labels_controls_paths_ids_and_credentials() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("unsafe.db");
        let conn = init_synthetic_journal(&db);

        conn.execute(
            "INSERT INTO sources VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13)",
            params![
                "evil\x1b[31m\r\nFAKE_LINE",
                "mch_1",
                "net_1",
                "dsk_1",
                "dsk_2",
                "/etc/passwd",
                "postgres://admin:hunter2@10.0.0.1/prod",
                "postgres",
                "pw",
                "bad\x1b[2Jtime",
                15432,
                "SERVING",
                1_766_415_600_000_i64
            ],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO snapshots VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)",
            params![
                "mch_exposed_id_99",
                "evil\x1b[31m\r\nFAKE_LINE",
                "pt_1",
                "dsk_3",
                "dsk_4",
                "2026-12-22 15:00:00+00",
                "../../etc/shadow",
                500_i64,
                1_i64,
                "READY",
                1_766_415_610_000_i64
            ],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO branches VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12)",
            params![
                "sk-live-secret-token-12345",
                "evil\x1b[31m\r\nFAKE_LINE",
                "mch_exposed_id_99",
                "mch_2",
                "net_1",
                "dsk_5",
                "dsk_6",
                15433,
                "PUBLISHED",
                "2026-12-22 15:00:00+00",
                500_i64,
                1_766_415_620_000_i64
            ],
        )
        .unwrap();
        drop(conn);

        let data = load_journal(&db).unwrap();
        let state = DashboardState::new(None);
        let opts = RenderOptions {
            width: 110,
            ansi: false,
            interactive: false,
            show_details: false,
            show_help: false,
            compact: false,
        };
        let rendered = render_dashboard(&data, &state, &opts);

        assert!(!rendered.contains('\x1b'));
        assert!(!rendered.contains('\r'));
        assert!(rendered.contains(REDACTED));
        for forbidden in [
            "FAKE_LINE",
            "/etc/passwd",
            "hunter2",
            "mch_exposed_id_99",
            "../../etc/shadow",
            "sk-live-secret-token-12345",
        ] {
            assert!(!rendered.contains(forbidden), "must redact {forbidden}");
        }

        // Filter must not act as a boolean oracle for redacted secrets.
        let probe = apply_filter(&data, Some("hunter2"));
        assert_eq!(probe.direct_matches, 0);
        assert!(probe.roots.is_empty());

        // Safe labels and valid LSN/UUID edge cases.
        assert_eq!(sanitize_label("main"), "main");
        assert_eq!(sanitize_label("snap-1"), "snap-1");
        assert_eq!(
            sanitize_label("550e8400-e29b-41d4-a716-446655440000"),
            REDACTED
        );
        assert_eq!(sanitize_label("C:\\Windows\\win.ini"), REDACTED);
        assert_eq!(sanitize_label("spoof\u{202e}name"), REDACTED);
        assert_eq!(sanitize_wal_lsn("0/16B3748"), "0/16B3748");
        assert_eq!(sanitize_wal_lsn("/etc/hosts"), REDACTED);
    }

    #[test]
    fn filter_retains_ancestors_and_supports_compact_mode_and_navigation() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("filter.db");
        let conn = init_synthetic_journal(&db);
        seed_full_lineage(&conn);
        drop(conn);

        let mut data = load_journal(&db).unwrap();
        let mut state = DashboardState::new(Some("exp-1".to_owned()));
        let opts_wide = RenderOptions {
            width: 110,
            ansi: false,
            interactive: true,
            show_details: true,
            show_help: false,
            compact: false,
        };
        let rendered = render_dashboard(&data, &state, &opts_wide);

        // Retains source -> snapshot -> matching branch, hides non-matching siblings.
        assert!(rendered.contains("[SRC] main"));
        assert!(rendered.contains("[SNAP] snap-1"));
        assert!(rendered.contains("[BR] exp-1"));
        assert!(!rendered.contains("exp-mismatch"));
        assert!(!rendered.contains("snap-orphan"));
        assert!(rendered.contains("DETAILS (#1: Source main)"));

        // Navigation & details toggle.
        let filtered = apply_filter(&data, state.filter.as_deref());
        let keys = collect_keys(&filtered);
        state.sync_selection(&keys);
        assert!(!apply_command(
            Command::Next,
            &mut state,
            &keys,
            &db,
            &mut data
        ));
        assert!(!apply_command(
            Command::Next,
            &mut state,
            &keys,
            &db,
            &mut data
        ));
        assert_eq!(state.selected_index, 2);
        let rendered_branch = render_dashboard(&data, &state, &opts_wide);
        assert!(rendered_branch.contains("DETAILS (#3: Branch exp-1)"));
        assert!(apply_command(
            Command::Quit,
            &mut state,
            &keys,
            &db,
            &mut data
        ));

        // Compact narrow mode fits every line inside width.
        let opts_compact = RenderOptions {
            width: 56,
            ansi: false,
            interactive: false,
            show_details: false,
            show_help: false,
            compact: true,
        };
        let compact_out = render_dashboard(&data, &DashboardState::new(None), &opts_compact);
        for line in compact_out.lines() {
            assert!(
                line.chars().count() <= 56,
                "compact line exceeded width: {line}"
            );
        }
        assert!(compact_out.contains("Src:1 Snap:2(1p) Br:3 Ops:1"));
    }

    #[test]
    fn missing_db_and_uri_paths_return_generic_errors() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir
            .path()
            .join("secret-sentinel-dir-xyz")
            .join("warmbranch.db");

        let err = run(&missing, true, None).unwrap_err();
        let msg = err.to_string();
        assert!(!msg.contains("secret-sentinel-dir-xyz"));
        assert!(!msg.contains("warmbranch.db"));

        // URI-like path must not be interpreted as SQLite URI or create files.
        let uri_like = dir.path().join("file:should_not_create.db?mode=rwc");
        assert!(run(&uri_like, true, None).is_err());
        assert!(!dir.path().join("should_not_create.db").exists());
    }

    #[test]
    fn live_refresh_reflects_updates_and_preserves_selection() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("refresh.db");
        let conn = init_synthetic_journal(&db);
        seed_full_lineage(&conn);

        let mut data = load_journal(&db).unwrap();
        let mut state = DashboardState::new(None);
        let keys_before = collect_keys(&apply_filter(&data, None));
        let exp1_pos = flatten_entries(&apply_filter(&data, None), false)
            .iter()
            .position(|e| matches!(e.item, FlatItem::Node(n) if n.label == "exp-1"))
            .unwrap();
        state.select_at(exp1_pos, &keys_before);

        // Mutate the journal while live dashboard is running, including an earlier branch that shifts indices.
        conn.execute(
            "INSERT INTO branches VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12)",
            params![
                "exp-earlier",
                "main",
                "snap-1",
                "mch_br_earlier",
                "net_src_secret_1",
                "dsk_br_boot_e",
                "dsk_br_data_e",
                15431,
                "PUBLISHED",
                "2026-12-22 15:00:00+00",
                2048_i64,
                1_766_415_625_000_i64
            ],
        )
        .unwrap();
        conn.execute(
            "UPDATE branches SET state = 'HIBERNATED' WHERE name = 'exp-1'",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO branches VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12)",
            params![
                "exp-fresh",
                "main",
                "snap-1",
                "mch_br_fresh",
                "net_src_secret_1",
                "dsk_br_boot_f",
                "dsk_br_data_f",
                15436,
                "PUBLISHED",
                "2026-12-22 15:00:00+00",
                12_345_i64,
                1_766_415_700_000_i64
            ],
        )
        .unwrap();
        conn.execute(
            "UPDATE operations SET state = 'COMMITTED' WHERE op_id = 'op-pending-secret'",
            [],
        )
        .unwrap();

        refresh_journal(&db, &mut data, &mut state);
        let view_after = apply_filter(&data, None);
        let keys_after = collect_keys(&view_after);
        state.sync_selection(&keys_after);

        let rendered = render_dashboard(
            &data,
            &state,
            &RenderOptions {
                width: 110,
                ansi: false,
                interactive: true,
                show_details: true,
                show_help: false,
                compact: false,
            },
        );
        assert!(rendered.contains("[BR] exp-1 [HIBERNATED]"));
        assert!(rendered.contains("[BR] exp-fresh [PUBLISHED] port :15436 buf=12345"));
        assert!(!rendered.contains("exp-inflight"));
        assert_eq!(state.selected_index, 3);
        assert!(rendered.contains("DETAILS (#4: Branch exp-1)"));

        // Verify public run() entry point in one-shot filtered mode.
        assert!(run(&db, true, Some("exp-fresh")).is_ok());
    }
}
