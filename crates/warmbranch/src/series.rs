use std::fs::{File, OpenOptions};
use std::io::{ErrorKind, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, anyhow, bail};
use serde::{Deserialize, Serialize};

use crate::journal::{Journal, now_ms};
pub use crate::ops::TrialOrder;
use crate::ops::{
    BenchSide, ContextConfig, OrderedTrialInput, QuerySample, SourceBenchProfile,
    cleanup_named_best_effort, create_snapshot, inspect_and_validate_source_for_bench,
    run_ordered_trial,
};
use crate::virtax_client::VirtaxClient;

pub const DEFAULT_ROUNDS: u32 = 30;
pub const MIN_ROUNDS: u32 = 2;
pub const MAX_ROUNDS: u32 = 100;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct MetricSummary {
    pub count: usize,
    pub median: f64,
    pub p95: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ArmSummary {
    pub create_to_sql_ms: MetricSummary,
    pub first_lookup_5k_ms: Option<MetricSummary>,
    pub second_lookup_5k_ms: Option<MetricSummary>,
    pub pgbench_select_tps: Option<MetricSummary>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct SeriesSummary {
    pub trial_count: usize,
    pub warm_branch: ArmSummary,
    pub cold_disk_branch: ArmSummary,
    pub paired_q1_speedup: Option<MetricSummary>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct OrderBreakdown {
    pub warm_first: Option<SeriesSummary>,
    pub cold_first: Option<SeriesSummary>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct SeriesQuerySample {
    pub execution_ms: f64,
    pub shared_hit: u64,
    pub shared_read: u64,
}

impl From<QuerySample> for SeriesQuerySample {
    fn from(sample: QuerySample) -> Self {
        Self {
            execution_ms: sample.execution_ms,
            shared_hit: sample.shared_hit,
            shared_read: sample.shared_read,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct SeriesArmResult {
    pub create_to_sql_ms: u64,
    pub verify_and_publish_ms: Option<u64>,
    pub buffers_before_first_query: u64,
    pub postmaster_preserved: bool,
    pub first_lookup_5k: SeriesQuerySample,
    pub second_lookup_5k: SeriesQuerySample,
    pub pgbench_select_tps: f64,
}

impl From<BenchSide> for SeriesArmResult {
    fn from(side: BenchSide) -> Self {
        Self {
            create_to_sql_ms: side.create_to_sql_ms,
            verify_and_publish_ms: side.verify_and_publish_ms,
            buffers_before_first_query: side.buffers_before_first_query,
            postmaster_preserved: side.postmaster_preserved,
            first_lookup_5k: side.first_lookup_5k.into(),
            second_lookup_5k: side.second_lookup_5k.into(),
            pgbench_select_tps: side.pgbench_select_tps,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct SeriesTrial {
    pub round: u32,
    pub order: TrialOrder,
    pub warm_branch: SeriesArmResult,
    pub cold_disk_branch: SeriesArmResult,
    pub paired_q1_speedup: Option<f64>,
}

impl SeriesTrial {
    fn from_arms(
        round: u32,
        order: TrialOrder,
        warm_branch: SeriesArmResult,
        cold_disk_branch: SeriesArmResult,
    ) -> Self {
        let paired_q1_speedup = compute_paired_speedup(
            warm_branch.first_lookup_5k.execution_ms,
            cold_disk_branch.first_lookup_5k.execution_ms,
        );
        Self {
            round,
            order,
            warm_branch,
            cold_disk_branch,
            paired_q1_speedup,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct SourceSettingsSummary {
    pub cpus: u32,
    pub memory_bytes: u64,
    pub shared_buffers: String,
    pub pg_version: String,
    pub database: String,
    pub target_relation: String,
    pub database_size_bytes: u64,
    pub source_buffers: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct SeriesReport {
    pub source: String,
    pub scale: u32,
    pub requested_rounds: u32,
    pub completed_rounds: u32,
    pub complete: bool,
    pub incomplete_reason: Option<String>,
    pub cleanup_errors: Vec<String>,
    pub snapshot_name: Option<String>,
    pub source_settings: SourceSettingsSummary,
    pub trials: Vec<SeriesTrial>,
    pub summary: Option<SeriesSummary>,
    pub summary_by_order: OrderBreakdown,
}

impl SeriesReport {
    fn new(
        source: String,
        scale: u32,
        requested_rounds: u32,
        database: String,
        target_relation: String,
        profile: &SourceBenchProfile,
    ) -> Self {
        Self {
            source,
            scale,
            requested_rounds,
            completed_rounds: 0,
            complete: false,
            incomplete_reason: None,
            cleanup_errors: Vec::new(),
            snapshot_name: None,
            source_settings: SourceSettingsSummary {
                cpus: profile.cpus,
                memory_bytes: profile.memory_bytes,
                shared_buffers: profile.shared_buffers.clone(),
                pg_version: profile.pg_version.clone(),
                database,
                target_relation,
                database_size_bytes: profile.database_size_bytes,
                source_buffers: profile.source_buffers,
            },
            trials: Vec::new(),
            summary: None,
            summary_by_order: OrderBreakdown {
                warm_first: None,
                cold_first: None,
            },
        }
    }

    fn refresh_summaries(&mut self) {
        self.completed_rounds = u32::try_from(self.trials.len()).unwrap_or(u32::MAX);
        self.summary = summarize_trials(&self.trials);
        let warm_first: Vec<&SeriesTrial> = self
            .trials
            .iter()
            .filter(|t| t.order == TrialOrder::WarmFirst)
            .collect();
        let cold_first: Vec<&SeriesTrial> = self
            .trials
            .iter()
            .filter(|t| t.order == TrialOrder::ColdFirst)
            .collect();
        self.summary_by_order = OrderBreakdown {
            warm_first: summarize_trial_refs(&warm_first),
            cold_first: summarize_trial_refs(&cold_first),
        };
    }
}

pub fn validate_rounds(rounds: u32) -> Result<()> {
    if !(MIN_ROUNDS..=MAX_ROUNDS).contains(&rounds) || !rounds.is_multiple_of(2) {
        bail!("rounds must be an even integer in {MIN_ROUNDS}..={MAX_ROUNDS} (got {rounds})");
    }
    Ok(())
}

pub fn order_for_round(round: u32) -> TrialOrder {
    if round % 2 == 1 {
        TrialOrder::WarmFirst
    } else {
        TrialOrder::ColdFirst
    }
}

fn compute_paired_speedup(warm_ms: f64, cold_ms: f64) -> Option<f64> {
    if warm_ms > 0.0 && warm_ms.is_finite() && cold_ms >= 0.0 && cold_ms.is_finite() {
        let ratio = cold_ms / warm_ms;
        if ratio.is_finite() {
            return Some(ratio);
        }
    }
    None
}

fn validate_positive_finite(arm_label: &str, metric: &str, value: f64) -> Result<()> {
    if !value.is_finite() || value <= 0.0 {
        bail!("{arm_label} {metric} must be finite and > 0 (got {value})");
    }
    Ok(())
}

fn validate_series_arm(arm_label: &str, arm: &SeriesArmResult) -> Result<()> {
    validate_positive_finite(
        arm_label,
        "first_lookup_5k.execution_ms",
        arm.first_lookup_5k.execution_ms,
    )?;
    validate_positive_finite(
        arm_label,
        "second_lookup_5k.execution_ms",
        arm.second_lookup_5k.execution_ms,
    )?;
    validate_positive_finite(arm_label, "pgbench_select_tps", arm.pgbench_select_tps)?;
    Ok(())
}

fn validate_series_trial_arms(
    warm_branch: &SeriesArmResult,
    cold_disk_branch: &SeriesArmResult,
) -> Result<()> {
    validate_series_arm("warm_branch", warm_branch)?;
    validate_series_arm("cold_disk_branch", cold_disk_branch)?;
    if compute_paired_speedup(
        warm_branch.first_lookup_5k.execution_ms,
        cold_disk_branch.first_lookup_5k.execution_ms,
    )
    .is_none()
    {
        bail!(
            "paired Q1 speedup is non-finite (warm={}ms, cold={}ms)",
            warm_branch.first_lookup_5k.execution_ms,
            cold_disk_branch.first_lookup_5k.execution_ms
        );
    }
    Ok(())
}

fn nearest_rank_p95_index(len: usize) -> usize {
    // 1-indexed nearest rank: ceil(0.95 * n) using exact integer arithmetic.
    let rank = (95usize.saturating_mul(len).saturating_add(99)) / 100;
    rank.saturating_sub(1).min(len - 1)
}

fn summarize_u64(values: &[u64]) -> Option<MetricSummary> {
    if values.is_empty() {
        return None;
    }
    let mut sorted = values.to_vec();
    sorted.sort_unstable();
    let n = sorted.len();
    let median = if n % 2 == 1 {
        sorted[n / 2] as f64
    } else {
        (sorted[n / 2 - 1] as f64 + sorted[n / 2] as f64) / 2.0
    };
    let p95 = sorted[nearest_rank_p95_index(n)] as f64;
    Some(MetricSummary {
        count: n,
        median,
        p95,
    })
}

fn summarize_f64(values: &[f64]) -> Option<MetricSummary> {
    let mut sorted: Vec<f64> = values.iter().copied().filter(|v| v.is_finite()).collect();
    if sorted.is_empty() {
        return None;
    }
    sorted.sort_by(f64::total_cmp);
    let n = sorted.len();
    let median = if n % 2 == 1 {
        sorted[n / 2]
    } else {
        (sorted[n / 2 - 1] + sorted[n / 2]) / 2.0
    };
    let p95 = sorted[nearest_rank_p95_index(n)];
    Some(MetricSummary {
        count: n,
        median,
        p95,
    })
}

fn summarize_arm<'a>(arms: impl Iterator<Item = &'a SeriesArmResult>) -> Option<ArmSummary> {
    let mut create = Vec::new();
    let mut q1 = Vec::new();
    let mut q2 = Vec::new();
    let mut tps = Vec::new();
    for arm in arms {
        create.push(arm.create_to_sql_ms);
        q1.push(arm.first_lookup_5k.execution_ms);
        q2.push(arm.second_lookup_5k.execution_ms);
        tps.push(arm.pgbench_select_tps);
    }
    Some(ArmSummary {
        create_to_sql_ms: summarize_u64(&create)?,
        first_lookup_5k_ms: summarize_f64(&q1),
        second_lookup_5k_ms: summarize_f64(&q2),
        pgbench_select_tps: summarize_f64(&tps),
    })
}

fn summarize_trials(trials: &[SeriesTrial]) -> Option<SeriesSummary> {
    let refs: Vec<&SeriesTrial> = trials.iter().collect();
    summarize_trial_refs(&refs)
}

fn summarize_trial_refs(trials: &[&SeriesTrial]) -> Option<SeriesSummary> {
    if trials.is_empty() {
        return None;
    }
    let warm_branch = summarize_arm(trials.iter().map(|t| &t.warm_branch))?;
    let cold_disk_branch = summarize_arm(trials.iter().map(|t| &t.cold_disk_branch))?;
    let speedups: Vec<f64> = trials.iter().filter_map(|t| t.paired_q1_speedup).collect();
    Some(SeriesSummary {
        trial_count: trials.len(),
        warm_branch,
        cold_disk_branch,
        paired_q1_speedup: summarize_f64(&speedups),
    })
}

fn ensure_output_path_absent(path: &Path) -> Result<()> {
    match std::fs::symlink_metadata(path) {
        Ok(_) => bail!(
            "refusing to overwrite existing series report at {}",
            path.display()
        ),
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(()),
        Err(err) => Err(err).with_context(|| format!("inspect output path {}", path.display())),
    }
}

struct ExclusiveReportWriter {
    file: File,
    path: PathBuf,
}

impl ExclusiveReportWriter {
    fn create_new(path: &Path) -> Result<Self> {
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("create report parent dir {}", parent.display()))?;
        }
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(path)
            .with_context(|| {
                format!(
                    "exclusively create series report at {} (must not already exist)",
                    path.display()
                )
            })?;
        Ok(Self {
            file,
            path: path.to_path_buf(),
        })
    }

    fn write_report(&mut self, report: &SeriesReport) -> Result<()> {
        let mut json =
            serde_json::to_string_pretty(report).context("serialize series report JSON")?;
        json.push('\n');
        self.file
            .seek(SeekFrom::Start(0))
            .with_context(|| format!("seek series report {}", self.path.display()))?;
        self.file
            .set_len(0)
            .with_context(|| format!("truncate series report {}", self.path.display()))?;
        self.file
            .write_all(json.as_bytes())
            .with_context(|| format!("write series report {}", self.path.display()))?;
        self.file
            .flush()
            .with_context(|| format!("flush series report {}", self.path.display()))?;
        self.file
            .sync_all()
            .with_context(|| format!("sync series report {}", self.path.display()))?;
        Ok(())
    }
}

pub async fn run(
    virtax: &VirtaxClient,
    cfg: &ContextConfig,
    source: &str,
    scale: u32,
    rounds: u32,
    out: &Path,
) -> Result<()> {
    validate_rounds(rounds)?;
    if scale == 0 {
        bail!("benchmark scale must be >= 1");
    }
    if source.trim().is_empty() {
        bail!("source name must not be empty");
    }
    ensure_output_path_absent(out)?;

    let src = {
        let journal = Journal::open(&cfg.db_path)?;
        journal
            .get_source(source)?
            .ok_or_else(|| anyhow!("source {source:?} not found in journal"))?
    };
    let profile = inspect_and_validate_source_for_bench(virtax, &src, scale).await?;

    let mut writer = ExclusiveReportWriter::create_new(out)?;
    let mut report = SeriesReport::new(
        src.name.clone(),
        scale,
        rounds,
        src.database.clone(),
        src.target_relation.clone(),
        &profile,
    );
    report.incomplete_reason = Some("series run in progress".to_owned());
    writer.write_report(&report)?;

    let run_ts = now_ms();
    let snap_name = format!("series-snap-{run_ts}");
    report.snapshot_name = Some(snap_name.clone());

    let snap_rep = match create_snapshot(virtax, cfg, &src.name, &snap_name, true, true, 3000).await
    {
        Ok(rep) => rep,
        Err(err) => {
            let cleanup_errs = cleanup_named_best_effort(virtax, cfg, &snap_name).await;
            report.cleanup_errors.extend(cleanup_errs);
            let reason = if report.cleanup_errors.is_empty() {
                format!("snapshot creation failed: {err}")
            } else {
                format!(
                    "snapshot creation failed: {err}; cleanup errors: {}",
                    report.cleanup_errors.join("; ")
                )
            };
            report.complete = false;
            report.incomplete_reason = Some(reason.clone());
            if let Err(write_err) = writer.write_report(&report) {
                return Err(err.context(format!(
                    "{reason}; additionally failed to persist incomplete report: {write_err}"
                )));
            }
            return Err(anyhow!("{reason}"));
        }
    };

    let mut primary_error: Option<anyhow::Error> = None;

    for round in 1..=rounds {
        let order = order_for_round(round);
        let tag = format!("s{run_ts}-r{round:03}");
        match run_ordered_trial(
            virtax,
            cfg,
            &OrderedTrialInput {
                src: &src,
                snap: &snap_rep.snapshot,
                profile: &profile,
                scale,
                order,
                tag: &tag,
                keep_arms_alive: false,
            },
        )
        .await
        {
            Ok(outcome) => {
                let warm_branch: SeriesArmResult = outcome.warm_branch.into();
                let cold_disk_branch: SeriesArmResult = outcome.cold_disk_branch.into();
                if let Err(err) = validate_series_trial_arms(&warm_branch, &cold_disk_branch) {
                    report.cleanup_errors.extend(outcome.cleanup_errors);
                    primary_error = Some(err.context(format!(
                        "round {round} ({order:?}) produced invalid metrics"
                    )));
                    break;
                }
                let trial =
                    SeriesTrial::from_arms(round, outcome.order, warm_branch, cold_disk_branch);
                report.trials.push(trial);
                report.refresh_summaries();

                if !outcome.cleanup_errors.is_empty() {
                    report.cleanup_errors.extend(outcome.cleanup_errors);
                    primary_error = Some(anyhow!("round {round} cleanup failed"));
                    break;
                }
                if let Err(err) = writer.write_report(&report) {
                    primary_error = Some(err);
                    break;
                }
            }
            Err(fail) => {
                report.cleanup_errors.extend(fail.cleanup_errors);
                primary_error = Some(
                    fail.error
                        .context(format!("round {round} ({order:?}) failed")),
                );
                break;
            }
        }
    }

    let snap_cleanup_errs = cleanup_named_best_effort(virtax, cfg, &snap_name).await;
    report.cleanup_errors.extend(snap_cleanup_errs);
    report.refresh_summaries();

    if primary_error.is_none()
        && report.cleanup_errors.is_empty()
        && report.completed_rounds == rounds
    {
        report.complete = true;
        report.incomplete_reason = None;
        writer.write_report(&report)?;
        Ok(())
    } else {
        report.complete = false;
        let reason = match (primary_error, report.cleanup_errors.is_empty()) {
            (Some(err), true) => format!("{err:#}"),
            (Some(err), false) => {
                format!(
                    "{err:#}; cleanup errors: {}",
                    report.cleanup_errors.join("; ")
                )
            }
            (None, false) => {
                format!("cleanup failed: {}", report.cleanup_errors.join("; "))
            }
            (None, true) => format!(
                "incomplete series: completed {} of {rounds} rounds",
                report.completed_rounds
            ),
        };
        report.incomplete_reason = Some(reason.clone());
        if let Err(write_err) = writer.write_report(&report) {
            bail!("{reason}; additionally failed to write incomplete report: {write_err}");
        }
        bail!("{reason}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_arm(create_ms: u64, q1_ms: f64, q2_ms: f64, tps: f64) -> SeriesArmResult {
        SeriesArmResult {
            create_to_sql_ms: create_ms,
            verify_and_publish_ms: None,
            buffers_before_first_query: 25000,
            postmaster_preserved: true,
            first_lookup_5k: SeriesQuerySample {
                execution_ms: q1_ms,
                shared_hit: 20000,
                shared_read: 0,
            },
            second_lookup_5k: SeriesQuerySample {
                execution_ms: q2_ms,
                shared_hit: 20000,
                shared_read: 0,
            },
            pgbench_select_tps: tps,
        }
    }

    fn sample_profile() -> SourceBenchProfile {
        SourceBenchProfile {
            cpus: 2,
            memory_bytes: 1536 << 20,
            shared_buffers: "512MB".to_owned(),
            host_service_endpoint: "http://169.254.169.253:8080".to_owned(),
            pg_version: "17.2".to_owned(),
            database_size_bytes: 256 << 20,
            source_buffers: 28000,
        }
    }

    #[test]
    fn validates_rounds_bounds_and_parity() {
        assert_eq!(DEFAULT_ROUNDS, 30);
        for invalid in [0, 1, 3, 5, 29, 99, 101, 102, 200] {
            assert!(
                validate_rounds(invalid).is_err(),
                "expected rounds={invalid} to be rejected"
            );
        }
        for valid in [2, 4, 30, 100] {
            assert!(
                validate_rounds(valid).is_ok(),
                "expected rounds={valid} to be accepted"
            );
        }
    }

    #[test]
    fn alternates_warm_first_then_cold_first() {
        let orders: Vec<TrialOrder> = (1..=6).map(order_for_round).collect();
        assert_eq!(
            orders,
            vec![
                TrialOrder::WarmFirst,
                TrialOrder::ColdFirst,
                TrialOrder::WarmFirst,
                TrialOrder::ColdFirst,
                TrialOrder::WarmFirst,
                TrialOrder::ColdFirst,
            ]
        );
    }

    #[test]
    fn computes_median_and_nearest_rank_p95_accurately() {
        assert!(summarize_u64(&[]).is_none());
        assert!(summarize_f64(&[]).is_none());
        assert!(summarize_f64(&[f64::NAN, f64::INFINITY]).is_none());

        let one = summarize_u64(&[42]).unwrap();
        assert_eq!(one.count, 1);
        assert!((one.median - 42.0).abs() < 1e-9);
        assert!((one.p95 - 42.0).abs() < 1e-9);

        let even = summarize_u64(&[40, 10, 30, 20]).unwrap();
        assert_eq!(even.count, 4);
        assert!((even.median - 25.0).abs() < 1e-9);
        assert!((even.p95 - 40.0).abs() < 1e-9);

        // n = 20 -> ceil(0.95 * 20) = 19th item (1-indexed) = 19.0
        let vals_20: Vec<f64> = (1..=20).rev().map(f64::from).collect();
        let s20 = summarize_f64(&vals_20).unwrap();
        assert!((s20.median - 10.5).abs() < 1e-9);
        assert!((s20.p95 - 19.0).abs() < 1e-9);

        // n = 30 -> ceil(0.95 * 30) = ceil(28.5) = 29th item = 29.0
        let vals_30: Vec<u64> = (1..=30).collect();
        let s30 = summarize_u64(&vals_30).unwrap();
        assert!((s30.median - 15.5).abs() < 1e-9);
        assert!((s30.p95 - 29.0).abs() < 1e-9);

        // n = 100 -> ceil(0.95 * 100) = 95th item = 95.0
        let vals_100: Vec<u64> = (1..=100).collect();
        let s100 = summarize_u64(&vals_100).unwrap();
        assert!((s100.p95 - 95.0).abs() < 1e-9);
    }

    #[test]
    fn computes_series_summary_and_paired_q1_speedups() {
        let trials = vec![
            SeriesTrial::from_arms(
                1,
                TrialOrder::WarmFirst,
                sample_arm(100, 10.0, 9.0, 5000.0),
                sample_arm(1000, 100.0, 11.0, 4000.0),
            ),
            SeriesTrial::from_arms(
                2,
                TrialOrder::ColdFirst,
                sample_arm(120, 20.0, 10.0, 5200.0),
                sample_arm(1200, 160.0, 12.0, 4200.0),
            ),
            SeriesTrial::from_arms(
                3,
                TrialOrder::WarmFirst,
                sample_arm(110, 0.0, 9.5, 5100.0),
                sample_arm(1100, 90.0, 11.5, 4100.0),
            ),
        ];

        assert_eq!(trials[0].paired_q1_speedup, Some(10.0));
        assert_eq!(trials[1].paired_q1_speedup, Some(8.0));
        assert_eq!(trials[2].paired_q1_speedup, None);

        let summary = summarize_trials(&trials).unwrap();
        assert_eq!(summary.trial_count, 3);
        assert!((summary.warm_branch.create_to_sql_ms.median - 110.0).abs() < 1e-9);
        assert!((summary.warm_branch.create_to_sql_ms.p95 - 120.0).abs() < 1e-9);
        assert!((summary.cold_disk_branch.create_to_sql_ms.median - 1100.0).abs() < 1e-9);
        let cold_q1 = summary
            .cold_disk_branch
            .first_lookup_5k_ms
            .as_ref()
            .unwrap();
        let cold_q2 = summary
            .cold_disk_branch
            .second_lookup_5k_ms
            .as_ref()
            .unwrap();
        assert!((cold_q1.median - 100.0).abs() < 1e-9);
        assert!((cold_q2.median - 11.5).abs() < 1e-9);

        let sp = summary.paired_q1_speedup.unwrap();
        assert_eq!(sp.count, 2);
        assert!((sp.median - 9.0).abs() < 1e-9);
        assert!((sp.p95 - 10.0).abs() < 1e-9);
    }

    #[test]
    fn exclusive_report_writer_never_overwrites_existing_file() {
        let dir = tempfile::tempdir().unwrap();
        let existing = dir.path().join("existing.json");
        std::fs::write(&existing, "sentinel-content").unwrap();

        assert!(ensure_output_path_absent(&existing).is_err());
        assert!(ExclusiveReportWriter::create_new(&existing).is_err());
        assert_eq!(
            std::fs::read_to_string(&existing).unwrap(),
            "sentinel-content"
        );

        let fresh = dir.path().join("nested/series-report.json");
        let mut writer = ExclusiveReportWriter::create_new(&fresh).unwrap();
        let mut report = SeriesReport::new(
            "main".to_owned(),
            15,
            2,
            "bench".to_owned(),
            "pgbench_accounts".to_owned(),
            &sample_profile(),
        );
        report.trials.push(SeriesTrial::from_arms(
            1,
            TrialOrder::WarmFirst,
            sample_arm(105, 12.0, 10.0, 5000.0),
            sample_arm(1150, 120.0, 12.0, 4100.0),
        ));
        report.refresh_summaries();
        report.complete = false;
        report.incomplete_reason = Some("round 2 failed; cleanup errors: disk busy".to_owned());
        report
            .cleanup_errors
            .push("cold disk dsk_1: busy".to_owned());
        writer.write_report(&report).unwrap();

        let raw = std::fs::read_to_string(&fresh).unwrap();
        assert!(!raw.contains("pg_password"));
        assert!(!raw.contains("host_service_endpoint"));
        let decoded: SeriesReport = serde_json::from_str(&raw).unwrap();
        assert!(!decoded.complete);
        assert_eq!(decoded.completed_rounds, 1);
        assert_eq!(decoded.requested_rounds, 2);
        assert_eq!(decoded.cleanup_errors, vec!["cold disk dsk_1: busy"]);
        assert!(decoded.summary.is_some());
        assert!(decoded.summary_by_order.warm_first.is_some());
        assert!(decoded.summary_by_order.cold_first.is_none());
    }

    #[test]
    fn rejects_invalid_zero_or_nonfinite_trial_metrics() {
        let valid_warm = sample_arm(100, 12.0, 9.0, 5000.0);
        let valid_cold = sample_arm(1100, 120.0, 11.0, 4000.0);
        assert!(validate_series_trial_arms(&valid_warm, &valid_cold).is_ok());

        for bad in [0.0, -1.0, f64::NAN, f64::INFINITY] {
            assert!(
                validate_series_trial_arms(&sample_arm(100, bad, 9.0, 5000.0), &valid_cold)
                    .is_err()
            );
            assert!(
                validate_series_trial_arms(&sample_arm(100, 12.0, bad, 5000.0), &valid_cold)
                    .is_err()
            );
            assert!(
                validate_series_trial_arms(&sample_arm(100, 12.0, 9.0, bad), &valid_cold).is_err()
            );
            assert!(
                validate_series_trial_arms(&valid_warm, &sample_arm(1100, bad, 11.0, 4000.0))
                    .is_err()
            );
            assert!(
                validate_series_trial_arms(&valid_warm, &sample_arm(1100, 120.0, bad, 4000.0))
                    .is_err()
            );
            assert!(
                validate_series_trial_arms(&valid_warm, &sample_arm(1100, 120.0, 11.0, bad))
                    .is_err()
            );
        }

        assert!(
            validate_series_trial_arms(
                &sample_arm(100, 1e-308, 9.0, 5000.0),
                &sample_arm(1100, 1e308, 11.0, 4000.0),
            )
            .is_err()
        );
    }
}
