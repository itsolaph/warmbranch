//! Whole-worker pressure, not a count of physical CoW pages. Keep the same
//! source and pinned point alive in both arms and sample distinct telemetry updates.
use crate::{
    journal::{Journal, now_ms},
    ops::{self, ContextConfig, InitSourceOpts},
    virtax_client::VirtaxClient,
};
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::{io::Write, path::Path, time::Duration};
use warmbranch_proto::virtax::cluster::learner;
const MIB: u64 = 1 << 20;
const SIZE: u64 = 384 * MIB;
const SCALE: u32 = 4;

fn opts(name: &str, password: &str) -> InitSourceOpts {
    InitSourceOpts {
        name: name.into(),
        image: "postgres:17-alpine".into(),
        cpus: 1,
        memory_mb: SIZE / MIB,
        disk_gb: 1,
        database: "bench".into(),
        target_relation: "pgbench_accounts".into(),
        password: password.into(),
        shared_buffers: "112MB".into(),
        port: None,
        seed_pgbench_scale: SCALE,
        prewarm: true,
        host_service_endpoint: ops::DEFAULT_HOST_SERVICE_ENDPOINT.into(),
    }
}
fn median3(mut a: [u64; 3]) -> u64 {
    a.sort_unstable();
    a[1]
}
fn delta_bytes(before: u64, after: u64) -> i128 {
    i128::from(after) - i128::from(before)
}
fn parse_linux_sample(text: &str, addr: &str, expected_total: u64) -> Result<(u64, Value)> {
    let mut rows = text.lines();
    let addr: std::net::IpAddr = addr.parse().context("worker address must be an IP")?;
    ensure!(
        rows.next()
            .context("missing addresses")?
            .split_whitespace()
            .any(|s| s.parse::<std::net::IpAddr>().ok() == Some(addr)),
        "probe is not on the expected worker"
    );
    let fields: Vec<_> = rows.collect();
    let kb = |key: &str| -> Result<u64> {
        let row = fields
            .iter()
            .find_map(|s| s.strip_prefix(key))
            .context("missing meminfo counter")?;
        let num = row
            .trim()
            .strip_suffix(" kB")
            .context("bad meminfo units")?
            .parse::<u64>()?;
        num.checked_mul(1024).context("meminfo overflow")
    };
    let total = kb("MemTotal:")?;
    let available = kb("MemAvailable:")?;
    ensure!(
        total == expected_total && available <= total && total > 0,
        "worker memory mismatch"
    );
    ensure!(
        kb("SwapTotal:")? == 0,
        "disable OS swap on the dedicated worker"
    );
    Ok((
        total - available,
        json!({"total_bytes":total,"available_bytes":available,"swap_total_bytes":0}),
    ))
}
async fn linux_sample(alias: &str, addr: &str, total: u64) -> Result<(u64, Value)> {
    ensure!(
        !alias.is_empty()
            && !alias.starts_with('-')
            && alias
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b".-_".contains(&c)),
        "expected a trusted SSH alias"
    );
    let out = tokio::time::timeout(
        Duration::from_secs(10),
        tokio::process::Command::new("ssh")
            .args([
                "-o",
                "BatchMode=yes",
                "-o",
                "StrictHostKeyChecking=yes",
                "-o",
                "ClearAllForwardings=yes",
                "-o",
                "ForwardAgent=no",
                "--",
                alias,
                "hostname -I && cat /proc/meminfo",
            ])
            .env_remove("VIRTAX_API_KEY")
            .env_remove("PGPASSWORD")
            .kill_on_drop(true)
            .output(),
    )
    .await
    .context("worker probe timed out")??;
    ensure!(out.status.success(), "worker probe failed");
    parse_linux_sample(std::str::from_utf8(&out.stdout)?, addr, total)
}
async fn pressure(
    v: &VirtaxClient,
    count: u32,
    probe: Option<&str>,
    expected_worker: &str,
) -> Result<(u64, Value)> {
    let mut raw = Vec::new();
    let expected = u64::from(count) * SIZE;
    let mut samples = [0; 3];
    let mut acquired = 0;
    for _ in 0..24 {
        tokio::time::sleep(Duration::from_secs(2)).await;
        let nodes = v.cluster_nodes().await?;
        let mut workers = nodes.members.iter().filter(|m| {
            matches!(
                m.node.as_ref().and_then(|n| n.kind.as_ref()),
                Some(learner::Kind::Worker(_))
            )
        });
        let w = workers.next().context("no worker")?;
        ensure!(
            workers.next().is_none() && w.health == 0,
            "use one dedicated healthy worker"
        );
        ensure!(
            matches!(w.node.as_ref().and_then(|node| node.kind.as_ref()),Some(learner::Kind::Worker(found)) if found.name == expected_worker),
            "worker identity changed during measurement"
        );
        if w.memory_given != Some(expected) {
            acquired = 0;
            raw.clear();
            continue;
        }
        ensure!(
            w.memory_put_away.context("missing page-out telemetry")? == 0,
            "worker has paged out guest memory"
        );
        let (value, detail) = if let Some(alias) = probe {
            let Some(learner::Kind::Worker(node)) = w.node.as_ref().and_then(|n| n.kind.as_ref())
            else {
                anyhow::bail!("missing worker")
            };
            linux_sample(
                alias,
                &node.at,
                w.memory_total.context("missing worker size")?,
            )
            .await?
        } else {
            (
                w.memory_in_use.context("missing worker memory metric")?,
                Value::Null,
            )
        };
        // Member has no heartbeat sequence. Unchanged values cannot establish freshness.
        if samples[..acquired].contains(&value) {
            continue;
        }
        if probe.is_some() {
            raw.push(detail);
        }
        samples[acquired] = value;
        acquired += 1;
        if acquired == 3 {
            let used = median3(samples);
            return Ok((
                used,
                json!({"memory_given":expected,"memory_in_use_samples":samples,"median_bytes":used,"linux_samples":raw,"memory_put_away":0}),
            ));
        }
    }
    anyhow::bail!("did not see three fresh memory readings with {expected} bytes assigned")
}
async fn destroy(v: &VirtaxClient, c: &ContextConfig, names: &mut Vec<String>) -> Result<()> {
    let mut errors = Vec::new();
    while let Some(name) = names.pop() {
        errors.extend(ops::cleanup_named_best_effort(v, c, &name).await);
    }
    ensure!(errors.is_empty(), "density cleanup: {}", errors.join("; "));
    Ok(())
}
fn checkpoint(file: &mut std::fs::File, report: &Value) -> Result<()> {
    use std::io::Seek;
    file.rewind()?;
    serde_json::to_writer_pretty(&mut *file, report)?;
    writeln!(file)?;
    let len = file.stream_position()?;
    file.set_len(len)?;
    file.sync_all()?;
    Ok(())
}
pub async fn run(
    v: &VirtaxClient,
    c: &ContextConfig,
    n: u32,
    path: &Path,
    independent_first: bool,
    probe: Option<&str>,
) -> Result<()> {
    ensure!((1..=32).contains(&n), "branches must be between 1 and 32");
    let j = Journal::open(&c.db_path)?;
    ensure!(
        j.list_sources()?.is_empty()
            && j.list_snapshots()?.is_empty()
            && j.list_branches()?.is_empty()
            && j.list_incomplete_ops()?.is_empty(),
        "use a new empty journal"
    );
    let totals = v.cluster_totals().await?;
    ensure!(
        totals.workers == 1 && totals.machines == 0,
        "dedicated empty one-worker cluster required"
    );
    ensure!(
        totals.memory.saturating_sub(totals.memory_used) > SIZE * (u64::from(n) + 1),
        "not enough free memory for a conservative trial"
    );
    let password =
        std::env::var("PGPASSWORD").context("set PGPASSWORD for the disposable density trial")?;
    ensure!(!password.is_empty(), "empty PGPASSWORD");
    let mut file = std::fs::File::create_new(path)?;
    let mut report = json!({"complete":false,"branches":n,"guest_bytes":SIZE,"scale":SCALE,"samples":[],"metric":"worker MemTotal minus MemAvailable, not a CoW page counter"});
    report["sampling"] = json!(if probe.is_some() {
        "linux_meminfo_over_ssh"
    } else {
        "cluster_nodes"
    });
    checkpoint(&mut file, &report)?;
    let prefix = format!("d{}", now_ms());
    let source = format!("{prefix}-src");
    let point = format!("{prefix}-snap");
    let mut owned = Vec::new();
    let mut group = Vec::new();
    let result: Result<()> = async {
        owned.push(source.clone());
        let seed=ops::init_source(v,c,opts(&source,&password)).await?;
        ensure!(seed.resident_buffers_target>0,"empty working set");
        ops::check_residency(v,&seed.source.machine_id,&seed.source,true).await?;
        owned.push(point.clone());
        let snap=ops::create_snapshot(v,c,&source,&point,true,true,3000).await?;
        let worker=v.machine_get(&seed.source.machine_id).await?.on.context("no source placement")?;
        crate::placement::wait_local(v,&snap.snapshot.point_id,&worker).await?;
        report["source_buffers"]=json!(seed.resident_buffers_target);
        for independent in [independent_first,!independent_first] {
            let (base,baseline)=pressure(v,1,probe,&worker).await?;
            let arm=if independent {"independent"}else{"fork"};
            let mut minimum=u64::MAX;
            for i in 1..=n {
                let name=format!("{prefix}-{arm}-{i}");
                group.push(name.clone());
                let buffers=if independent {
                    let r=ops::init_source(v,c,opts(&name,&password)).await?;
                    ops::check_residency(v,&r.source.machine_id,&r.source,true).await?;
                    r.resident_buffers_target
                }else{
                    let r=ops::create_branch_on(v,c,&point,&name,None,false,Some(&worker)).await?;
                    ensure!(r.postmaster_preserved && r.writable,"fork did not preserve a writable postmaster");
                    ops::check_residency(v,&r.branch.machine_id,&seed.source,true).await?;
                    r.branch.resident_buffers_target
                };
                ensure!(buffers==seed.resident_buffers_target,"working sets differ: {buffers} vs {}",seed.resident_buffers_target);
                minimum=minimum.min(buffers);
                if i.is_power_of_two() || i==n {
                    let (used,sample)=pressure(v,i+1,probe,&worker).await?;
                    let machines=v.list_machines().await?;
                    ensure!(machines.len()==(i+1) as usize && machines.iter().all(|m|m.phase()==warmbranch_proto::virtax::machine::Phase::Running && m.on.as_deref()==Some(worker.as_str())),"expected every guest running on the source worker");
                    let delta=delta_bytes(base,used);
                    report["samples"].as_array_mut().unwrap().push(json!({"arm":arm,"n":i,"baseline":baseline,"plateau":sample,"delta_bytes":delta,"min_buffers_at_creation":minimum}));
                    checkpoint(&mut file,&report)?;
                    eprintln!("{arm}: {i} additional running guests, worker delta {delta} bytes");
                }
            }
            destroy(v,c,&mut group).await?;
        }
        Ok(())
    }
    .await;
    owned.extend(group);
    let clean = destroy(v, c, &mut owned).await;
    if let Err(problem) = result {
        if let Err(cleanup) = clean {
            return Err(problem.context(format!("trial failed; {cleanup:#}")));
        }
        return Err(problem.context("incomplete density trial"));
    }
    clean?;
    ensure!(
        j.list_incomplete_ops()?.is_empty()
            && j.list_sources()?.is_empty()
            && j.list_branches()?.is_empty()
            && j.list_snapshots()?.is_empty(),
        "journal not empty after cleanup"
    );
    ensure!(
        v.list_machines().await?.is_empty(),
        "guests remained after cleanup"
    );
    report["complete"] = json!(true);
    checkpoint(&mut file, &report)?;
    println!("{report}");
    Ok(())
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn linux_probe_requires_matching_worker_and_no_swap() {
        let sample =
            "192.0.2.1 127.0.0.1\nMemTotal:  256 kB\nMemAvailable:  160 kB\nSwapTotal: 0 kB\n";
        assert_eq!(
            parse_linux_sample(sample, "192.0.2.1", 256 * 1024)
                .unwrap()
                .0,
            96 * 1024
        );
        assert!(parse_linux_sample(sample, "192.0.2.2", 256 * 1024).is_err());
        assert!(parse_linux_sample(sample, "192.0.2.1", 64).is_err());
        assert!(
            parse_linux_sample(
                &sample.replace("SwapTotal: 0", "SwapTotal: 1"),
                "192.0.2.1",
                256 * 1024
            )
            .is_err()
        );
    }
    #[test]
    fn negative_deltas_are_not_silently_clamped() {
        assert_eq!(delta_bytes(110, 99), -11);
        assert_eq!(median3([101, 99, 5000]), 101);
    }
    #[test]
    fn report_rewrite_removes_stale_tail() {
        let mut f = tempfile::tempfile().unwrap();
        checkpoint(&mut f, &json!({"complete":false,"attempt":1})).unwrap();
        checkpoint(&mut f, &json!({"complete":true})).unwrap();
        use std::io::Seek;
        f.rewind().unwrap();
        assert_eq!(
            serde_json::from_reader::<_, Value>(f).unwrap(),
            json!({"complete":true})
        );
    }
}
