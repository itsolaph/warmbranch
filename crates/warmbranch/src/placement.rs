//! Pin residency and execution placement are two different guarantees.
use crate::virtax_client::VirtaxClient;
use anyhow::{Result, anyhow, bail, ensure};
use std::time::{Duration, Instant};
use warmbranch_proto::virtax::{cluster::learner, control::cluster::NodesAnswer, machine::Pinned};

const WAIT_LOCAL_TIMEOUT: Duration = Duration::from_secs(120);
const WAIT_LOCAL_POLL: Duration = Duration::from_millis(250);

pub fn check(requested: Option<&str>, actual: Option<&str>) -> Result<()> {
    if let Some(w) = requested {
        ensure!(
            actual == Some(w),
            "running machine is not on requested worker; reconcile before retrying"
        );
    }
    Ok(())
}

fn whole(p: Option<&Pinned>, target: &str) -> Result<bool> {
    let p = p.ok_or_else(|| {
        anyhow::anyhow!("explicit placement requires a pinned snapshot; capture with --pin true")
    })?;
    ensure!(
        p.to.is_empty() || p.to.iter().any(|n| n == target),
        "worker outside point pin targets"
    );
    Ok(p.on.iter().any(|n| n == target))
}

fn ensure_worker_admitted(nodes: &NodesAnswer, target: &str) -> Result<()> {
    let member = nodes.members.iter().find(|m| {
        matches!(
            m.node.as_ref().and_then(|n| n.kind.as_ref()),
            Some(learner::Kind::Worker(w)) if w.name == target
        )
    });
    let Some(member) = member else {
        bail!("requested worker not found");
    };
    ensure!(
        member.health == 0 && member.membership == 0 && member.placement.unwrap_or_default() == 0,
        "worker unavailable, draining or excluded"
    );
    Ok(())
}

// Only classify explicit worker-local disk messages. In particular the shared
// pool and the worker's local cache are not interchangeable capacity signals.
fn waiting_category(waiting: Option<&str>) -> &'static str {
    let hint = waiting.unwrap_or_default().trim().to_ascii_lowercase();
    if hint.is_empty() {
        "none"
    } else if hint.contains("own disk") && (hint.contains("no room") || hint.contains("short of")) {
        "local_disk_shortage"
    } else {
        "unknown"
    }
}

fn progress(pin: &Pinned, present: bool) -> String {
    format!(
        "resident={}/{}, target_present={}, waiting={}",
        pin.on.len(),
        pin.workers,
        present,
        waiting_category(pin.waiting.as_deref())
    )
}

async fn check_target(v: &VirtaxClient, target: &str) -> Result<()> {
    let nodes = v
        .cluster_nodes()
        .await
        .map_err(|_| anyhow!("failed to query cluster nodes"))?;
    ensure_worker_admitted(&nodes, target)
}

pub async fn wait_local(v: &VirtaxClient, point: &str, target: &str) -> Result<u64> {
    wait_bounded(v, point, target, WAIT_LOCAL_TIMEOUT).await
}

async fn wait_bounded(
    v: &VirtaxClient,
    point: &str,
    target: &str,
    timeout: Duration,
) -> Result<u64> {
    let start = Instant::now();
    let mut last = String::from("no point sample observed");
    tokio::time::timeout(timeout, async {
        check_target(v, target).await?;
        let mut waited = false;
        loop {
            let p = v
                .point_get(point)
                .await
                .map_err(|_| anyhow!("failed to query point residency"))?;
            ensure!(
                p.id == point && p.ready && p.failed.is_none() && p.doubtful.is_none(),
                "Point identity or readiness check failed"
            );
            let present = whole(p.pinned.as_ref(), target)?;
            if let Some(pin) = &p.pinned {
                last = progress(pin, present);
            }
            if present {
                if waited {
                    check_target(v, target).await?;
                }
                return Ok(start.elapsed().as_millis() as u64);
            }
            waited = true;
            tokio::time::sleep(WAIT_LOCAL_POLL).await;
        }
    })
    .await
    .map_err(|_| anyhow!("placement check timed out after {timeout:?} ({last})"))?
}

#[cfg(test)]
#[path = "placement_rpc_tests.rs"]
mod rpc_tests;

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn waits_for_the_named_copy_not_a_replica_count() {
        let mut p = Pinned {
            on: vec!["a".into()],
            workers: 1,
            ..Default::default()
        };
        assert!(!whole(Some(&p), "b").unwrap());
        p.to = vec!["a".into()];
        assert!(whole(Some(&p), "b").is_err());
        assert!(whole(None, "a").is_err());
        assert!(whole(Some(&p), "a").unwrap());
    }
    #[test]
    fn refuses_wrong_or_unobserved_placement() {
        assert!(check(Some("b"), Some("a")).is_err());
        assert!(check(Some("b"), None).is_err());
        assert!(check(Some("b"), Some("b")).is_ok());
        assert!(check(None, Some("a")).is_ok());
    }

    #[test]
    fn local_disk_signal_is_redacted_and_not_a_residency_decision() {
        let mut pin = Pinned {
            workers: 2,
            waiting: Some("workers' own disks have no room, private-name by 3 GiB".into()),
            ..Default::default()
        };
        assert_eq!(
            progress(&pin, false),
            "resident=0/2, target_present=false, waiting=local_disk_shortage"
        );
        assert!(!whole(Some(&pin), "b").unwrap());
        pin.on.push("a".into());
        assert!(!whole(Some(&pin), "b").unwrap());
        pin.on.push("b".into());
        assert!(whole(Some(&pin), "b").unwrap());
        assert_eq!(waiting_category(None), "none");
        assert_eq!(waiting_category(Some("shared pool has no room")), "unknown");
    }
    #[test]
    fn rejects_missing_excluded_or_unhealthy_worker() {
        use warmbranch_proto::virtax::cluster::{Learner, Member, Worker};
        let mut nodes = NodesAnswer::default();
        assert!(ensure_worker_admitted(&nodes, "a").is_err());
        nodes.members.push(Member {
            node: Some(Learner {
                kind: Some(learner::Kind::Worker(Worker {
                    name: "a".into(),
                    ..Default::default()
                })),
            }),
            ..Default::default()
        });
        for (health, membership, placement, allowed) in [
            (0, 0, 0, true),
            (0, 0, 1, false),
            (0, 1, 0, false),
            (1, 0, 0, false),
        ] {
            let m = &mut nodes.members[0];
            m.health = health;
            m.membership = membership;
            m.placement = Some(placement);
            assert_eq!(ensure_worker_admitted(&nodes, "a").is_ok(), allowed);
        }
    }
}
