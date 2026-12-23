//! Pin residency and execution placement are two different guarantees.
use crate::virtax_client::VirtaxClient;
use anyhow::{Result, bail, ensure};
use std::time::{Duration, Instant};
use warmbranch_proto::virtax::{cluster::learner, machine::Pinned};

pub fn check(requested: Option<&str>, actual: Option<&str>) -> Result<()> {
    if let Some(w) = requested {
        ensure!(
            actual == Some(w),
            "running machine is not on requested worker {w:?}; reconcile before retrying"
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

pub async fn wait_local(v: &VirtaxClient, point: &str, target: &str) -> Result<u64> {
    let start = Instant::now();
    tokio::time::timeout(Duration::from_secs(120), async {
        let nodes=v.cluster_nodes().await?;
        let m=nodes.members.iter().find(|m| matches!(m.node.as_ref().and_then(|n| n.kind.as_ref()),Some(learner::Kind::Worker(w)) if w.name==target));
        let Some(m)=m else {bail!("no such worker: {target:?}")};
        ensure!(m.health==0 && m.membership==0 && m.placement.unwrap_or_default()==0,"worker unavailable, draining or excluded");
        loop {
            let p=v.point_get(point).await?;
            if whole(p.pinned.as_ref(),target)? {return Ok(start.elapsed().as_millis() as u64);}
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }).await.map_err(|_|anyhow::anyhow!("point not resident on requested worker after 120 seconds"))?
}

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
}
