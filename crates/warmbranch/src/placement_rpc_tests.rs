//! Protocol-level tests using only a temporary loopback listener.
use super::*;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{Request, Response, Status};
use warmbranch_proto::virtax::{
    cluster::{Learner, Member, Worker},
    control::{cluster as c, point as p},
    machine::Point,
};

#[derive(Clone, Copy)]
enum AfterCopy {
    Serving,
    Excluded,
    Missing,
}

#[derive(Clone)]
struct Fixture {
    gets: Arc<AtomicUsize>,
    after: AfterCopy,
}

#[tonic::async_trait]
impl c::cluster_server::Cluster for Fixture {
    async fn nodes(&self, _: Request<c::NodesRequest>) -> Result<Response<NodesAnswer>, Status> {
        let copied = self.gets.load(Ordering::SeqCst) >= 2;
        if copied && matches!(self.after, AfterCopy::Missing) {
            return Ok(Response::new(NodesAnswer::default()));
        }
        let excluded = copied && matches!(self.after, AfterCopy::Excluded);
        let worker = Worker {
            name: "target".into(),
            ..Default::default()
        };
        let member = Member {
            node: Some(Learner {
                kind: Some(learner::Kind::Worker(worker)),
            }),
            placement: Some(i32::from(excluded)),
            ..Default::default()
        };
        Ok(Response::new(NodesAnswer {
            members: vec![member],
            ..Default::default()
        }))
    }
}

#[tonic::async_trait]
impl p::point_server::Point for Fixture {
    async fn get(&self, request: Request<p::GetRequest>) -> Result<Response<Point>, Status> {
        let id = request.into_inner().point;
        match id.as_str() {
            "stall" => return std::future::pending().await,
            "error" => return Err(Status::internal("do-not-print")),
            _ => (),
        }
        let first = self.gets.fetch_add(1, Ordering::SeqCst) == 0;
        let mut point = Point {
            ready: id != "not-ready",
            doubtful: (id == "doubtful").then(|| "do-not-print".into()),
            id,
            pinned: Some(Pinned {
                workers: 2,
                on: vec!["other".into()],
                ..Default::default()
            }),
            ..Default::default()
        };
        if !first {
            point.pinned.as_mut().unwrap().on.push("target".into());
        }
        Ok(Response::new(point))
    }
}

async fn fixture(after: AfterCopy) -> (VirtaxClient, Fixture, tokio::task::JoinHandle<()>) {
    let socket = tokio::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap();
    let uri = format!("http://{}", socket.local_addr().unwrap());
    let fixture = Fixture {
        after,
        gets: Arc::default(),
    };
    let server = tonic::transport::Server::builder()
        .add_service(c::cluster_server::ClusterServer::new(fixture.clone()))
        .add_service(p::point_server::PointServer::new(fixture.clone()));
    let task = tokio::spawn(async move {
        server
            .serve_with_incoming(TcpListenerStream::new(socket))
            .await
            .unwrap();
    });
    (
        VirtaxClient::connect(&uri, None).await.unwrap(),
        fixture,
        task,
    )
}

#[tokio::test]
async fn placement_rechecks_membership_after_copy() {
    for after in [AfterCopy::Serving, AfterCopy::Excluded, AfterCopy::Missing] {
        let (client, fixture, task) = fixture(after).await;
        let result = wait_local(&client, "delayed", "target").await;
        assert_eq!(fixture.gets.load(Ordering::SeqCst), 2);
        match after {
            AfterCopy::Serving => {
                result.unwrap();
            }
            AfterCopy::Excluded => assert!(result.unwrap_err().to_string().contains("excluded")),
            AfterCopy::Missing => assert!(result.unwrap_err().to_string().contains("not found")),
        }
        task.abort();
    }
}

#[tokio::test]
async fn invalid_point_rpc_failure_and_stalled_read_are_closed() {
    let (client, _, task) = fixture(AfterCopy::Serving).await;
    for (id, expected) in [
        ("not-ready", "readiness"),
        ("doubtful", "readiness"),
        ("error", "failed to query"),
    ] {
        let err = wait_local(&client, id, "target").await.unwrap_err();
        assert!(err.to_string().contains(expected));
        assert!(!format!("{err:?}").contains("do-not-print"));
    }
    let err = wait_bounded(&client, "stall", "target", Duration::from_millis(100))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("no point sample observed"));
    task.abort();
}
