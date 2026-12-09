// Each test holds the process metrics lock across awaits on its own single-threaded runtime,
// which only serializes these tests with the others that take it.
#![allow(clippy::await_holding_lock)]

use super::{Server, ShutdownConfig};
use crate::proto::osprey_coordinator_sync_action::{
    osprey_coordinator_sync_action_service_client::OspreyCoordinatorSyncActionServiceClient,
    osprey_coordinator_sync_action_service_server::{
        OspreyCoordinatorSyncActionService, OspreyCoordinatorSyncActionServiceServer,
    },
    ProcessActionRequest, ProcessActionResponse,
};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{oneshot, Semaphore};
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout, Instant};
use tonic::transport::{Channel, Endpoint};
use tonic::{Code, Request, Response, Status};
use tonic_health::pb::{
    health_check_response::ServingStatus, health_client::HealthClient, HealthCheckRequest,
};

const SYNC_SERVICE_NAME: &str =
    "osprey.rpc.osprey_coordinator.sync_action.v1.OspreyCoordinatorSyncActionService";

/// Answers each `ProcessAction` once a permit is available, so a test decides when an RPC
/// completes. Created open: every request answers at once.
#[derive(Clone)]
struct GatedService {
    gate: Arc<Semaphore>,
}

impl GatedService {
    fn open() -> Self {
        Self {
            gate: Arc::new(Semaphore::new(Semaphore::MAX_PERMITS)),
        }
    }

    fn closed() -> Self {
        Self {
            gate: Arc::new(Semaphore::new(0)),
        }
    }
}

#[tonic::async_trait]
impl OspreyCoordinatorSyncActionService for GatedService {
    async fn process_action(
        &self,
        _request: Request<ProcessActionRequest>,
    ) -> Result<Response<ProcessActionResponse>, Status> {
        let _permit = self
            .gate
            .acquire()
            .await
            .map_err(|_| Status::internal("gate closed"))?;
        Ok(Response::new(ProcessActionResponse { verdicts: None }))
    }
}

struct TestServer {
    port: u16,
    shutdown: Option<oneshot::Sender<()>>,
    serve: JoinHandle<anyhow::Result<()>>,
}

impl TestServer {
    async fn start(service: GatedService, shutdown_config: ShutdownConfig) -> Self {
        let port = free_port();
        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        let server = Server::new(
            OspreyCoordinatorSyncActionServiceServer::new(service),
            "pigeon_shutdown_test",
            port,
        )
        .with_announce_delay(None)
        .with_shutdown_config(shutdown_config)
        .with_shutdown(async move {
            let _ = shutdown_rx.await;
        });
        let serve = tokio::spawn(server.serve());
        let test_server = Self {
            port,
            shutdown: Some(shutdown_tx),
            serve,
        };
        test_server.wait_until_listening().await;
        test_server
    }

    fn endpoint(&self) -> Endpoint {
        Endpoint::from_shared(format!("http://127.0.0.1:{}", self.port)).unwrap()
    }

    async fn channel(&self) -> Channel {
        self.endpoint().connect().await.unwrap()
    }

    async fn wait_until_listening(&self) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while self.endpoint().connect().await.is_err() {
            assert!(Instant::now() < deadline, "server never started listening");
            sleep(Duration::from_millis(10)).await;
        }
    }

    fn signal_shutdown(&mut self) {
        self.shutdown.take().unwrap().send(()).unwrap();
    }
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

async fn health(channel: Channel, service: &str) -> ServingStatus {
    let response = HealthClient::new(channel)
        .check(HealthCheckRequest {
            service: service.to_owned(),
        })
        .await
        .unwrap();
    ServingStatus::try_from(response.into_inner().status).unwrap()
}

async fn process_action(channel: Channel) -> Result<ProcessActionResponse, Code> {
    OspreyCoordinatorSyncActionServiceClient::new(channel)
        .process_action(ProcessActionRequest::default())
        .await
        .map(Response::into_inner)
        .map_err(|status| status.code())
}

#[tokio::test]
async fn health_reports_not_serving_as_soon_as_shutdown_is_signalled() {
    let _lock = crate::metrics::v2::process_metrics_test_lock();
    let mut server = TestServer::start(
        GatedService::open(),
        ShutdownConfig {
            drain_delay: Duration::from_secs(1),
            in_flight_timeout: Duration::from_secs(1),
        },
    )
    .await;
    let channel = server.channel().await;
    for service in ["", SYNC_SERVICE_NAME] {
        assert_eq!(
            health(channel.clone(), service).await,
            ServingStatus::Serving
        );
    }

    server.signal_shutdown();
    sleep(Duration::from_millis(200)).await;

    // The kubelet's gRPC probe asks for the empty service name, so it must fail too.
    for service in ["", SYNC_SERVICE_NAME] {
        assert_eq!(
            health(channel.clone(), service).await,
            ServingStatus::NotServing,
            "service {service:?}"
        );
    }
    assert!(!server.serve.is_finished());
    timeout(Duration::from_secs(5), &mut server.serve)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn requests_keep_succeeding_during_the_drain_delay() {
    let _lock = crate::metrics::v2::process_metrics_test_lock();
    let drain_delay = Duration::from_millis(800);
    let mut server = TestServer::start(
        GatedService::open(),
        ShutdownConfig {
            drain_delay,
            in_flight_timeout: Duration::from_secs(1),
        },
    )
    .await;
    let existing_connection = server.channel().await;
    process_action(existing_connection.clone()).await.unwrap();

    server.signal_shutdown();
    let signalled_at = Instant::now();
    sleep(Duration::from_millis(100)).await;

    process_action(existing_connection.clone())
        .await
        .expect("an existing connection is served during the drain delay");
    process_action(server.channel().await)
        .await
        .expect("a new connection is accepted during the drain delay");
    assert!(signalled_at.elapsed() < drain_delay);

    timeout(Duration::from_secs(5), &mut server.serve)
        .await
        .expect("server exits after the drain delay")
        .unwrap()
        .unwrap();
    assert!(signalled_at.elapsed() >= drain_delay);
    assert!(
        server.endpoint().connect().await.is_err(),
        "the listener is closed once the server has stopped"
    );
}

#[tokio::test]
async fn in_flight_requests_complete_before_the_server_exits() {
    let _lock = crate::metrics::v2::process_metrics_test_lock();
    let service = GatedService::closed();
    let gate = service.gate.clone();
    let mut server = TestServer::start(
        service,
        ShutdownConfig {
            drain_delay: Duration::from_millis(100),
            in_flight_timeout: Duration::from_secs(10),
        },
    )
    .await;
    let in_flight = tokio::spawn(process_action(server.channel().await));
    sleep(Duration::from_millis(100)).await;

    server.signal_shutdown();
    sleep(Duration::from_millis(500)).await;
    assert!(
        !server.serve.is_finished(),
        "the server waits for the in-flight request after the drain delay"
    );
    assert!(!in_flight.is_finished());

    gate.add_permits(1);
    in_flight
        .await
        .unwrap()
        .expect("the in-flight request completes successfully");
    timeout(Duration::from_secs(5), &mut server.serve)
        .await
        .expect("server exits once in-flight requests finish")
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn in_flight_timeout_bounds_the_shutdown() {
    let _lock = crate::metrics::v2::process_metrics_test_lock();
    let drain_delay = Duration::from_millis(100);
    let in_flight_timeout = Duration::from_millis(500);
    let mut server = TestServer::start(
        GatedService::closed(),
        ShutdownConfig {
            drain_delay,
            in_flight_timeout,
        },
    )
    .await;
    let stuck = tokio::spawn(process_action(server.channel().await));
    sleep(Duration::from_millis(100)).await;

    server.signal_shutdown();
    let signalled_at = Instant::now();
    timeout(Duration::from_secs(5), &mut server.serve)
        .await
        .expect("a stuck request does not hold the server past the in-flight timeout")
        .unwrap()
        .unwrap();
    let elapsed = signalled_at.elapsed();
    assert!(elapsed >= drain_delay + in_flight_timeout, "{elapsed:?}");
    assert!(elapsed < drain_delay + in_flight_timeout + Duration::from_secs(2));
    assert!(timeout(Duration::from_secs(5), stuck)
        .await
        .unwrap()
        .unwrap()
        .is_err());
}
