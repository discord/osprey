// Each test holds the process metrics lock across awaits on its own single-threaded runtime,
// which only serializes these tests with the others that take it.
#![allow(clippy::await_holding_lock)]

use super::{Server, ShutdownConfig, DEREGISTER_TIMEOUT};
use crate::etcd::Client as EtcdClient;
use crate::proto::osprey_coordinator_sync_action::{
    osprey_coordinator_sync_action_service_client::OspreyCoordinatorSyncActionServiceClient,
    osprey_coordinator_sync_action_service_server::{
        OspreyCoordinatorSyncActionService, OspreyCoordinatorSyncActionServiceServer,
    },
    ProcessActionRequest, ProcessActionResponse,
};
use futures::StreamExt;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::net::TcpStream;
use tokio::sync::{oneshot, Semaphore};
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout, Instant};
use tonic::transport::{Channel, Endpoint, Uri};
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
    served: Arc<AtomicUsize>,
}

impl GatedService {
    fn open() -> Self {
        Self::with_permits(Semaphore::MAX_PERMITS)
    }

    fn closed() -> Self {
        Self::with_permits(0)
    }

    fn with_permits(permits: usize) -> Self {
        Self {
            gate: Arc::new(Semaphore::new(permits)),
            served: Arc::new(AtomicUsize::new(0)),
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
        self.served.fetch_add(1, Ordering::Relaxed);
        Ok(Response::new(ProcessActionResponse { verdicts: None }))
    }
}

struct TestServer {
    addr: SocketAddr,
    shutdown: Option<oneshot::Sender<()>>,
    serve: JoinHandle<anyhow::Result<()>>,
}

impl TestServer {
    async fn start(service: GatedService, shutdown_config: ShutdownConfig) -> Self {
        Self::start_with(service, shutdown_config, |server| server).await
    }

    /// Starts a server on a listener bound here, so no other test can take its port.
    async fn start_with(
        service: GatedService,
        shutdown_config: ShutdownConfig,
        configure: impl FnOnce(Server) -> Server,
    ) -> Self {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        let server = Server::new(
            OspreyCoordinatorSyncActionServiceServer::new(service),
            "pigeon_shutdown_test",
            0,
        )
        .with_listener(listener)
        .unwrap()
        .with_announce_delay(None)
        .with_shutdown_config(shutdown_config)
        .with_shutdown(async move {
            let _ = shutdown_rx.await;
        });
        let serve = tokio::spawn(configure(server).serve());
        let test_server = Self {
            addr,
            shutdown: Some(shutdown_tx),
            serve,
        };
        test_server.wait_until_listening().await;
        test_server
    }

    fn endpoint(&self) -> Endpoint {
        Endpoint::from_shared(format!("http://{}", self.addr)).unwrap()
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

    fn signal_shutdown(&mut self) -> Instant {
        self.shutdown.take().unwrap().send(()).unwrap();
        Instant::now()
    }

    async fn stopped_within(&mut self, limit: Duration) {
        timeout(limit, &mut self.serve)
            .await
            .unwrap_or_else(|_| panic!("server still running after {limit:?}"))
            .unwrap()
            .unwrap();
    }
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
    process_action_status(channel)
        .await
        .map_err(|status| status.code())
}

async fn process_action_status(channel: Channel) -> Result<ProcessActionResponse, Box<Status>> {
    OspreyCoordinatorSyncActionServiceClient::new(channel)
        .process_action(ProcessActionRequest::default())
        .await
        .map(Response::into_inner)
        .map_err(Box::new)
}

/// Whether the request was queued on a connection that closed, after GOAWAY, before the request
/// was sent. grpc-core retries these transparently; tonic does not.
fn never_sent(status: &Status) -> bool {
    let mut source = std::error::Error::source(status);
    while let Some(error) = source {
        if error
            .downcast_ref::<hyper::Error>()
            .is_some_and(hyper::Error::is_canceled)
        {
            return true;
        }
        source = error.source();
    }
    false
}

fn config(drain_delay: Duration, in_flight_timeout: Duration) -> ShutdownConfig {
    ShutdownConfig {
        drain_delay,
        in_flight_timeout,
    }
}

#[tokio::test]
async fn health_reports_not_serving_as_soon_as_shutdown_is_signalled() {
    let _lock = crate::metrics::v2::process_metrics_test_lock();
    let mut server = TestServer::start(
        GatedService::open(),
        config(Duration::from_secs(1), Duration::from_secs(1)),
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
    server.stopped_within(Duration::from_secs(5)).await;
}

#[tokio::test]
async fn watch_on_the_empty_service_name_reports_the_drain() {
    let _lock = crate::metrics::v2::process_metrics_test_lock();
    let mut server = TestServer::start(
        GatedService::open(),
        config(Duration::from_secs(2), Duration::from_secs(1)),
    )
    .await;
    let mut statuses = HealthClient::new(server.channel().await)
        .watch(HealthCheckRequest {
            service: String::new(),
        })
        .await
        .unwrap()
        .into_inner()
        .map(|response| ServingStatus::try_from(response.unwrap().status).unwrap());
    let next = Duration::from_secs(1);
    assert_eq!(
        timeout(next, statuses.next()).await.unwrap(),
        Some(ServingStatus::Serving)
    );

    server.signal_shutdown();
    assert_eq!(
        timeout(next, statuses.next()).await.unwrap(),
        Some(ServingStatus::NotServing)
    );
    assert!(
        !server.serve.is_finished(),
        "NOT_SERVING arrives during the drain delay"
    );
    server.stopped_within(Duration::from_secs(5)).await;
}

#[tokio::test]
async fn requests_keep_succeeding_during_the_drain_delay() {
    let _lock = crate::metrics::v2::process_metrics_test_lock();
    let drain_delay = Duration::from_secs(3);
    let mut server = TestServer::start(
        GatedService::open(),
        config(drain_delay, Duration::from_secs(1)),
    )
    .await;
    let existing_connection = server.channel().await;
    process_action(existing_connection.clone()).await.unwrap();

    let signalled_at = server.signal_shutdown();
    sleep(Duration::from_millis(100)).await;

    process_action(existing_connection.clone())
        .await
        .expect("an existing connection is served during the drain delay");
    process_action(server.channel().await)
        .await
        .expect("a new connection is accepted during the drain delay");
    assert!(signalled_at.elapsed() < drain_delay);

    server.stopped_within(Duration::from_secs(10)).await;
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
        config(Duration::from_millis(100), Duration::from_secs(10)),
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
    server.stopped_within(Duration::from_secs(5)).await;
}

#[tokio::test]
async fn in_flight_timeout_bounds_the_shutdown() {
    let _lock = crate::metrics::v2::process_metrics_test_lock();
    let drain_delay = Duration::from_millis(100);
    let in_flight_timeout = Duration::from_millis(500);
    let mut server = TestServer::start(
        GatedService::closed(),
        config(drain_delay, in_flight_timeout),
    )
    .await;
    let stuck = tokio::spawn(process_action(server.channel().await));
    sleep(Duration::from_millis(100)).await;

    let signalled_at = server.signal_shutdown();
    server.stopped_within(Duration::from_secs(5)).await;
    let elapsed = signalled_at.elapsed();
    assert!(elapsed >= drain_delay + in_flight_timeout, "{elapsed:?}");
    assert!(elapsed < drain_delay + in_flight_timeout + Duration::from_secs(2));
    assert!(timeout(Duration::from_secs(5), stuck)
        .await
        .unwrap()
        .unwrap()
        .is_err());
}

#[tokio::test]
async fn a_signal_during_the_announce_delay_still_drains() {
    let _lock = crate::metrics::v2::process_metrics_test_lock();
    let drain_delay = Duration::from_millis(500);
    let in_flight_timeout = Duration::from_millis(500);
    let mut server = TestServer::start_with(
        GatedService::open(),
        config(drain_delay, in_flight_timeout),
        |server| server.with_announce_delay(Some(Duration::from_secs(600))),
    )
    .await;
    let channel = server.channel().await;

    let signalled_at = server.signal_shutdown();
    sleep(Duration::from_millis(100)).await;
    assert_eq!(health(channel, "").await, ServingStatus::NotServing);
    server
        .stopped_within(drain_delay + in_flight_timeout + Duration::from_secs(3))
        .await;
    assert!(signalled_at.elapsed() >= drain_delay);
}

#[tokio::test]
async fn an_unreachable_etcd_does_not_hold_up_the_drain() {
    let _lock = crate::metrics::v2::process_metrics_test_lock();
    let drain_delay = Duration::from_millis(500);
    let in_flight_timeout = Duration::from_millis(500);
    let mut server = TestServer::start_with(
        GatedService::open(),
        config(drain_delay, in_flight_timeout),
        |server| {
            // Nothing listens on port 1, so every etcd request fails.
            server
                .with_etcd_client(EtcdClient::new(&["http://127.0.0.1:1"]).unwrap())
                .with_standard_registration("pigeon_shutdown_test", Some("127.0.0.1"))
        },
    )
    .await;
    // Let the announcer fail to register at least once.
    sleep(Duration::from_millis(500)).await;

    let signalled_at = server.signal_shutdown();
    server
        .stopped_within(
            (drain_delay + in_flight_timeout).max(DEREGISTER_TIMEOUT) + Duration::from_secs(3),
        )
        .await;
    assert!(signalled_at.elapsed() >= drain_delay);
}

#[tokio::test]
async fn load_moves_to_another_server_without_errors_during_a_drain() {
    let _lock = crate::metrics::v2::process_metrics_test_lock();
    let drain_delay = Duration::from_secs(1);
    let in_flight_timeout = Duration::from_secs(2);
    let draining_service = GatedService::open();
    let draining_served = draining_service.served.clone();
    let mut draining =
        TestServer::start(draining_service, config(drain_delay, in_flight_timeout)).await;
    let other_service = GatedService::open();
    let other_served = other_service.served.clone();
    let mut other = TestServer::start(
        other_service,
        config(Duration::from_secs(1), Duration::from_secs(1)),
    )
    .await;

    // The client's first connection goes to the draining server and every later one to the
    // other server, as if discovery had dropped the draining server.
    let dials = Arc::new(AtomicUsize::new(0));
    let (draining_addr, other_addr) = (draining.addr, other.addr);
    let connector = {
        let dials = dials.clone();
        tower::service_fn(move |_: Uri| {
            let addr = if dials.fetch_add(1, Ordering::SeqCst) == 0 {
                draining_addr
            } else {
                other_addr
            };
            TcpStream::connect(addr)
        })
    };
    let channel = Endpoint::from_static("http://drain.test").connect_with_connector_lazy(connector);

    let stop_load = Arc::new(AtomicBool::new(false));
    let errors = Arc::new(Mutex::new(Vec::new()));
    let load: Vec<_> = (0..8)
        .map(|_| {
            let (channel, stop_load, errors) = (channel.clone(), stop_load.clone(), errors.clone());
            tokio::spawn(async move {
                while !stop_load.load(Ordering::Relaxed) {
                    // tonic clients of a draining coordinator need this same retry.
                    let mut result = process_action_status(channel.clone()).await;
                    if matches!(&result, Err(status) if never_sent(status)) {
                        result = process_action_status(channel.clone()).await;
                    }
                    if let Err(status) = result {
                        errors.lock().unwrap().push(format!("{status:?}"));
                    }
                    sleep(Duration::from_millis(5)).await;
                }
            })
        })
        .collect();

    sleep(Duration::from_millis(300)).await;
    draining.signal_shutdown();
    draining
        .stopped_within(drain_delay + in_flight_timeout + Duration::from_secs(3))
        .await;
    let other_served_when_drained = other_served.load(Ordering::Relaxed);
    sleep(Duration::from_millis(300)).await;
    stop_load.store(true, Ordering::Relaxed);
    for task in load {
        task.await.unwrap();
    }

    assert_eq!(*errors.lock().unwrap(), Vec::<String>::new());
    assert!(draining_served.load(Ordering::Relaxed) > 0);
    assert!(
        other_served.load(Ordering::Relaxed) > other_served_when_drained,
        "load moved to the other server"
    );
    assert!(dials.load(Ordering::SeqCst) >= 2);
    other.signal_shutdown();
    other.stopped_within(Duration::from_secs(5)).await;
}
