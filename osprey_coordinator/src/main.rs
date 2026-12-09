mod backoff_utils;
mod cached_futures;
mod consumer;
mod coordinator_metrics;
mod discovery;
mod etcd;
mod etcd_config;
mod etcd_watcherd;
mod future_utils;
mod gcloud;
mod metrics;
mod osprey_bidirectional_stream;
mod pigeon;
mod priority_queue;
mod proto;
mod pub_sub_streaming_pull;
mod shutdown_handler;
mod signals;
mod snowflake_client;
mod sync_action_rpc;
mod tokio_utils;
#[cfg(test)]
mod tonic_mock;
use anyhow::Result;
use clap::Parser;
use futures::future::{self, FutureExt};
use proto::osprey_coordinator_sync_action::osprey_coordinator_sync_action_service_server::OspreyCoordinatorSyncActionServiceServer;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

use crate::coordinator_metrics::OspreyCoordinatorMetrics;
use crate::snowflake_client::SnowflakeClient;

use crate::metrics::emit_worker::SpawnEmitWorker;
use crate::metrics::new_client;

use consumer::{start_kafka_consumer, start_pubsub_subscriber};
use priority_queue::{create_ackable_action_priority_queue, spawn_priority_queue_metrics_worker};
use tokio::join;

use crate::osprey_bidirectional_stream::OspreyCoordinatorServer;
use crate::proto::osprey_coordinator_service_server::OspreyCoordinatorServiceServer;

#[derive(Debug, Parser)]
struct CliOptions {
    #[arg(
        short,
        long,
        default_value = "19950",
        env = "OSPREY_COORDINATOR_BIDI_STREAM_PORT"
    )]
    bidi_stream_port: u16,
    #[arg(
        long,
        default_value = "19951",
        env = "OSPREY_COORDINATOR_SYNC_ACTION_PORT"
    )]
    sync_action_port: u16,
    #[arg(
        long,
        default_value = "http://localhost:19952",
        env = "SNOWFLAKE_API_ENDPOINT"
    )]
    snowflake_api_endpoint: String,
    #[arg(
        long,
        default_value = "osprey_coordinator",
        env = "OSPREY_COORDINATOR_SERVICE_NAME"
    )]
    service_name: String,
    /// After SIGTERM, how long the sync server keeps serving while reporting NOT_SERVING, so
    /// load balancers and clients stop routing here before connections close.
    #[arg(
        long,
        default_value = "15",
        env = "OSPREY_COORDINATOR_SHUTDOWN_DRAIN_DELAY_SECS"
    )]
    shutdown_drain_delay_secs: u64,
    /// After the drain delay, how long the sync server waits for in-flight requests. Also bounds
    /// the bidi server's wait for worker streams to end once the priority queue has closed.
    #[arg(
        long,
        default_value = "15",
        env = "OSPREY_COORDINATOR_SHUTDOWN_IN_FLIGHT_TIMEOUT_SECS"
    )]
    shutdown_in_flight_timeout_secs: u64,
}

/// How long after SIGTERM workers can still ack actions they were dispatched before the priority
/// queue closes and ends their bidi streams.
const WORKER_ACK_HOLD: Duration = Duration::from_secs(30);

/// Extra time the shutdown handler allows the sync server, past its own worst case, before it
/// closes the queue without it.
const SYNC_STOP_MARGIN: Duration = Duration::from_secs(5);

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt::init();
    // Listen for the exit signal before anything else: a listener created later would miss a
    // signal sent during startup or the servers' announce delays.
    let shutdown = CancellationToken::new();
    tokio::spawn({
        let shutdown = shutdown.clone();
        async move {
            signals::exit_signal().await;
            tracing::info!("exit signal received; shutting down");
            shutdown.cancel();
        }
    });
    let opts = CliOptions::parse();

    tracing::info!("starting Osprey Coordinator");

    tracing::info!("creating osprey-snowflake client");
    let snowflake_client = Arc::new(SnowflakeClient::new(opts.snowflake_api_endpoint));

    let (priority_queue_sender, priority_queue_receiver) = create_ackable_action_priority_queue();
    let metrics = OspreyCoordinatorMetrics::new();
    tracing::info!("starting grpc metrics worker");
    let _worker_guard = metrics
        .clone()
        .spawn_emit_worker(new_client("osprey_coordinator").unwrap());

    let osprey_coordinator_grpc_bidi_stream_service =
        OspreyCoordinatorServiceServer::new(OspreyCoordinatorServer::new(
            priority_queue_sender.clone(),
            priority_queue_receiver.clone(),
            metrics.clone(),
            shutdown.clone(),
        ));

    let is_shutting_down = Arc::new(AtomicBool::new(false));

    let osprey_coordinator_sync_action_service =
        OspreyCoordinatorSyncActionServiceServer::new(sync_action_rpc::SyncActionServer::new(
            snowflake_client.clone(),
            priority_queue_sender.clone(),
            metrics.clone(),
            is_shutting_down.clone(),
        ));

    let consumer_type = std::env::var("OSPREY_COORDINATOR_CONSUMER_TYPE").ok();

    let consumer_fut = match consumer_type.as_deref() {
        Some("kafka") => {
            tracing::info!("starting Kafka consumer");
            Box::pin(start_kafka_consumer(
                snowflake_client.clone(),
                priority_queue_sender.clone(),
                metrics.clone(),
            ))
                as std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + Send>>
        }
        Some("pubsub") => {
            tracing::info!("starting PubSub subscriber");
            Box::pin(start_pubsub_subscriber(
                snowflake_client.clone(),
                priority_queue_sender.clone(),
                metrics.clone(),
            ))
                as std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + Send>>
        }
        Some(invalid) => {
            anyhow::bail!(
                "invalid OSPREY_COORDINATOR_CONSUMER_TYPE '{}', must be 'kafka' or 'pubsub'",
                invalid
            );
        }
        None => {
            tracing::info!(
                "OSPREY_COORDINATOR_CONSUMER_TYPE not set, defaulting to Kafka consumer"
            );
            Box::pin(start_kafka_consumer(
                snowflake_client.clone(),
                priority_queue_sender.clone(),
                metrics.clone(),
            ))
                as std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + Send>>
        }
    };

    let bidi_service_name = opts.service_name.clone();
    let sync_action_service_name = format!("{}_sync_action", opts.service_name);
    tracing::info!(
        bidi_service_name = %bidi_service_name,
        sync_action_service_name = %sync_action_service_name,
        "registering coordinator services in etcd"
    );

    let drain_delay = Duration::from_secs(opts.shutdown_drain_delay_secs);
    let in_flight_timeout = Duration::from_secs(opts.shutdown_in_flight_timeout_secs);
    let sync_shutdown = pigeon::ShutdownConfig {
        drain_delay,
        in_flight_timeout,
    };
    // Workers find the bidi server through discovery, and a draining sync server still needs
    // them, so the bidi server stays registered until the priority queue closes. By then the
    // queue has ended the workers' streams, so it drains no further.
    let bidi_shutdown = pigeon::ShutdownConfig {
        drain_delay: Duration::ZERO,
        in_flight_timeout,
    };
    let sync_stops_within = (drain_delay + in_flight_timeout).max(pigeon::DEREGISTER_TIMEOUT);
    let sync_stop_timeout = sync_stops_within + SYNC_STOP_MARGIN;
    let worst_case_exit =
        sync_stops_within.max(WORKER_ACK_HOLD) + in_flight_timeout.max(pigeon::DEREGISTER_TIMEOUT);
    tracing::info!(
        ?sync_shutdown,
        ?bidi_shutdown,
        ?worst_case_exit,
        "graceful shutdown timings; preStop plus worst_case_exit must stay under the pod's terminationGracePeriodSeconds"
    );

    tracing::info!("starting priority queue metrics worker");
    let _drop_guard =
        spawn_priority_queue_metrics_worker(priority_queue_sender.clone(), metrics.clone());

    let sync_stopped = CancellationToken::new();
    let shutdown_handler = shutdown_handler::spawn_shutdown_handler(
        priority_queue_sender.clone(),
        priority_queue_receiver.clone(),
        is_shutting_down.clone(),
        shutdown_handler::ShutdownHandlerConfig {
            shutdown_signal: shutdown.clone().cancelled_owned().boxed(),
            // Created only once the first signal has arrived, so it waits for a second one.
            force_signal: signals::exit_signal().boxed(),
            sync_server_stopped: sync_stopped.clone().cancelled_owned().boxed(),
            sync_stop_timeout,
            ack_hold: WORKER_ACK_HOLD,
        },
    );

    let grpc_bidi_stream_service_fut = pigeon::serve(
        osprey_coordinator_grpc_bidi_stream_service,
        &bidi_service_name,
        opts.bidi_stream_port,
        Duration::from_secs(30),
        bidi_shutdown,
        shutdown.clone().cancelled_owned(),
        async move {
            let _ = shutdown_handler.await;
        },
    );
    let sync_action_service_fut = async move {
        let result = pigeon::serve(
            osprey_coordinator_sync_action_service,
            &sync_action_service_name,
            opts.sync_action_port,
            Duration::from_secs(60),
            sync_shutdown,
            shutdown.cancelled_owned(),
            future::ready(()),
        )
        .await;
        sync_stopped.cancel();
        result
    };

    tracing::info!("starting consumer/bidi stream/sync classification rpc");
    let (consumer_result, grpc_bidi_stream_service_result, sync_action_service_result) = join!(
        consumer_fut,
        grpc_bidi_stream_service_fut,
        sync_action_service_fut
    );
    tracing::info!({
        consumer_result=?consumer_result,
        bidi_stream_result=?grpc_bidi_stream_service_result,
        sync_action_result=?sync_action_service_result},
        "osprey coordinator terminated");

    Ok(())
}
