use crate::priority_queue::{PriorityQueueReceiver, PriorityQueueSender};
use futures::future::BoxFuture;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::task::JoinHandle;
use tokio::time::{sleep_until, timeout, Instant};

/// What [`spawn_shutdown_handler`] waits on.
pub struct ShutdownHandlerConfig {
    /// Starts the shutdown.
    pub shutdown_signal: BoxFuture<'static, ()>,
    /// Polled only after `shutdown_signal`; resolving skips the remaining waits.
    pub force_signal: BoxFuture<'static, ()>,
    /// Resolves once the sync RPC server has stopped.
    pub sync_server_stopped: BoxFuture<'static, ()>,
    /// The longest to wait for `sync_server_stopped`, as a backstop.
    pub sync_stop_timeout: Duration,
    /// How long after `shutdown_signal` the queue stays open for workers' acks.
    pub ack_hold: Duration,
}

/// Shuts the priority queue down after the shutdown signal, in step with the sync RPC server's
/// drain.
///
/// Queued async actions are nacked at once, so pubsub redelivers them instead of waiting for the
/// lease to expire. Sync actions keep flowing to workers until the sync server stops (or
/// `sync_stop_timeout` passes): it is still serving through its drain delay and in-flight wait,
/// and rejecting or nacking its requests then would surface as client errors. After it stops, the
/// sync handler rejects anything new and leftover sync actions are nacked. The queue closes, which
/// ends the workers' bidi streams, once both the sync server has stopped and `ack_hold` has passed
/// since the signal, so workers can still ack actions they were already processing. The force
/// signal closes the queue at once.
pub fn spawn_shutdown_handler(
    priority_queue_sender: PriorityQueueSender,
    priority_queue_receiver: PriorityQueueReceiver,
    is_shutting_down: Arc<AtomicBool>,
    config: ShutdownHandlerConfig,
) -> JoinHandle<()> {
    let ShutdownHandlerConfig {
        shutdown_signal,
        mut force_signal,
        sync_server_stopped,
        sync_stop_timeout,
        ack_hold,
    } = config;
    tokio::spawn(async move {
        tracing::info!("shutdown handler spawned - waiting on exit signal");
        shutdown_signal.await;
        let signalled_at = Instant::now();
        tracing::info!("got exit signal");
        priority_queue_receiver.nack_all_async();
        tracing::info!("nacked all queued async actions; waiting for the sync server to drain");
        let mut forced = tokio::select! {
            stopped = timeout(sync_stop_timeout, sync_server_stopped) => {
                match stopped {
                    Ok(()) => tracing::info!("sync server stopped"),
                    Err(_) => tracing::warn!(
                        ?sync_stop_timeout,
                        "sync server did not stop in time; rejecting new sync actions anyway"
                    ),
                }
                false
            }
            _ = &mut force_signal => {
                tracing::warn!("second exit signal; rejecting new sync actions before the sync server stops");
                true
            }
        };
        is_shutting_down.store(true, Ordering::Release);
        priority_queue_receiver.nack_all_sync();
        tracing::info!(forced, "nacked all queued sync actions");
        if !forced {
            tokio::select! {
                _ = sleep_until(signalled_at + ack_hold) => {}
                _ = &mut force_signal => {
                    tracing::warn!("second exit signal; closing the queue before the ack hold ends");
                    forced = true;
                }
            }
        }
        priority_queue_sender.close();
        tracing::info!(forced, "closed priority queue");
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::priority_queue::{create_ackable_action_priority_queue, AckOrNack, AckableAction};
    use crate::proto;
    use futures::FutureExt;
    use std::future::Future;
    use tokio::sync::oneshot;
    use tokio::time::sleep;

    const ACK_HOLD: Duration = Duration::from_secs(30);

    fn action() -> (AckableAction, oneshot::Receiver<AckOrNack>) {
        AckableAction::new(proto::OspreyCoordinatorAction::default())
    }

    fn fired(rx: oneshot::Receiver<()>) -> BoxFuture<'static, ()> {
        rx.map(|_| ()).boxed()
    }

    fn never() -> BoxFuture<'static, ()> {
        futures::future::pending().boxed()
    }

    struct Harness {
        sender: PriorityQueueSender,
        is_shutting_down: Arc<AtomicBool>,
        handler: JoinHandle<()>,
        signal: Option<oneshot::Sender<()>>,
    }

    impl Harness {
        fn start(
            force_signal: BoxFuture<'static, ()>,
            sync_server_stopped: BoxFuture<'static, ()>,
            sync_stop_timeout: Duration,
        ) -> Self {
            let (sender, receiver) = create_ackable_action_priority_queue();
            let is_shutting_down = Arc::new(AtomicBool::new(false));
            let (signal_tx, signal_rx) = oneshot::channel();
            let handler = spawn_shutdown_handler(
                sender.clone(),
                receiver,
                is_shutting_down.clone(),
                ShutdownHandlerConfig {
                    shutdown_signal: fired(signal_rx),
                    force_signal,
                    sync_server_stopped,
                    sync_stop_timeout,
                    ack_hold: ACK_HOLD,
                },
            );
            Self {
                sender,
                is_shutting_down,
                handler,
                signal: Some(signal_tx),
            }
        }

        fn signal(&mut self) -> Instant {
            self.signal.take().unwrap().send(()).unwrap();
            Instant::now()
        }

        async fn queue_closed(&self) -> bool {
            let (probe, _ack) = action();
            self.sender.send_async(probe).await.is_err()
        }

        fn shutting_down(&self) -> bool {
            self.is_shutting_down.load(Ordering::Acquire)
        }
    }

    async fn join(handler: impl Future<Output = Result<(), tokio::task::JoinError>>) {
        timeout(Duration::from_secs(600), handler)
            .await
            .expect("handler finishes")
            .unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn sync_actions_are_neither_rejected_nor_nacked_until_the_sync_server_stops() {
        let (sync_stopped_tx, sync_stopped_rx) = oneshot::channel();
        let mut h = Harness::start(never(), fired(sync_stopped_rx), Duration::from_secs(3600));

        let (queued_sync, mut queued_sync_ack) = action();
        h.sender.send_sync(queued_sync).await.unwrap();
        let (queued_async, mut queued_async_ack) = action();
        h.sender.send_async(queued_async).await.unwrap();

        let signalled_at = h.signal();
        sleep(Duration::from_secs(10)).await;

        assert!(matches!(queued_async_ack.try_recv(), Ok(AckOrNack::Nack)));
        assert!(!h.shutting_down());
        assert!(
            queued_sync_ack.try_recv().is_err(),
            "sync action was nacked"
        );
        let (during_drain, _during_drain_ack) = action();
        h.sender
            .send_sync(during_drain)
            .await
            .expect("the queue stays open while the sync server drains");

        sync_stopped_tx.send(()).unwrap();
        sleep(Duration::from_millis(1)).await;
        assert!(h.shutting_down());
        assert!(matches!(queued_sync_ack.try_recv(), Ok(AckOrNack::Nack)));

        join(&mut h.handler).await;
        assert_eq!(signalled_at.elapsed(), ACK_HOLD);
        let (after_close, _after_close_ack) = action();
        assert!(h.sender.send_sync(after_close).await.is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn the_queue_stays_open_for_the_ack_hold_after_the_signal() {
        let mut h = Harness::start(never(), futures::future::ready(()).boxed(), ACK_HOLD);
        let signalled_at = h.signal();
        sleep(ACK_HOLD - Duration::from_millis(1)).await;
        assert!(h.shutting_down());
        assert!(!h.queue_closed().await, "closed before the ack hold");

        join(&mut h.handler).await;
        assert_eq!(signalled_at.elapsed(), ACK_HOLD);
        assert!(h.queue_closed().await);
    }

    #[tokio::test(start_paused = true)]
    async fn the_queue_closes_after_the_sync_stop_timeout_if_the_sync_server_never_stops() {
        let sync_stop_timeout = Duration::from_secs(45);
        let mut h = Harness::start(never(), never(), sync_stop_timeout);
        let signalled_at = h.signal();
        sleep(sync_stop_timeout - Duration::from_millis(1)).await;
        assert!(!h.shutting_down());
        assert!(!h.queue_closed().await);

        join(&mut h.handler).await;
        assert_eq!(signalled_at.elapsed(), sync_stop_timeout);
        assert!(h.shutting_down());
        assert!(h.queue_closed().await);
    }

    #[tokio::test(start_paused = true)]
    async fn the_force_signal_closes_the_queue_at_once() {
        let (force_tx, force_rx) = oneshot::channel();
        let mut h = Harness::start(fired(force_rx), never(), Duration::from_secs(3600));
        let (queued_sync, mut queued_sync_ack) = action();
        h.sender.send_sync(queued_sync).await.unwrap();
        h.signal();
        sleep(Duration::from_secs(1)).await;
        assert!(!h.queue_closed().await);

        let forced_at = Instant::now();
        force_tx.send(()).unwrap();
        join(&mut h.handler).await;
        assert_eq!(forced_at.elapsed(), Duration::ZERO);
        assert!(h.shutting_down());
        assert!(matches!(queued_sync_ack.try_recv(), Ok(AckOrNack::Nack)));
        assert!(h.queue_closed().await);
    }
}
