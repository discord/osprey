use crate::priority_queue::{PriorityQueueReceiver, PriorityQueueSender};
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::task::JoinHandle;
use tokio::time::{sleep_until, Instant};

/// Shuts the priority queue down after `shutdown_signal`, in step with the sync RPC server's drain.
///
/// Queued async actions are nacked at once, so pubsub redelivers them instead of waiting for the
/// lease to expire. Sync actions keep flowing to workers until `sync_server_stopped` resolves: the
/// sync server is still serving through its drain delay and in-flight wait, and rejecting or
/// nacking its requests then would surface as client errors. After it stops, the sync handler
/// rejects anything new and leftover sync actions are nacked. The queue closes, which ends the
/// workers' bidi streams, once both the sync server has stopped and `ack_hold` has passed since the
/// signal, so workers can still ack actions they were already processing.
pub fn spawn_shutdown_handler(
    priority_queue_sender: PriorityQueueSender,
    priority_queue_receiver: PriorityQueueReceiver,
    is_shutting_down: Arc<AtomicBool>,
    shutdown_signal: impl Future<Output = ()> + Send + 'static,
    sync_server_stopped: impl Future<Output = ()> + Send + 'static,
    ack_hold: Duration,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        tracing::info!("shutdown handler spawned - waiting on exit signal");
        shutdown_signal.await;
        let signalled_at = Instant::now();
        tracing::info!("got exit signal");
        priority_queue_receiver.nack_all_async();
        tracing::info!("nacked all queued async actions; waiting for the sync server to drain");
        sync_server_stopped.await;
        is_shutting_down.store(true, Ordering::Release);
        priority_queue_receiver.nack_all_sync();
        tracing::info!("sync server stopped; nacked all queued sync actions");
        sleep_until(signalled_at + ack_hold).await;
        priority_queue_sender.close();
        tracing::info!("closed priority queue");
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::priority_queue::{create_ackable_action_priority_queue, AckOrNack, AckableAction};
    use crate::proto;
    use std::time::Duration;
    use tokio::sync::oneshot;
    use tokio::time::{sleep, timeout};

    fn action() -> (AckableAction, oneshot::Receiver<AckOrNack>) {
        AckableAction::new(proto::OspreyCoordinatorAction::default())
    }

    #[tokio::test]
    async fn sync_actions_are_neither_rejected_nor_nacked_until_the_sync_server_stops() {
        let (sender, receiver) = create_ackable_action_priority_queue();
        let is_shutting_down = Arc::new(AtomicBool::new(false));
        let (signal_tx, signal_rx) = oneshot::channel::<()>();
        let (sync_stopped_tx, sync_stopped_rx) = oneshot::channel::<()>();
        let ack_hold = Duration::from_millis(300);
        let handler = spawn_shutdown_handler(
            sender.clone(),
            receiver.clone(),
            is_shutting_down.clone(),
            async move {
                let _ = signal_rx.await;
            },
            async move {
                let _ = sync_stopped_rx.await;
            },
            ack_hold,
        );

        let (queued_sync, mut queued_sync_ack) = action();
        sender.send_sync(queued_sync).await.unwrap();
        let (queued_async, mut queued_async_ack) = action();
        sender.send_async(queued_async).await.unwrap();

        signal_tx.send(()).unwrap();
        sleep(Duration::from_millis(100)).await;

        assert!(matches!(queued_async_ack.try_recv(), Ok(AckOrNack::Nack)));
        assert!(!is_shutting_down.load(Ordering::Acquire));
        assert!(
            queued_sync_ack.try_recv().is_err(),
            "sync action was nacked"
        );
        let (during_drain, _during_drain_ack) = action();
        sender
            .send_sync(during_drain)
            .await
            .expect("the queue stays open while the sync server drains");

        sync_stopped_tx.send(()).unwrap();
        sleep(Duration::from_millis(50)).await;
        assert!(is_shutting_down.load(Ordering::Acquire));
        assert!(matches!(queued_sync_ack.try_recv(), Ok(AckOrNack::Nack)));

        timeout(Duration::from_secs(5), handler)
            .await
            .unwrap()
            .unwrap();
        let (after_close, _after_close_ack) = action();
        assert!(sender.send_sync(after_close).await.is_err());
    }

    #[tokio::test]
    async fn the_queue_stays_open_for_the_ack_hold_after_the_signal() {
        let (sender, receiver) = create_ackable_action_priority_queue();
        let (signal_tx, signal_rx) = oneshot::channel::<()>();
        let ack_hold = Duration::from_millis(400);
        let handler = spawn_shutdown_handler(
            sender.clone(),
            receiver,
            Arc::new(AtomicBool::new(false)),
            async move {
                let _ = signal_rx.await;
            },
            async {},
            ack_hold,
        );

        signal_tx.send(()).unwrap();
        sleep(Duration::from_millis(200)).await;
        let (during_hold, _ack) = action();
        assert!(sender.send_async(during_hold).await.is_ok());

        timeout(Duration::from_secs(5), handler)
            .await
            .unwrap()
            .unwrap();
        let (after_close, _ack) = action();
        assert!(sender.send_async(after_close).await.is_err());
    }
}
