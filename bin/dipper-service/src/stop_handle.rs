//! The handle a background service is stopped through.

use std::{future::Future, time::Duration};

use tokio::sync::mpsc;

/// Stops a background service. The service listens on the receiver [`StopHandle::new`] returns
/// and drops it once it has stopped, which is what a stop waits for.
#[derive(Clone)]
pub struct StopHandle {
    tx_stop: mpsc::Sender<()>,
}

impl StopHandle {
    /// A handle, and the receiver its service listens on for the signal to stop.
    pub fn new() -> (Self, mpsc::Receiver<()>) {
        let (tx_stop, rx_stop) = mpsc::channel(1);
        (Self { tx_stop }, rx_stop)
    }

    /// Signals the service to stop and waits until it has. Returns at once if it already has.
    pub async fn stop(&self) {
        if self.tx_stop.is_closed() {
            return;
        }
        let _ = self.tx_stop.send(()).await;
        self.tx_stop.closed().await;
    }

    /// Like [`Self::stop`], but waits at most `limit` once the signal is sent. Returns whether the
    /// service stopped in time.
    pub async fn stop_within(&self, limit: Duration) -> bool {
        if self.tx_stop.is_closed() {
            return true;
        }
        let _ = self.tx_stop.send(()).await;
        tokio::time::timeout(limit, self.tx_stop.closed())
            .await
            .is_ok()
    }
}

/// A handle that stops its service, so services whose handles also do other things can be
/// stopped alongside those with a bare [`StopHandle`].
pub trait Stop: Send + Sync + 'static {
    /// Signals the service to stop and waits until it has.
    fn stop(&self) -> impl Future<Output = ()> + Send;
}

impl Stop for StopHandle {
    fn stop(&self) -> impl Future<Output = ()> + Send {
        StopHandle::stop(self)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };

    use super::*;

    #[tokio::test]
    async fn a_stop_waits_until_the_service_has_stopped() {
        let (handle, mut rx_stop) = StopHandle::new();
        let stopped = Arc::new(AtomicBool::new(false));
        let service = tokio::spawn({
            let stopped = stopped.clone();
            async move {
                rx_stop.recv().await;
                tokio::time::sleep(Duration::from_millis(50)).await;
                stopped.store(true, Ordering::SeqCst);
            }
        });

        handle.stop().await;

        assert!(
            stopped.load(Ordering::SeqCst),
            "returned before the service stopped"
        );
        service.await.unwrap();
    }

    #[tokio::test]
    async fn a_stop_returns_at_once_when_the_service_has_already_stopped() {
        let (handle, rx_stop) = StopHandle::new();
        drop(rx_stop);

        let stopped = tokio::time::timeout(Duration::from_secs(1), handle.stop()).await;
        assert!(
            stopped.is_ok(),
            "waited on a service that had already stopped"
        );
        assert!(handle.stop_within(Duration::ZERO).await);
    }

    #[tokio::test]
    async fn a_copy_of_a_handle_stops_the_same_service() {
        let (handle, mut rx_stop) = StopHandle::new();
        let service = tokio::spawn(async move {
            rx_stop.recv().await;
        });

        tokio::time::timeout(Duration::from_secs(1), handle.clone().stop())
            .await
            .expect("the copy did not stop the service");

        service.await.unwrap();
        assert!(handle.stop_within(Duration::ZERO).await);
    }

    #[tokio::test(start_paused = true)]
    async fn a_bounded_stop_gives_up_on_a_service_that_never_stops() {
        let (handle, _rx_stop) = StopHandle::new();

        assert!(!handle.stop_within(Duration::from_secs(5)).await);
    }
}
