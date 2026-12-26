//! Serialize the first poll of each HTTP send with an embedding operator.
//! Request and transport timeouts count active time, including ordinary
//! admission latency. Only an explicit operator hold suspends them.
use super::{DeliveryProgress, ProviderError};
use std::{
    future::{poll_fn, Future},
    sync::Mutex,
    time::Duration,
};
use tokio::{sync::OwnedMutexGuard, time::Instant};

/// A local gate for one work. Installed on an HTTP handle, never on its
/// shared connection pool. A hold must be confirmed at a safe boundary.
#[async_trait::async_trait]
pub trait HttpAttemptGate: Send + Sync {
    /// Return the admission guard or `None` if an operator has closed the gate.
    async fn admit(&self) -> Result<Option<OwnedMutexGuard<()>>, ProviderError>;

    /// Optional wakeup while the transport has no request in flight, e.g.
    /// during Retry-After. A wakeup is followed by wait_until_resumed.
    async fn hold_requested(&self) {
        std::future::pending().await
    }

    /// Confirm the hold and wait for release. Admission is checked again
    /// afterwards. Cancellation can drop this future at any time.
    async fn wait_until_resumed(&self) -> Result<(), ProviderError>;
}

#[derive(Default, Clone, Copy)]
struct HoldTime {
    waiting: bool,
    elapsed: Duration,
}

#[derive(Default)]
pub(super) struct RequestClock(Mutex<HoldTime>);

impl RequestClock {
    fn lock(&self) -> std::sync::MutexGuard<'_, HoldTime> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub(super) async fn hold(
        &self,
        gate: &dyn HttpAttemptGate,
        deadline: &mut Instant,
    ) -> Result<(), ProviderError> {
        struct Held<'a>(&'a RequestClock, Instant, &'a mut Instant);
        impl Drop for Held<'_> {
            fn drop(&mut self) {
                let elapsed = self.1.elapsed();
                let mut clock = self.0.lock();
                clock.waiting = false;
                clock.elapsed += elapsed;
                *self.2 += elapsed;
            }
        }
        self.lock().waiting = true;
        let _held = Held(self, Instant::now(), deadline);
        gate.wait_until_resumed().await
    }
}

impl DeliveryProgress {
    pub(super) async fn park_transport(
        &self,
        gate: &dyn HttpAttemptGate,
        deadline: &mut Instant,
        cancel: &tokio_util::sync::CancellationToken,
    ) -> Result<(), ProviderError> {
        tokio::select! {
            biased;
            _ = cancel.cancelled() => Err(ProviderError::Cancelled),
            held = self.stats.clock.hold(gate, deadline) => held,
        }
    }

    pub(crate) fn held_time(&self) -> Duration {
        self.stats.clock.lock().elapsed
    }

    /// The future being polled owns its HTTP admission waits. Do not arm a
    /// timer while it is parked. The operator or cancellation wakes it.
    pub(crate) async fn within_deadline<F: Future>(
        &self,
        deadline: &mut Instant,
        future: F,
    ) -> Option<F::Output> {
        let mut accounted = self.held_time();
        let timer = tokio::time::sleep_until(*deadline);
        tokio::pin!(future, timer);
        poll_fn(|cx| {
            let result = future.as_mut().poll(cx);
            let clock = *self.stats.clock.lock();
            if clock.elapsed != accounted {
                *deadline += clock.elapsed - accounted;
                accounted = clock.elapsed;
                timer.as_mut().reset(*deadline);
            }
            if result.is_ready() || clock.waiting {
                return result.map(Some);
            }
            timer.as_mut().poll(cx).map(|_| None)
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Paused;

    #[async_trait::async_trait]
    impl HttpAttemptGate for Paused {
        async fn admit(&self) -> Result<Option<OwnedMutexGuard<()>>, ProviderError> {
            Ok(None)
        }

        async fn wait_until_resumed(&self) -> Result<(), ProviderError> {
            tokio::time::sleep(Duration::from_secs(60)).await;
            Ok(())
        }
    }

    #[tokio::test(start_paused = true)]
    async fn holds_exclude_only_parked_time_from_all_request_deadlines() {
        let progress = DeliveryProgress::default();
        let start = Instant::now();
        let mut turn = start + Duration::from_secs(5);
        let mut transport = start + Duration::from_secs(4);
        let result = progress
            .within_deadline(&mut turn, async {
                for _ in 0..2 {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    progress.stats.clock.hold(&Paused, &mut transport).await?;
                }
                Ok::<_, ProviderError>(())
            })
            .await;
        assert!(matches!(result, Some(Ok(()))));
        assert_eq!(transport, start + Duration::from_secs(124));
        assert_eq!(turn, start + Duration::from_secs(125));
        assert_eq!(progress.held_time(), Duration::from_secs(120));
        assert_eq!(progress.fresh().held_time(), Duration::ZERO);
        // A subsequent operation cannot spend the accrued hold a second time.
        let result = progress
            .within_deadline(&mut turn, std::future::pending::<()>())
            .await;
        assert!(result.is_none());
        assert_eq!(Instant::now(), start + Duration::from_secs(125));
    }

    #[tokio::test(start_paused = true)]
    async fn cancelling_a_parked_request_also_releases_its_clock() {
        let progress = DeliveryProgress::default();
        let mut deadline = Instant::now() + Duration::from_secs(1);
        let result = tokio::time::timeout(
            Duration::from_secs(2),
            progress.stats.clock.hold(&Paused, &mut deadline),
        )
        .await;
        assert!(result.is_err());
        assert_eq!(progress.held_time(), Duration::from_secs(2));
        assert!(progress
            .within_deadline(&mut deadline, std::future::pending::<()>())
            .await
            .is_none());
    }
}
