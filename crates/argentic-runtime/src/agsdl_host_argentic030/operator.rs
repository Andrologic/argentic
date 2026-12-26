//! A native turn finishes in flight. Its next tool or HTTP send must acquire
//! the same admission lock as an operator transition, even before the
//! supervisor delivers the corresponding watch update.
use crate::harness::AgentOperator030;
use argentic_harness::{
    providers::{HttpAttemptGate, HttpClient, ProviderError},
    r#loop::Failure,
};
use std::sync::Arc;
use tokio::sync::OwnedMutexGuard;
use tokio_util::sync::CancellationToken;

struct Gate {
    operator: AgentOperator030,
    reviewer: bool,
}

pub(super) fn gated(
    http: HttpClient,
    operator: Option<&AgentOperator030>,
    reviewer: bool,
) -> HttpClient {
    match operator {
        Some(operator) => http.with_attempt_gate(Arc::new(Gate {
            operator: operator.clone(),
            reviewer,
        })),
        None => http,
    }
}

async fn park(operator: &AgentOperator030) -> crate::persistence::Result<()> {
    let mut operator = operator.clone();
    let id = operator.requested().await;
    operator.park(id).await
}

#[async_trait::async_trait]
impl HttpAttemptGate for Gate {
    async fn admit(&self) -> Result<Option<OwnedMutexGuard<()>>, ProviderError> {
        let guard =
            self.operator.admit_turn().await.map_err(|_| {
                ProviderError::Invalid("Cannot verify native request admission".into())
            })?;
        // A reviewer can be inside an outstanding tool or network approval.
        // Decline the action. Only the main execution may confirm quiescence.
        if self.reviewer && guard.is_none() {
            return Err(ProviderError::Cancelled);
        }
        Ok(guard)
    }

    async fn hold_requested(&self) {
        self.operator.clone().requested().await;
    }

    async fn wait_until_resumed(&self) -> Result<(), ProviderError> {
        if self.reviewer {
            return Err(ProviderError::Cancelled);
        }
        park(&self.operator)
            .await
            .map_err(|_| ProviderError::Invalid("Cannot confirm native work interruption".into()))
    }
}

pub(super) async fn before_action(
    operator: Option<&AgentOperator030>,
    defer_result: bool,
    cancel: &CancellationToken,
) -> Result<(), Failure> {
    let Some(operator) = operator else {
        return Ok(());
    };
    let admit = async {
        while operator.admit_action(defer_result).await?.is_none() {
            park(operator).await?;
        }
        crate::persistence::Result::Ok(())
    };
    tokio::select! {
        biased;
        _ = cancel.cancelled() => Err(Failure::Cancelled),
        result = admit => result.map_err(|error| Failure::Port(error.code)),
    }
}
