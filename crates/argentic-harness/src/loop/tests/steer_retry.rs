use super::*;
use crate::providers::ChatCompletions;
use axum::{extract::State, http::StatusCode, routing::post, Json, Router};

#[derive(Default)]
struct Port {
    expired_after: Option<u32>,
    checks: AtomicU32,
    guard: Arc<tokio::sync::Mutex<()>>,
    settlements: Mutex<Vec<DeliveryStatus>>,
    measurements: Mutex<Vec<ProviderUsage>>,
}

#[async_trait]
impl WorkPort for Port {
    async fn admit_steer(
        &self,
        id: &str,
        _: &CancellationToken,
    ) -> Result<SteerAdmission, Failure> {
        assert_eq!(id, "signal");
        let count = self.checks.fetch_add(1, Ordering::SeqCst);
        if self.expired_after.is_some_and(|max| count >= max) {
            return Ok(SteerAdmission::Defer);
        }
        Ok(SteerAdmission::Admit(Some(
            self.guard.clone().try_lock_owned().unwrap(),
        )))
    }

    async fn settle_steer(&self, id: &str, status: DeliveryStatus) -> Result<(), Failure> {
        assert_eq!(id, "signal");
        self.settlements.lock().unwrap().push(status);
        Ok(())
    }

    async fn event(&self, event: Event<'_>, _: &CancellationToken) -> Result<(), Failure> {
        if let Event::ProviderUsage(usage) = event {
            self.measurements.lock().unwrap().push(usage);
        }
        Ok(())
    }
}

type Posts = Arc<Mutex<Vec<bool>>>;

async fn respond(
    State(posts): State<Posts>,
    Json(body): Json<Value>,
) -> (StatusCode, &'static str) {
    let mut posts = posts.lock().unwrap();
    posts.push(body["messages"].to_string().contains("renew-this-offer"));
    match posts.len() {
        1 => (StatusCode::OK, "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"c\",\"function\":{\"name\":\"list\",\"arguments\":\"{}\"}}]},\"finish_reason\":\"tool_calls\"}],\"usage\":{\"prompt_tokens\":8,\"completion_tokens\":4}}\n\ndata: [DONE]\n\n"),
        2 | 3 => (StatusCode::TOO_MANY_REQUESTS, ""),
        _ => (StatusCode::OK, "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":12,\"completion_tokens\":1}}\n\ndata: [DONE]\n\n"),
    }
}

#[tokio::test]
async fn transport_renews_a_steer_on_each_retry_and_rebuilds_only_after_withdrawal() {
    for keep in [true, false] {
        let posts = Posts::default();
        let app = Router::new()
            .route("/", post(respond))
            .with_state(posts.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap())
            .parse()
            .unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await });
        let (_dir, _, mut harness) = fixture([], json!({}));
        harness.provider = Arc::new(ChatCompletions::new("script", endpoint, None).unwrap());
        let port = Port {
            expired_after: (!keep).then_some(2),
            ..Default::default()
        };
        let (send, inbox) = mpsc::channel(1);
        let (consumed, receipt) = oneshot::channel();
        send.try_send(Steer {
            id: "signal".into(),
            message: "renew-this-offer".into(),
            reference: None,
            consumed,
        })
        .unwrap();
        let report = harness
            .run(work(false), &port, inbox, CancellationToken::new())
            .await;
        server.abort();
        assert!(report.outcome.is_ok(), "{:?}", report.outcome);
        assert_eq!(posts.lock().unwrap().as_slice(), &[false, true, true, keep]);
        assert_eq!(port.checks.load(Ordering::SeqCst), 3);
        assert_eq!(receipt.await.is_ok(), keep);
        let status = if keep {
            DeliveryStatus::Accepted
        } else {
            DeliveryStatus::NotDelivered
        };
        assert_eq!(port.settlements.lock().unwrap().as_slice(), &[status]);
        let measurements = port.measurements.lock().unwrap();
        assert_eq!(measurements.len(), 2);
        assert_eq!(measurements[1].wire_attempts, 3);
        assert_eq!(measurements[1].retries, 2);
        assert_eq!(measurements[1].turn_retries, 0);
        assert_eq!(measurements[1].charged_tokens, 13);
    }
}
