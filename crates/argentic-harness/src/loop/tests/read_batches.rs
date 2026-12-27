use super::*;

struct DelayedScript {
    script: Arc<Script>,
    delay_ms: u64,
}

#[async_trait]
impl Provider for DelayedScript {
    async fn stream(
        &self,
        request: Request<'_>,
        cancel: CancellationToken,
    ) -> Result<ProviderStream, ProviderError> {
        if self.delay_ms > 0 {
            tokio::time::sleep(std::time::Duration::from_millis(self.delay_ms)).await;
        }
        self.script.stream(request, cancel).await
    }
}

// Vary provider turns independently of the number of concurrent local reads.
// Run with cargo test --lib read_batch_timings -- --ignored --nocapture
#[tokio::test]
#[ignore = "local timing experiment with synthetic provider latency"]
async fn read_batch_timings() {
    let mut cases = Vec::new();
    for delay_ms in [0, 25] {
        for batch in [1, 4, 8] {
            for parallel in [1, 4] {
                cases.push((delay_ms, batch, parallel));
            }
        }
    }
    for pass in 0..6 {
        for &(delay_ms, batch, parallel) in &cases {
            let turns = (0..8)
                .step_by(batch)
                .map(|start| {
                    let mut calls: Vec<_> = (start..start + batch)
                        .map(|i| {
                            call(
                                &format!("read-{i}"),
                                "read",
                                &json!({"path":format!("{i}.txt")}).to_string(),
                            )
                        })
                        .collect();
                    calls.push(finish(Finish::ToolCalls));
                    calls
                })
                .chain([vec![Ok(Chunk::Text("done".into())), finish(Finish::Stop)]]);
            let (dir, script, mut harness) = fixture(turns, json!({"maxParallelReads":parallel}));
            let files: Vec<_> = (0..8)
                .map(|i| format!("fixture{i}{}", "x".repeat(1016)))
                .collect();
            for (i, text) in files.iter().enumerate() {
                std::fs::write(dir.path().join(format!("{i}.txt")), text).unwrap();
            }
            harness.provider = Arc::new(DelayedScript {
                script: script.clone(),
                delay_ms,
            });
            let (_, inbox) = mpsc::channel(1);
            let start = std::time::Instant::now();
            let report = harness
                .run(work(false), &(), inbox, CancellationToken::new())
                .await;
            report.physical_end.wait_for_workers().await;
            let micros = start.elapsed().as_micros();
            assert_eq!(report.outcome.unwrap().text, "done");
            let requests = script.requests.lock().unwrap();
            assert_eq!(requests.len(), 8 / batch + 1);
            let results: Vec<_> = requests
                .last()
                .unwrap()
                .messages
                .iter()
                .filter_map(|m| match m {
                    Message::Tool { call_id, content } => {
                        Some((call_id, crate::json::value(content).unwrap()))
                    }
                    _ => None,
                })
                .collect();
            assert_eq!(results.len(), files.len());
            for (i, (id, page)) in results.iter().enumerate() {
                assert_eq!(**id, format!("read-{i}"));
                assert!(page["text"].as_str().unwrap().contains(&files[i]));
            }
            println!("pass={pass} delay_ms={delay_ms} batch={batch} parallel={parallel} requests={} elapsed_us={micros}",requests.len());
        }
        cases.reverse();
    }
}
