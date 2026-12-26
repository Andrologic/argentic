//! Drive turns, including operator holds, correlated native requests and results.
use super::{
    approvals,
    context::{
        additional_context030, append_resources, output_schema030, parse_envelope030, prompt_text,
        skill_reply030,
    },
    missing,
    steer::{PendingSteer030, SteerContext030},
    AdapterSink030, CodexExecutor030,
};
use crate::{
    agsdl_host_codex::{
        profile,
        protocol::{required, Client},
    },
    agsdl_host_diagnostics030::{self as diagnostics, Stage},
    persistence::{failure, flow030::FlowEffectKind030, Result as HostResult},
};
use serde_json::{json, Value};
use std::{collections::BTreeMap, path::Path};
use tokio_util::sync::CancellationToken;

impl CodexExecutor030 {
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn session(
        &self,
        client: &mut Client,
        profile: &profile::Profile,
        root: &str,
        read_only: bool,
        model: &str,
        frozen: &Value,
        key: &(String, String),
        instructions: &str,
        mission: &str,
        resources: &BTreeMap<String, String>,
        events: &AdapterSink030,
        cancel: &CancellationToken,
        current_thread: &mut Option<String>,
        current_turn: &mut Option<String>,
        pending_steer: &mut PendingSteer030,
        mut steer: Option<&mut SteerContext030>,
    ) -> HostResult<()> {
        let current_steer = steer.as_ref().is_some_and(|context| {
            crate::agsdl_host_steer030::asynchronous_contract(&context.document["contract"])
        });
        if current_steer {
            client.enable_asynchronous_steer();
        }
        let write_ask = steer
            .as_ref()
            .is_some_and(|s| approvals::enabled(&s.policy));
        let approval_policy = if write_ask { "on-request" } else { "never" };
        // This covers several sequential startup RPCs, including account
        // attestation and thread confirmation. It does not run during a turn.
        let thread = tokio::time::timeout(
            std::time::Duration::from_secs(30),
            self.prepare_thread(
                client,
                profile,
                root,
                read_only,
                model,
                frozen,
                key,
                instructions,
                approval_policy,
                steer.as_deref().filter(|context| {
                    self.config.retain_codex_bindings
                        && context.document["contract"] == argentic_core::AGSDL_070
                }),
            ),
        )
        .await
        .map_err(|_| {
            failure(
                "CODEX_START_FAILED",
                "engine",
                "Codex app-server startup did not complete within 30 seconds",
            )
        })??;
        *current_thread = Some(thread.clone());
        let mut operator = steer.as_mut().and_then(|context| context.operator.take());
        let mut prompt = mission.to_owned();
        let auto_plan = steer.as_ref().is_some_and(|s| s.auto_plan);
        let mut plan_presented = false;
        let mut observed_plan = None;
        let mut native_requests = std::collections::BTreeSet::new();
        loop {
            let mut params = json!({"threadId":thread,"input":[{"type":"text","text":prompt,"text_elements":[]}],"permissions":"macro-agsdl","approvalPolicy":approval_policy,"approvalsReviewer":"user","outputSchema":output_schema030(),"additionalContext":additional_context030(resources)});
            if !frozen["modelEffort"].is_null() {
                params["effort"] = frozen["modelEffort"].clone();
            }
            let admission = if let Some(operator) = operator.as_mut().filter(|_| current_steer) {
                let Some(admission) = operator.admit_turn().await? else {
                    let hold = operator.requested().await;
                    operator.park(hold).await?;
                    continue;
                };
                Some(admission)
            } else {
                None
            };
            let request = tokio::time::timeout(
                std::time::Duration::from_secs(2),
                client.begin_request("turn/start", params),
            )
            .await
            .map_err(|_| {
                failure(
                    "NATIVE_UNCERTAIN",
                    "turn",
                    "The turn request may have been sent",
                )
            })??;
            drop(admission);
            let response =
                tokio::time::timeout(std::time::Duration::from_secs(30), client.response(request))
                    .await
                    .map_err(|_| {
                        failure(
                            "NATIVE_UNCERTAIN",
                            "turn",
                            "Codex did not confirm that the turn started",
                        )
                    })??;
            let turn = required(&response["turn"], "id")?;
            *current_turn = Some(turn.clone());
            self.usage.turn(key);
            let mut final_item = None;
            let mut ambiguous_answer = false;
            let mut native_failure = None;
            let mut scope_declined = false;
            let mut deferred_native = std::collections::VecDeque::new();
            let mut deferred_bytes = 0usize;
            let mut deferred_text = std::collections::VecDeque::new();
            let mut deferred_text_bytes = 0usize;
            let mut hold_id = None;
            'turn_events: loop {
                let event = tokio::select! {
                    biased;
                    id = operator_request(&mut operator) => {
                        hold_id = Some(id);
                        break 'turn_events;
                    }
                    // Reading is cancellation-safe, including partial stdio frames.
                    event = async {
                        if current_steer || pending_steer.request_id.is_none() {
                            if let Some(event) = deferred_native.pop_front() {
                                deferred_bytes -= serde_json::to_vec(&event)?.len();
                                return Ok(event);
                            }
                        }
                        client.notification().await
                    } => event?,
                    Some(delivery) = async { match steer.as_mut() { Some(context) => context.inbox.receive().await, None => std::future::pending().await } }, if !pending_steer.is_pending() => {
                        pending_steer.delivery = Some(delivery);
                        pending_steer.write_started = false;
                        let delivery = pending_steer.delivery.as_ref().unwrap();
                        let deadline = delivery.deadline();
                        let prepare = async {
                            let FlowEffectKind030::Steer { message_json, sender, .. } = &delivery.effect().kind else { return Err(missing("steer")); };
                            let mut message: Value = argentic_core::durable_json::value(message_json)?;
                            if let Some(sources) = steer.as_mut().unwrap().sources.as_mut() {
                                sources.message(&mut message, "/message").await?;
                            }
                            let document = &steer.as_ref().unwrap().document;
                            let mission = message.get("prompt").map(|v| prompt_text(v, document)).transpose()?
                                .unwrap_or_else(|| "Read the additional information for your current work.".into());
                            let sender = sender.as_ref().map(|p| p.step.as_ref().map(|s| s.join(" / ")).unwrap_or_else(|| p.kind.clone()))
                                .unwrap_or_else(|| "host".into());
                            let mut data = BTreeMap::new();
                            append_resources(&mut data, &message["resources"], document, "message")?;
                            for name in ["item", "comments"] {
                                if let Some(value) = message.get(name) {
                                    data.insert(format!("message:{name}"), value.to_string());
                                }
                            }
                            Ok(json!({"threadId":thread,"expectedTurnId":turn,"clientUserMessageId":delivery.effect().id,
                                "input":[{"type":"text","text":format!("Message from {sender}\n{mission}"),"text_elements":[]}],
                                "additionalContext":additional_context030(&data)}))
                        };
                        let prepared = if let Some(deadline) = deadline {
                            match tokio::time::timeout_at(deadline, prepare).await {
                                Ok(result) => result,
                                Err(_) => {
                                    drop(pending_steer.delivery.take());
                                    continue;
                                }
                            }
                        } else {
                            prepare.await
                        };
                        let params = match prepared {
                            Ok(value) => value,
                            Err(_) if current_steer => {
                                pending_steer.delivery.take().unwrap().unavailable_content();
                                continue;
                            }
                            Err(error) => return Err(error),
                        };
                        let context = steer.as_ref().unwrap();
                        let admission = match delivery.wire_admission().await {
                            Ok(admission) => admission,
                            Err(error) if error.code == "STALE_REFERENCE" => {
                                pending_steer.delivery.take().unwrap().not_sent(&context.tasks, &context.attempt)?;
                                continue;
                            }
                            Err(_) if current_steer => {
                                drop(pending_steer.delivery.take());
                                continue;
                            }
                            Err(error) => return Err(error),
                        };
                        pending_steer.write_started = true;
                        let written = tokio::time::timeout(
                            std::time::Duration::from_secs(2),
                            client.begin_request("turn/steer", params),
                        )
                        .await
                        .map_err(|_| failure("NATIVE_UNCERTAIN", "steer", "The steer request may have been sent"))?;
                        let request_id = match written {
                            Ok(id) => id,
                            Err(error) if current_steer && error.code == "UNSUPPORTED" => {
                                // ReplySender checks the encoded length before writing.
                                pending_steer.delivery.take().unwrap().unavailable_content();
                                continue;
                            }
                            Err(error) => return Err(error),
                        };
                        drop(admission);
                        pending_steer.request_id = Some(request_id);
                        pending_steer.evidence_deadline = deadline;
                        continue;
                    }
                    _ = async {
                        match pending_steer.evidence_deadline {
                            Some(deadline) => tokio::time::sleep_until(deadline).await,
                            None => std::future::pending().await,
                        }
                    }, if pending_steer.is_pending() => {
                        *pending_steer = PendingSteer030::default();
                        continue;
                    }
                };
                if client.handle_auth_request(&event).await? {
                    continue;
                }
                if event.get("id").is_some()
                    || matches!(
                        event["method"].as_str(),
                        Some("item/completed" | "turn/completed")
                    )
                {
                    client.check_auth_current().await?;
                }
                if pending_steer
                    .receive(client, &event, &thread, &turn, &mut steer)
                    .await?
                {
                    continue;
                }
                if client.is_reply(&event) {
                    continue;
                }
                if event.get("id").is_some() {
                    if event["method"] == "item/tool/call" {
                        let context = steer.as_ref().ok_or_else(|| missing("skillOwner"))?;
                        if !native_requests.insert(format!("tool:{}", event["id"]))
                            || !native_requests
                                .insert(format!("call:{}", required(&event["params"], "callId")?))
                        {
                            return Err(missing("duplicateSkillCall"));
                        }
                        if let Some(sources) = &context.sources {
                            sources.check_ceiling().await?;
                        }
                        let result = skill_reply030(
                            &event["params"],
                            &thread,
                            &turn,
                            &context.skills,
                            cancel,
                        )?;
                        client
                            .answer_request030(event["id"].clone(), result)
                            .await?;
                        continue;
                    }
                    if write_ask {
                        if !native_requests.insert(event["id"].to_string()) {
                            return Err(missing("duplicateApproval"));
                        }
                        let context = steer.as_ref().ok_or_else(|| missing("approvalOwner"))?;
                        if approvals::bounded_file(
                            &event,
                            &thread,
                            &turn,
                            Path::new(&context.root),
                            &context.policy,
                        )
                        .is_some()
                        {
                            let port = context
                                .approvals
                                .as_ref()
                                .ok_or_else(|| missing("approvalPort"))?
                                .clone();
                            let request = event.clone();
                            let policy = context.policy.clone();
                            let root = context.root.clone();
                            let attempt = context.attempt.clone();
                            let native_thread = thread.clone();
                            let native_turn = turn.clone();
                            let reply = client.reply_sender030();
                            let answer = port.answer(&attempt, json!({"nativeRequest":event}), cancel,
                                Box::new(move |accepted| Box::pin(async move {
                                    reply.answer_request_checked030(request["id"].clone(), async move {
                                        let in_scope = accepted && !cancel.is_cancelled()
                                            && tokio::task::spawn_blocking(move || {
                                                approvals::bounded_file(&request, &native_thread, &native_turn, Path::new(&root), &policy).is_some()
                                            }).await.unwrap_or(false);
                                        json!({"decision":if in_scope && !cancel.is_cancelled() {"accept"} else {"decline"}})
                                    }).await
                                })));
                            tokio::pin!(answer);
                            let result = loop {
                                tokio::select! {
                                    biased;
                                    result = &mut answer => break result,
                                    id = operator_request(&mut operator) => {
                                        hold_id = Some(id);
                                        break 'turn_events;
                                    }
                                    event = client.notification() => {
                                        let event = event?;
                                        let handle = async {
                                            if !client.handle_auth_request(&event).await?
                                                && !pending_steer.receive(client, &event, &thread, &turn, &mut steer).await?
                                            {
                                                defer_native030(&mut deferred_native, &mut deferred_bytes, event)?;
                                            }
                                            HostResult::Ok(())
                                        };
                                        tokio::pin!(handle);
                                        // Refresh may wait for the auth lock held by the reply.
                                        // Keep driving the reply and its deadline under admission.
                                        tokio::select! {
                                            biased;
                                            handled = &mut handle => handled?,
                                            result = &mut answer => {
                                                // Finish attestation before reusing this session.
                                                if result.is_ok() || result.as_ref().is_err_and(|err| err.code == "OPERATOR_HOLD") {
                                                    handle.await?;
                                                }
                                                break result;
                                            }
                                        }
                                    }
                                    Some(delivery) = async { match steer.as_mut() { Some(context) => context.inbox.receive().await, None => std::future::pending().await } }, if !current_steer => {
                                        // An unsent steer may hold admission while waiting for
                                        // consumption. Release it so the human answer can enter
                                        // the same gate; the existing queue fallback retains it.
                                        let context = steer.as_ref().unwrap();
                                        delivery.not_sent(&context.tasks, &context.attempt)?;
                                    }
                                }
                            };
                            if result
                                .as_ref()
                                .is_err_and(|err| err.code == "OPERATOR_HOLD")
                            {
                                hold_id = Some(operator_request(&mut operator).await);
                                break 'turn_events;
                            }
                            diagnostics::at(&attempt, Stage::Ask, result)?;
                            continue;
                        }
                        let result = match event["method"].as_str() {
                            Some(
                                "item/commandExecution/requestApproval"
                                | "item/fileChange/requestApproval",
                            ) => json!({"decision":"decline"}),
                            Some("item/permissions/requestApproval") => json!({"permissions":{}}),
                            _ => return Err(missing("approvalMethod")),
                        };
                        scope_declined = true;
                        client
                            .answer_request030(event["id"].clone(), result)
                            .await?;
                        continue;
                    }
                    return Err(failure(
                        "CODEX_PROFILE_UNQUALIFIED",
                        "protocol",
                        "Unexpected Codex server request",
                    ));
                }
                if pending_steer.request_id.is_some() && !current_steer {
                    // Preserve RPC-era notification order, including a turn end
                    // that precedes its steer response. Server asks above remain live.
                    defer_native030(&mut deferred_native, &mut deferred_bytes, event)?;
                    continue;
                }
                let method = event["method"].as_str().unwrap_or("");
                let params = &event["params"];
                if method == "thread/tokenUsage/updated" {
                    self.usage.observe(key, &thread, &turn, params);
                    continue;
                }
                if method == "error" {
                    if params["threadId"] != thread || params["turnId"] != turn {
                        return Err(missing("errorOwner"));
                    }
                    if params["willRetry"] == true && params["error"].is_object() {
                        if let Some(context) = steer.as_ref() {
                            context.retry.report();
                        }
                    }
                    native_failure = Some(crate::agsdl_host_diagnostics030::turn_error(
                        &params["error"],
                    ));
                    // Retry notifications are not a terminal result. Keep only
                    // the fixed category until a correlated turn receipt ends.
                    continue;
                }
                observe_plan030(
                    (auto_plan && !plan_presented).then_some(&mut observed_plan),
                    &event,
                    &thread,
                    &turn,
                )?;
                if ["item/completed", "turn/completed"].contains(&method)
                    && required(params, "threadId")? != thread
                {
                    return Err(missing("thread"));
                }
                if method == "item/completed" && params["item"]["type"] == "agentMessage" {
                    if required(params, "turnId")? != turn {
                        return Err(missing("turn"));
                    }
                    let item = &params["item"];
                    let id = required(item, "id")?;
                    let text = required(item, "text")?;
                    if item["phase"] == "final_answer" {
                        if final_item.replace((id, text)).is_some() {
                            return Err(missing("final"));
                        }
                    } else {
                        // Phase is optional in the app-server protocol. A
                        // partial or unclassified answer cannot prove silence.
                        let phase = match item["phase"].as_str() {
                            Some("commentary") => "commentary",
                            Some("partial_answer") => {
                                ambiguous_answer = true;
                                "partial_answer"
                            }
                            _ => {
                                ambiguous_answer = true;
                                "unknown"
                            }
                        };
                        let body = json!({"kind":"visibleText","messageId":id,"textParts":[text],
                            "turnId":turn,"phase":phase});
                        // Admission can already be held by a steer whose inbox
                        // has not been polled yet. Keep reading Codex until the
                        // turn ends; awaiting the controller here can deadlock
                        // consumption against that admission lock.
                        defer_native030(&mut deferred_text, &mut deferred_text_bytes, body)?;
                    }
                }
                if method == "turn/completed" {
                    if required(&params["turn"], "id")? != turn {
                        return Err(missing("turn"));
                    }
                    if pending_steer.is_pending() && current_steer {
                        if let Some(delivery) = pending_steer
                            .delivery
                            .as_ref()
                            .filter(|_| params["threadId"] == thread)
                        {
                            pending_steer.turn_ended_while_counted = delivery
                                .observe_turn_end_while_counted()
                                .await
                                .unwrap_or(false);
                        }
                    }
                    if params["turn"]["status"] != "completed" {
                        let direct =
                            crate::agsdl_host_diagnostics030::turn_error(&params["turn"]["error"]);
                        let code = if params["turn"]["status"] == "interrupted" {
                            "CODEX_TURN_INTERRUPTED"
                        } else if direct != "CODEX_TURN_FAILED" {
                            direct
                        } else {
                            native_failure.unwrap_or(if scope_declined {
                                "CODEX_TURN_FAILED_AFTER_SCOPE_DECLINE"
                            } else {
                                "CODEX_TURN_FAILED"
                            })
                        };
                        return Err(failure(code, "turn", "Codex turn did not complete"));
                    }
                    if pending_steer.is_pending() && !current_steer {
                        return Err(failure(
                            "UNCERTAIN",
                            "delivery",
                            "Codex ended without acknowledging message consumption",
                        ));
                    }
                    break;
                }
            }
            if let Some(id) = hold_id {
                interrupt_turn030(
                    client,
                    &thread,
                    &turn,
                    pending_steer,
                    &mut steer,
                    deferred_native,
                    (auto_plan && !plan_presented).then_some(&mut observed_plan),
                )
                .await?;
                *current_turn = None;
                operator.as_mut().unwrap().park(id).await?;
                prompt = "Continue the current work from where the operator interrupted the previous turn. Use the existing conversation and return the required structured result.".into();
                continue;
            }
            if !current_steer {
                *current_turn = None;
            }
            if let Some(plan) = observed_plan.take() {
                let receipt = between_turn_event030(
                    events,
                    plan,
                    cancel,
                    client,
                    pending_steer,
                    &thread,
                    &turn,
                    &mut steer,
                )
                .await?;
                let decision: Value = argentic_core::durable_json::value(&receipt.receipt_json)?;
                plan_presented = decision["decision"]["kind"] == "planAccepted";
            }
            if final_item.is_none() && ambiguous_answer {
                return Err(missing("finalMessagePhase"));
            }
            for body in deferred_text {
                between_turn_event030(
                    events,
                    body,
                    cancel,
                    client,
                    pending_steer,
                    &thread,
                    &turn,
                    &mut steer,
                )
                .await?;
            }
            let decision = if let Some((id, raw)) = final_item {
                // The controller assembles *all* visible text for the flow output.
                // Bind just this turn's answer to its submission for later readers.
                // An explicit null distinguishes silence from older untagged work.
                let (submission, final_message_id) = match parse_envelope030(&raw) {
                    Ok(envelope) => {
                        let message_id = if envelope.text.is_empty() {
                            None
                        } else {
                            between_turn_event030(
                                events,
                                json!({"kind":"visibleText","messageId":id,"textParts":[envelope.text],
                                    "turnId":turn,"phase":"final_answer"}),
                                cancel,
                                client,
                                pending_steer,
                                &thread,
                                &turn,
                                &mut steer,
                            )
                            .await?;
                            Some(id)
                        };
                        (envelope.submission_json, message_id)
                    }
                    Err(_) => (format!("Invalid structured envelope: {raw}"), None),
                };
                between_turn_event030(
                    events,
                    json!({"kind":"submit","callId":turn,"argumentsJson":submission,
                        "finalMessageId":final_message_id}),
                    cancel,
                    client,
                    pending_steer,
                    &thread,
                    &turn,
                    &mut steer,
                )
                .await?
            } else {
                between_turn_event030(
                    events,
                    json!({"kind":"turnEnded","turnId":turn,"finalMessageId":null}),
                    cancel,
                    client,
                    pending_steer,
                    &thread,
                    &turn,
                    &mut steer,
                )
                .await?
            };
            let receipt: Value = argentic_core::durable_json::value(&decision.receipt_json)?;
            match receipt["decision"]["kind"].as_str() {
                Some("accepted" | "stopping" | "finished") => {
                    if let Some(context) = steer.as_mut() {
                        context.close().await?;
                    }
                    return Ok(());
                }
                Some("correction") => {
                    if current_steer {
                        pending_steer
                            .drain(client, &thread, &turn, &mut steer)
                            .await?;
                        *current_turn = None;
                    }
                    prompt = format!("Your previous result was rejected. Correct it and return a new structured result. Diagnostics: {}", receipt["decision"]);
                }
                Some("planRequired") if auto_plan => {
                    return Err(failure(
                        "HARNESS_CAPABILITY",
                        "planFirst",
                        "Codex ended without presenting the plan for this work",
                    ));
                }
                _ => return Err(missing("decision")),
            }
        }
    }
}

fn defer_native030(
    queue: &mut std::collections::VecDeque<Value>,
    bytes: &mut usize,
    event: Value,
) -> HostResult<()> {
    *bytes += serde_json::to_vec(&event)?.len();
    if queue.len() >= 1000 || *bytes > 4_000_000 {
        return Err(failure(
            "NATIVE_UNCERTAIN",
            "stdio",
            "Codex notification limit exceeded",
        ));
    }
    queue.push_back(event);
    Ok(())
}

async fn operator_request(
    operator: &mut Option<crate::agsdl_host_flow030::operator030::AgentOperator030>,
) -> String {
    match operator.as_mut() {
        Some(operator) => operator.requested().await,
        None => std::future::pending().await,
    }
}

fn observe_plan030(
    observed: Option<&mut Option<Value>>,
    event: &Value,
    thread: &str,
    turn: &str,
) -> HostResult<()> {
    let Some(observed) = observed else {
        return Ok(());
    };
    if observed.is_some() || event["method"] != "turn/plan/updated" {
        return Ok(());
    }
    let params = &event["params"];
    if required(params, "threadId")? != thread || required(params, "turnId")? != turn {
        return Err(missing("planOwner"));
    }
    let steps = params["plan"].as_array().ok_or_else(|| missing("plan"))?;
    let text = steps
        .iter()
        .map(|step| required(step, "step"))
        .collect::<HostResult<Vec<_>>>()?
        .join("\n");
    if text.trim().is_empty() {
        return Err(missing("plan"));
    }
    *observed = Some(json!({"kind":"planPresented","planId":format!("codex:{turn}"),"text":text}));
    Ok(())
}

async fn interrupt_turn030(
    client: &mut Client,
    thread: &str,
    turn: &str,
    pending: &mut PendingSteer030,
    steer: &mut Option<&mut SteerContext030>,
    mut deferred: std::collections::VecDeque<Value>,
    mut observed_plan: Option<&mut Option<Value>>,
) -> HostResult<()> {
    let observe = async {
        client
            .begin_request("turn/interrupt", json!({"threadId":thread,"turnId":turn}))
            .await?;
        loop {
            let event = match deferred.pop_front() {
                Some(event) => event,
                None => client.notification().await?,
            };
            if client.handle_auth_request(&event).await?
                || pending.receive(client, &event, thread, turn, steer).await?
            {
                continue;
            }
            observe_plan030(observed_plan.as_deref_mut(), &event, thread, turn)?;
            let params = &event["params"];
            if event["method"] == "turn/completed"
                && params["threadId"] == thread
                && params["turn"]["id"] == turn
                && matches!(
                    params["turn"]["status"].as_str(),
                    Some("completed" | "interrupted" | "failed")
                )
            {
                client.check_auth_current().await?;
                if let Some(delivery) = &pending.delivery {
                    pending.turn_ended_while_counted =
                        delivery.observe_turn_end_while_counted().await?;
                }
                return Ok(());
            }
            if event.get("id").is_some() && event.get("method").is_some() {
                let reply = match event["method"].as_str() {
                    Some(
                        "item/commandExecution/requestApproval" | "item/fileChange/requestApproval",
                    ) => json!({"decision":"decline"}),
                    Some("item/permissions/requestApproval") => json!({"permissions":{}}),
                    _ => return Err(missing("approvalMethod")),
                };
                client.answer_request030(event["id"].clone(), reply).await?;
            }
        }
    };
    tokio::time::timeout(std::time::Duration::from_secs(5), observe)
        .await
        .map_err(|_| {
            failure(
                "CODEX_INTERRUPT_UNCONFIRMED",
                "turn",
                "Codex did not confirm that its turn ended",
            )
        })??;
    pending.drain(client, thread, turn, steer).await
}

/// A turn may end before the host has accepted its result. While the
/// controller is working, reject only messages that have not reached Codex;
/// this releases admission so the pending terminal can trigger queue fallback.
#[allow(
    clippy::too_many_arguments,
    reason = "Threads, turns and pending deliveries have separate lifetimes"
)]
async fn between_turn_event030(
    events: &AdapterSink030,
    body: Value,
    cancel: &CancellationToken,
    client: &mut Client,
    pending: &mut PendingSteer030,
    thread: &str,
    turn: &str,
    steer: &mut Option<&mut SteerContext030>,
) -> HostResult<crate::persistence::work_dto030::ProtocolDecision030> {
    let event = events(body, cancel.clone());
    let asynchronous = steer.as_ref().is_some_and(|context| {
        crate::agsdl_host_steer030::asynchronous_contract(&context.document["contract"])
    });
    tokio::pin!(event);
    loop {
        tokio::select! {
            biased;
            result = &mut event => return result,
            frame = client.notification(), if asynchronous && pending.delivery.is_some() => {
                match frame {
                    Ok(frame) => {
                        client.check_auth_current().await?;
                        pending.receive(client, &frame, thread, turn, steer).await?;
                    }
                    Err(_) => drop(pending.delivery.take()),
                }
            },
            Some(delivery) = async { match steer.as_mut() { Some(context) => context.inbox.receive().await, None => std::future::pending().await } }, if !asynchronous => {
                let context = steer.as_ref().unwrap();
                delivery.not_sent(&context.tasks, &context.attempt)?;
            }
        }
    }
}
