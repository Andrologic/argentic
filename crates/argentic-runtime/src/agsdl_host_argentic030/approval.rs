use crate::{
    agsdl_host_action_approval030::permits_model_review,
    harness::{CommandApprovals030, FlowWorkAttempt030},
    host::ActionPolicyLease,
    permissions::{evaluate_requested, native_request_path, ActionRequest, Effect},
    persistence::{failure, start030::StartCapture030, Result as EngineResult},
};
use argentic_harness::{
    providers::{contains_credential, ToolCall},
    tools::{Approval, ApprovalSource, Authorizer, DispatchAction, DispatchPolicy},
};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::path::Path;
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
};
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;

// Proxy tasks cannot write to the work journal. Only send a destination
// and its originating tool call to the owning agent for review.
pub(super) struct NetworkReview {
    call: ToolCall,
    host: String,
    cancel: CancellationToken,
    reply: oneshot::Sender<Result<Option<ApprovalSource>, String>>,
}

pub(super) struct ToolApprovals {
    pub approvals: Option<Arc<dyn CommandApprovals030>>,
    pub live_policy: Arc<dyn CommandApprovals030>,
    pub person: Option<Arc<dyn CommandApprovals030>>,
    pub attempt: FlowWorkAttempt030,
    pub sequence: AtomicU64,
    pub credential: Option<String>,
    pub model: bool,
    pub network: mpsc::Sender<NetworkReview>,
}

fn file_request(path: &Path, write: bool) -> Result<(String, ActionRequest), String> {
    let path = native_request_path(path).ok_or("Unsupported file approval path")?;
    let (verb, action) = if write {
        ("Write", ActionRequest::Write { path: path.clone() })
    } else {
        ("Read", ActionRequest::Read { path: path.clone() })
    };
    Ok((format!("{verb} {path}"), action))
}

fn dispatch_policy(mut lease: ActionPolicyLease) -> EngineResult<DispatchPolicy> {
    let policy = lease.argentic.take();
    let dispatch = DispatchPolicy::new(lease);
    if let Some((policy, read_only)) = policy {
        Ok(dispatch.with_policy(super::admission::compile_layer(&policy)?, read_only))
    } else {
        Ok(dispatch)
    }
}

impl ToolApprovals {
    pub(super) async fn serve_network(
        &self,
        mut requests: mpsc::Receiver<NetworkReview>,
        done: CancellationToken,
    ) {
        loop {
            let request = tokio::select! {
                biased;
                _ = done.cancelled() => return,
                Some(request) = requests.recv() => request,
            };
            let result = self
                .review(
                    &request.call,
                    Approval::Network(&request.host),
                    &request.cancel,
                )
                .await;
            let _ = request.reply.send(result);
        }
    }

    async fn review(
        &self,
        call: &ToolCall,
        action: Approval<'_>,
        cancel: &CancellationToken,
    ) -> Result<Option<ApprovalSource>, String> {
        if cancel.is_cancelled() {
            return Ok(None);
        }
        let (title, actions) = match action {
            Approval::Read(path) | Approval::Write(path) => {
                let (title, action) = file_request(path, matches!(action, Approval::Write(_)))?;
                (title, vec![action])
            }
            Approval::Delegate => {
                let args: serde_json::Value = serde_json::from_str(&call.arguments)
                    .map_err(|_| "Invalid delegation arguments")?;
                let task = args["task"].as_str().ok_or("Missing delegation task")?;
                (
                    format!("Delegate read-only task: {task}"),
                    vec![ActionRequest::Delegate {}],
                )
            }
            Approval::Network(host) => (
                format!("Connect to {host}"),
                vec![ActionRequest::Network { host: host.into() }],
            ),
            Approval::Shell(command) => {
                let actions = argentic_harness::policy::subcommands(command)?
                    .into_iter()
                    .map(|command| ActionRequest::Shell {
                        command: command.into(),
                    })
                    .collect();
                (format!("Run shell command: {command}"), actions)
            }
        };
        if self.credential.as_deref().is_some_and(|key| {
            contains_credential(&title, key) || contains_credential(&call.arguments, key)
        }) {
            return Ok(None);
        }
        let mut payload = self.payload(call, title, actions);
        // A live policy can require a person even if the capture chose a model.
        // Release this lease before review. Delivery always takes a fresh one.
        let person_required = if self.model {
            let Some(lease) = self
                .live_policy
                .lock_argentic_dispatch(&self.attempt, &payload)
                .await
                .map_err(|error| error.code)?
            else {
                return Ok(None);
            };
            lease.argentic.is_some_and(|(policy, _)| {
                policy.reviewer() == Some(crate::permissions::Reviewer::Person)
            })
        } else {
            false
        };
        let approvals = if person_required {
            self.person.as_ref()
        } else {
            self.approvals.as_ref().or(self.person.as_ref())
        };
        let Some(approvals) = approvals else {
            return Ok(None);
        };
        if self.model && !person_required && permits_model_review(&payload["nativeRequest"]) {
            payload["nativeRequest"]["params"]["reviewArguments"] = json!(call.arguments);
        }
        let mut source = None;
        approvals
            .answer_argentic(
                &self.attempt,
                payload,
                cancel,
                Box::new(|granted| {
                    source = granted;
                    Box::pin(async { Ok(()) })
                }),
            )
            .await
            .map_err(|error| error.code)?;
        Ok(source.filter(|_| !cancel.is_cancelled()))
    }

    pub(super) async fn workspace_policy(
        &self,
        capture: &StartCapture030,
        workspace: &Path,
    ) -> EngineResult<Option<DispatchPolicy>> {
        let (_, action) = file_request(workspace, false)
            .map_err(|detail| failure("PERMISSION", "workspace", &detail))?;
        let call = ToolCall {
            id: "workspace-overview".into(),
            name: "list".into(),
            arguments: "{}".into(),
        };
        let mut payload = self.payload(&call, "List workspace entries".into(), vec![action]);
        payload["approvalProofs"] = json!([null]);
        self.live_policy
            .lock_argentic_policy(capture, &payload)
            .await?
            .map(dispatch_policy)
            .transpose()
    }

    fn payload(
        &self,
        call: &ToolCall,
        title: String,
        actions: Vec<ActionRequest>,
    ) -> serde_json::Value {
        let sequence = self.sequence.fetch_add(1, Ordering::Relaxed);
        json!({
            "title": title,
            "nativeRequest": {
                "id": format!("argentic-{sequence}"),
                "method": "argentic/tool/requestApproval",
                "params": {
                    "actions": actions,
                    "tool": call.name,
                    "argumentsDigest": format!("{:x}", Sha256::digest(call.arguments.as_bytes())),
                }
            }
        })
    }
}

#[async_trait::async_trait]
impl Authorizer for ToolApprovals {
    async fn approve(
        &self,
        call: &ToolCall,
        action: Approval<'_>,
        cancel: &CancellationToken,
    ) -> Result<bool, String> {
        self.approval_source(call, action, cancel)
            .await
            .map(|src| src.is_some())
    }

    fn can_prompt(&self) -> bool {
        self.approvals.is_some() || self.person.is_some()
    }

    async fn approval_source(
        &self,
        call: &ToolCall,
        action: Approval<'_>,
        cancel: &CancellationToken,
    ) -> Result<Option<ApprovalSource>, String> {
        if let Approval::Network(host) = action {
            if self.model {
                let (reply, result) = oneshot::channel();
                self.network
                    .send(NetworkReview {
                        call: call.clone(),
                        host: host.into(),
                        cancel: cancel.clone(),
                        reply,
                    })
                    .await
                    .map_err(|_| "Network review stopped")?;
                return result.await.map_err(|_| "Network review stopped")?;
            }
        }
        self.review(call, action, cancel).await
    }

    async fn revalidate_dispatch(
        &self,
        call: &ToolCall,
        dispatch: &[DispatchAction<'_>],
    ) -> Result<DispatchPolicy, String> {
        let mut actions = Vec::new();
        let mut proofs = Vec::new();
        for &DispatchAction {
            action,
            approved_by,
        } in dispatch
        {
            let start = actions.len();
            match action {
                Approval::Read(path) | Approval::Write(path) => {
                    actions.push(file_request(path, matches!(action, Approval::Write(_)))?.1);
                }
                Approval::Shell(command) => {
                    actions.extend(
                        argentic_harness::policy::subcommands(command)?
                            .into_iter()
                            .map(|command| ActionRequest::Shell {
                                command: command.into(),
                            }),
                    );
                }
                _ => return Err("Expected a file or shell action".into()),
            }
            proofs.extend(std::iter::repeat_n(approved_by, actions.len() - start));
        }
        let unapproved_read = match (actions.as_slice(), proofs.as_slice()) {
            ([action @ ActionRequest::Read { .. }], [None]) => Some(action.clone()),
            _ => None,
        };
        let mut payload = self.payload(call, "Revalidate tool access".into(), actions);
        payload["approvalProofs"] = json!(proofs);
        let lease = self
            .live_policy
            .lock_argentic_dispatch(&self.attempt, &payload)
            .await
            .map_err(|error| error.code)?;
        if let Some(lease) = lease {
            return dispatch_policy(lease).map_err(|error| error.code);
        }
        if let Some(read) = unapproved_read {
            // Let the harness see a live Ask and arrange approval outside the
            // parallel batch. This lease cannot authorize any file I/O.
            payload.as_object_mut().unwrap().remove("approvalProofs");
            let lease = self
                .live_policy
                .lock_argentic_dispatch(&self.attempt, &payload)
                .await
                .map_err(|error| error.code)?;
            if let Some(lease) = lease.filter(|lease| {
                lease.argentic.as_ref().is_some_and(|(policy, _)| {
                    evaluate_requested(policy, &read).is_ok_and(|effect| effect == Effect::Ask)
                })
            }) {
                return dispatch_policy(lease)
                    .map(DispatchPolicy::require_read_approval)
                    .map_err(|error| error.code);
            }
        }
        Err("Tool permission denied by current policy".into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn assert_spelling(path: &Path, expected: &str) {
        for (write, action) in [(false, "read"), (true, "write")] {
            let (_, request) = file_request(path, write).unwrap();
            assert_eq!(
                serde_json::to_value(request).unwrap(),
                json!({
                    "action": action,
                    "path": expected
                })
            );
        }
    }

    #[test]
    fn file_approval_requests_use_policy_paths() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().canonicalize().unwrap().join("memo.txt");
        let expected = path.to_str().unwrap();
        let expected = if cfg!(windows) {
            expected.trim_start_matches(r"\\?\").replace('\\', "/")
        } else {
            expected.to_owned()
        };
        assert_spelling(&path, &expected);
    }

    #[cfg(windows)]
    #[test]
    fn windows_file_approval_requests_accept_dos_and_verbatim_paths() {
        for path in [r"C:\work\memo.txt", r"\\?\C:\work\memo.txt"] {
            assert_spelling(Path::new(path), "C:/work/memo.txt");
        }
    }
}
