use serde::{Deserialize, Serialize};

macro_rules! dto {
    ($(#[$attr:meta])* $name:ident { $($field:ident : $ty:ty),* $(,)? }) => {
        $(#[$attr])*
        #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
        #[serde(rename_all = "camelCase", deny_unknown_fields)]
        pub struct $name { $(pub $field: $ty),* }
    };
}
dto!(
    #[derive(schemars::JsonSchema)]
    EngineSourceOwner {
        project_id: String,
        plan_id: String,
        branch: String
    }
);
dto!(
    #[derive(schemars::JsonSchema)]
    EngineSourceRevision {
        owner: EngineSourceOwner,
        revision: String,
        source_sha256: String
    }
);
#[derive(schemars::JsonSchema, Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct EngineAssociations {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub task_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub workspace_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub conversation_id: Option<String>,
}
dto!(
    #[derive(schemars::JsonSchema)]
    EngineVersions {
        snapshot: String,
        contract: String,
        compiler: String,
        runtime: String,
        registry: String,
        profile: String
    }
);
dto!(EngineAgentConfiguration {
    agent_name: String,
    configuration_name: String,
    provider_id: String,
    model_id: String,
    configuration_json: String,
    settings_json: String,
    permissions_json: String,
    scope_json: String
});
dto!(EngineSnapshot { system_start_id: String, source: EngineSourceRevision, authored_source: String, versions: EngineVersions, agents: Vec<EngineAgentConfiguration>, compiled_plan_json: String, associations: EngineAssociations });
dto!(
    #[derive(schemars::JsonSchema)]
    EngineEntry {
        delivery_id: String,
        message_json: String
    }
);
dto!(EngineStartRequest { source: EngineSourceRevision, profile: String, associations: EngineAssociations, request_id: String, entry: Option<EngineEntry> });
dto!(EngineStartReceipt {
    system_start_id: String,
    flow_invocation_id: String,
    snapshot: EngineSnapshot
});
dto!(#[derive(schemars::JsonSchema)]
EngineWork { system_start_id: String, flow_invocation_id: String, activation_id: String, step: Option<Vec<String>>, agent_instance_id: Option<String> });
dto!(EngineValue {
    origin: String,
    value_json: String
});
dto!(EngineDelivery {
    delivery_id: String,
    work: EngineWork,
    input: EngineValue
});
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct EngineAcceptedDelivery {
    #[serde(flatten)]
    pub delivery: EngineDelivery,
    pub queue_sequence: String,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "camelCase",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
pub enum EngineStopState {
    None,
    Requested {
        request_id: String,
    },
    Uncertain {
        request_id: String,
        reason: String,
    },
    Confirmed {
        request_id: String,
        evidence_json: String,
    },
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "camelCase",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
pub enum EngineOutcome {
    Completed { output: EngineValue },
    Failed { code: String, error_json: String },
    Stopped { evidence_json: String },
}
dto!(EngineMemory {
    agent_instance_id: String,
    revision: String,
    format_version: String,
    state_json: String
});
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct EngineActivation {
    pub delivery: EngineAcceptedDelivery,
    pub work_state: String,
    pub stop_state: EngineStopState,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub admitted_epoch: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub terminal: Option<EngineOutcome>,
}
dto!(EngineOwner {
    system_start_id: String,
    owner_epoch: String
});
dto!(EngineTerminalCommit {owner: EngineOwner, work: EngineWork, outcome: EngineOutcome, termination_evidence_json: String, response_cursor: String, memory: Option<EngineMemory>, outgoing: Vec<EngineDelivery>});
dto!(EngineStopRequest { system_start_id: String, request_id: String, activation_id: Option<String> });
dto!(EngineEvent {system_start_id: String, sequence: String, work: Option<EngineWork>, kind: String, payload_json: String});
dto!(EngineEventPage {events: Vec<EngineEvent>, next_cursor: String, has_more: bool});
dto!(EngineProjection {system_start_id: String, cursor: String, activations: Vec<EngineActivation>, system_stop: EngineStopState});
dto!(EngineContext {
    owner: EngineOwner,
    work: EngineWork,
    permissions_json: String,
    scope_json: String,
    registry_version: String
});
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "camelCase",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
pub enum EngineEffectIdentity {
    Provider {
        provider_attempt_id: String,
    },
    Tool {
        tool_invocation_id: String,
        provider_attempt_id: Option<String>,
    },
}
dto!(EngineEffect {
    context: EngineContext,
    effect: EngineEffectIdentity,
    invocation_json: String
});
dto!(EngineSettlement {
    context: EngineContext,
    effect: EngineEffectIdentity,
    status: String,
    evidence_json: String
});
#[derive(schemars::JsonSchema, Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SourceErrorKind {
    Io,
    InvalidContent,
}

dto!(
    #[derive(schemars::JsonSchema)]
    SourceDiagnostic {
        path: String,
        pointer: String,
        kind: SourceErrorKind,
    }
);

/// Failure from a native engine operation. The wire code stays open to
/// compiler, source and harness-specific diagnostics.
#[derive(schemars::JsonSchema, Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct EngineFailure {
    pub code: String,
    pub pointer: String,
    pub message: String,
    pub work: Option<EngineWork>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<Box<SourceDiagnostic>>,
}

impl std::fmt::Display for EngineFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} at {}: {}", self.code, self.pointer, self.message)
    }
}

impl std::error::Error for EngineFailure {}
