//! Typed access to the flow facts published with a human request.

use super::{JsonText, RuntimeProjectionScope030};
use crate::persistence::{
    public030::{HumanScope030, PublicHumanRequest030},
    Result,
};
use serde::Deserialize;

impl PublicHumanRequest030 {
    /// Read the typed flow facts carried in the existing `flowJson` wire field.
    /// Requests projected by the historical host can omit these facts.
    pub fn flow_facts(&self) -> Result<Option<HumanFlowFacts>> {
        self.flow_json.as_deref().map(decode).transpose()
    }
}

fn decode(text: &str) -> Result<HumanFlowFacts> {
    use argentic_core::durable_json;

    let mut facts = durable_json::value(text)?;
    for (pointer, path) in [
        ("/state/answer/answer", &["state", "answer", "answer"][..]),
        (
            "/state/resolution/answer/answer",
            &["state", "resolution", "answer", "answer"][..],
        ),
    ] {
        if let Some(answer) = facts.pointer_mut(pointer) {
            let raw =
                durable_json::at_path(text, path)?.expect("answer exists in the parsed flow facts");
            *answer = serde_json::Value::String(raw.get().to_owned());
        }
    }
    Ok(serde_json::from_value(facts)?)
}

/// Run, content, status and clock facts for one attested human request.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HumanFlowFacts {
    /// Run and source identity used when answering.
    pub scope: HumanScope030,
    /// Human request ID.
    pub id: String,
    /// Current revision of this request.
    pub revision: String,
    /// Work IDs associated with the request.
    pub work_ids: Vec<String>,
    /// Projected activations associated with the work IDs.
    pub occurrences: Vec<HumanFlowOccurrence>,
    /// Content to show the person.
    pub content: HumanFlowContent,
    /// Current observed status.
    pub state: HumanFlowState,
    /// Timing facts if the native clock has published an observation.
    pub clock: HumanFact<HumanClockFacts>,
}

/// A projected reference to one work occurrence.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HumanFlowOccurrence {
    /// Correlated work ID.
    pub work_id: String,
    /// Activation evidence published with this occurrence.
    pub activation: HumanActivationFact,
}

/// Activation reference supplied by the native projection.
#[derive(Debug, Clone, Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum HumanActivationFact {
    /// The work occurrence is correlated to an activation.
    Available {
        /// Run, source and snapshot to which the activation belongs.
        scope: RuntimeProjectionScope030,
        /// Activation ID in that snapshot.
        activation_id: String,
    },
}

/// A fact that may be absent from an older or incomplete native observation.
#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum HumanFact<T> {
    /// The native observation supplies this fact.
    Available {
        /// Observed fact.
        value: T,
    },
    /// The native observation has a gap.
    Unavailable {
        /// Stable name of the missing portion of the observation.
        gap: String,
    },
}

/// Person-facing content from the retained flow.
#[derive(Debug, Clone, Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum HumanFlowContent {
    /// A named choice in the authored flow.
    FlowChoice {
        /// Display title.
        title: String,
        /// Display description.
        description: String,
        /// Authored message text, including exact JSON payloads.
        message_json: JsonText,
        /// Permitted choices.
        choices: Vec<String>,
    },
    /// An actual action waiting for approval.
    ActionApproval {
        /// Display title.
        title: String,
        /// Screened adapter-specific action details.
        action_json: JsonText,
    },
    /// A plan subject to person review.
    Plan {
        /// Proposed plan text.
        plan: String,
    },
    /// A question with a call-specific answer schema.
    Question {
        /// Question text.
        question: String,
        /// Description of the expected response.
        expected_response: String,
        /// Schema evidence, if available.
        answer_contract: HumanFact<HumanAnswerContract>,
    },
}

/// Answer contract published by a call adapter.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HumanAnswerContract {
    /// Adapter protocol that interprets the schema.
    pub protocol: String,
    /// Exact schema supplied by the call.
    pub schema_json: JsonText,
}

/// Retained answer and submission metadata.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HumanAnswerFact {
    /// Exact JSON fragment as encoded in the retained flow facts.
    pub answer: JsonText,
    /// Recorded submitter or automatic expiry source.
    pub origin: String,
    /// Decimal millisecond timestamp, when retained.
    pub received_at_ms: Option<String>,
}

/// Durable resolution of a human request.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HumanResolution {
    /// Correlated resolution receipt.
    pub receipt_id: String,
    /// Decimal millisecond timestamp, when retained.
    pub resolved_at_ms: Option<String>,
    /// Whether the engine accepted the resolution.
    pub accepted: bool,
    /// Resolution reason given by the native engine.
    pub reason: String,
    /// Retained answer, if applicable.
    pub answer: Option<HumanAnswerFact>,
}

/// Lifecycle state of a human request.
#[derive(Debug, Clone, Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum HumanFlowState {
    /// A person can answer this request.
    Open,
    /// A person submitted an answer awaiting resolution.
    Submitted {
        /// Durable submission receipt.
        receipt_id: String,
        /// The submitted answer and metadata.
        answer: HumanAnswerFact,
    },
    /// A person or automatic policy resolved the request.
    Resolved {
        /// Durable submission receipt.
        receipt_id: String,
        /// Recorded resolution.
        resolution: HumanResolution,
    },
    /// The related work has consumed the answer.
    Consumed {
        /// Durable submission receipt.
        receipt_id: String,
        /// Receipt identity of the consumed resolution.
        resolution_receipt_id: String,
        /// Recorded resolution.
        resolution: HumanResolution,
    },
    /// The engine cannot confirm whether a resolution was consumed.
    Uncertain {
        /// Durable submission receipt.
        receipt_id: String,
        /// Stage at which the outcome became uncertain.
        phase: String,
        /// Recorded resolution.
        resolution: HumanResolution,
    },
    /// The request reached its deadline.
    Expired {
        /// Recorded expiry resolution.
        resolution: HumanResolution,
    },
    /// The request was closed before normal resolution.
    Cancelled {
        /// Recorded cancellation.
        resolution: HumanResolution,
    },
}

/// An exact timeout as encoded by this runtime edition.
#[derive(Debug, Clone, Deserialize)]
#[serde(untagged)]
pub enum HumanTimeout {
    /// JSON number stored by the reducer.
    Number(serde_json::Number),
    /// Original JSON timeout text stored by the host.
    Text(JsonText),
}

/// Timing facts attached to a human request.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HumanClockFacts {
    /// Opening timestamp in decimal milliseconds.
    pub opened_at_ms: Option<String>,
    /// Timestamp of this observation.
    pub observed_at_ms: String,
    /// Request timeout, if configured.
    pub timeout_ms: Option<HumanTimeout>,
    /// Machine clocks for work associated with this request.
    pub works: Vec<HumanWorkClock>,
}

/// Machine timing for one correlated work occurrence.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HumanWorkClock {
    /// Work ID whose timing is reported.
    pub work_id: String,
    /// Decimal elapsed machine milliseconds.
    pub machine_elapsed_ms: String,
    /// Decimal remaining machine milliseconds, if bounded.
    pub machine_remaining_ms: Option<String>,
    /// Whether person input or an operator hold paused the machine clock.
    pub machine_paused: bool,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn submitted_and_resolved_answers_keep_their_json_bytes() {
        const ANSWER: &str = r#"{ "z": -0, "a": 9007199254740993123456789.0012300e+99 }"#;
        let answer = format!(r#"{{"answer":{ANSWER},"origin":"person","receivedAtMs":"1"}}"#);
        let scope = serde_json::json!({
            "systemStartId":"run",
            "source":{
                "owner":{"projectId":"project","planId":"plan","branch":"main"},
                "revision":"1","sourceSha256":"sha256"
            }
        });
        for state in [
            format!(r#"{{"kind":"submitted","receiptId":"r","answer":{answer}}}"#),
            format!(
                r#"{{"kind":"resolved","receiptId":"r","resolution":{{"receiptId":"r","accepted":true,"reason":"answer","answer":{answer}}}}}"#
            ),
        ] {
            let facts = decode(&format!(
                r#"{{"scope":{scope},"id":"question","revision":"1","workIds":[],"occurrences":[],
                    "content":{{"kind":"plan","plan":"test"}},"state":{state},
                    "clock":{{"kind":"unavailable","gap":"clock"}}}}"#
            ))
            .unwrap();
            let answer = match facts.state {
                HumanFlowState::Submitted { answer, .. } => answer,
                HumanFlowState::Resolved { resolution, .. } => resolution.answer.unwrap(),
                state => panic!("unexpected state: {state:?}"),
            };
            assert_eq!(answer.answer.as_str(), ANSWER);
        }
    }
}
