//! Versioned, content-free projection of retained runs, including after restart.
//! A continuation binds the run, reducer revision and external projection facts.
use crate::engine::host::HostState;
use crate::persistence::{
    dto::EngineSourceRevision,
    failure,
    flow030::{FlowPlan030, FlowState030},
    runtime_projection030::{
        self, RuntimeActivation030, RuntimeGroup030, RuntimeInstance030, RuntimePath030,
        RuntimeProjection030,
    },
    Result,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::{Connection, Row, SqliteConnection, SqlitePool};
use std::collections::BTreeSet;

const PAGE_SIZE: usize = 100;

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RuntimeProjectionScope030 {
    pub system_start_id: String,
    pub source: EngineSourceRevision,
    pub snapshot_id: String,
}

/// The first page obtains the snapshot identity from the authenticated capture.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RuntimeProjectionQuery030 {
    pub system_start_id: String,
    pub source: EngineSourceRevision,
    pub snapshot_id: Option<String>,
}

/// Cursor returned by the previous projection page.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RuntimeProjectionContinuation030 {
    pub scope: RuntimeProjectionScope030,
    pub revision: String,
    pub offset: u32,
    /// Binds the cursor to external projection facts for AgSDL 0.4 and later
    /// and for interrupted 0.3 runs. Restart at page one on `CONFLICT`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot_version: Option<String>,
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase", deny_unknown_fields)]
#[allow(
    clippy::large_enum_variant,
    reason = "Boxing activation data changes the public projection item type"
)]
pub enum RuntimeProjectionItem030 {
    Instance { value: RuntimeInstance030 },
    Activation { value: RuntimeActivation030 },
    Group { value: RuntimeGroup030 },
    Path { value: RuntimePath030 },
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase", deny_unknown_fields)]
pub enum OperatorWorkState {
    Holding,
    Held,
    Interrupted { code: String },
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RuntimeProjectionPage030 {
    pub scope: RuntimeProjectionScope030,
    pub flow_invocation_id: String,
    pub revision: String,
    pub stopping: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub paused: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub interrupted_while_paused: bool,
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub operator_works: std::collections::BTreeMap<String, OperatorWorkState>,
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub model_overrides: std::collections::BTreeMap<String, crate::capture::ModelOverride>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub termination_uncertain: bool,
    /// Operator disposition of an unresolved Stop from a previous host.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop_resolution: Option<Box<crate::api::StopResolution>>,
    /// The standalone host fenced this run after its Stop failed recovery checks.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub stop_recovery_quarantined: bool,
    pub verdict: Option<String>,
    pub total: String,
    pub items: Vec<RuntimeProjectionItem030>,
    pub next_page: Option<RuntimeProjectionContinuation030>,
}

fn page(
    scope: RuntimeProjectionScope030,
    continuation: Option<&RuntimeProjectionContinuation030>,
    revision: &str,
    snapshot_version: Option<String>,
    total: usize,
    project: impl FnOnce(usize) -> Result<RuntimeProjection030>,
) -> Result<RuntimeProjectionPage030> {
    let offset = match continuation {
        Some(cursor) => {
            if cursor.scope != scope
                || cursor.revision != revision
                || cursor.snapshot_version != snapshot_version
            {
                return Err(failure(
                    "CONFLICT",
                    "continuation",
                    "Projection changed since the previous page",
                ));
            }
            let offset = cursor.offset as usize;
            // An unversioned 0.3 cursor may explicitly re-read page one.
            // An interruption introduces a snapshot version and invalidates it.
            let legacy_first = offset == 0 && snapshot_version.is_none();
            if !legacy_first
                && (offset == 0 || !offset.is_multiple_of(PAGE_SIZE) || offset >= total)
            {
                return Err(failure(
                    "CONFLICT",
                    "continuation",
                    "Projection offset is invalid",
                ));
            }
            offset
        }
        None => 0,
    };
    let view = project(offset)?;
    if scope.system_start_id != view.system_start_id || scope.snapshot_id != view.snapshot_id {
        return Err(failure(
            "CORRELATION",
            "scope",
            "Projection scope differs from captured flow",
        ));
    }
    // The pure projector sorts section IDs and preserves branch/path/FIFO order.
    let mut items: Vec<RuntimeProjectionItem030> = view
        .instances
        .into_iter()
        .map(|value| RuntimeProjectionItem030::Instance { value })
        .collect();
    items.extend(
        view.activations
            .into_iter()
            .map(|value| RuntimeProjectionItem030::Activation { value }),
    );
    items.extend(
        view.groups
            .into_iter()
            .map(|value| RuntimeProjectionItem030::Group { value }),
    );
    items.extend(
        view.paths
            .into_iter()
            .map(|value| RuntimeProjectionItem030::Path { value }),
    );
    let end = offset.saturating_add(PAGE_SIZE).min(total);
    let next_page = if end < total {
        Some(RuntimeProjectionContinuation030 {
            scope: scope.clone(),
            revision: view.revision.clone(),
            snapshot_version,
            offset: u32::try_from(end)
                .map_err(|_| failure("INPUT_LIMIT", "continuation", "Projection is too large"))?,
        })
    } else {
        None
    };
    Ok(RuntimeProjectionPage030 {
        scope,
        flow_invocation_id: view.flow_invocation_id,
        revision: view.revision,
        stopping: view.stopping,
        paused: false,
        interrupted_while_paused: false,
        operator_works: Default::default(),
        model_overrides: Default::default(),
        termination_uncertain: false,
        stop_resolution: None,
        stop_recovery_quarantined: false,
        verdict: view.verdict,
        total: total.to_string(),
        items,
        next_page,
    })
}

fn snapshot_version(
    handoffs: &BTreeSet<String>,
    interrupted: bool,
    revoked: bool,
    mcp_uncertain: bool,
) -> Result<String> {
    let facts = serde_json::to_vec(&(handoffs, interrupted, revoked, mcp_uncertain))?;
    Ok(format!("{:x}", Sha256::digest(facts)))
}

pub(crate) async fn read(
    host: &HostState,
    pool: &SqlitePool,
    query: RuntimeProjectionQuery030,
    continuation: Option<RuntimeProjectionContinuation030>,
) -> Result<RuntimeProjectionPage030> {
    let mut db = pool.acquire().await?;
    read_on(host, &mut db, query, continuation).await
}

/// An observer may already hold a snapshot spanning multiple projections.
pub(crate) async fn read_on(
    host: &HostState,
    db: &mut SqliteConnection,
    query: RuntimeProjectionQuery030,
    continuation: Option<RuntimeProjectionContinuation030>,
) -> Result<RuntimeProjectionPage030> {
    Ok(
        read_view(host, db, query, Selection::Page(continuation.as_ref()))
            .await?
            .0,
    )
}

/// Read one Deliver activation regardless of the page it would appear on.
/// The caller checks its retained event and admission in the same transaction.
pub(crate) async fn read_delivery_on(
    host: &HostState,
    db: &mut SqliteConnection,
    query: RuntimeProjectionQuery030,
    event_id: &str,
) -> Result<(RuntimeProjectionPage030, FlowState030)> {
    read_view(host, db, query, Selection::Delivery(event_id)).await
}

enum Selection<'a> {
    Page(Option<&'a RuntimeProjectionContinuation030>),
    Delivery(&'a str),
}

async fn read_view(
    host: &HostState,
    db: &mut SqliteConnection,
    query: RuntimeProjectionQuery030,
    selection: Selection<'_>,
) -> Result<(RuntimeProjectionPage030, FlowState030)> {
    // Observation does not require a live executor or grant authority to resume.
    // Read capture and state together so a page describes one committed revision.
    let mut tx = db.begin().await?;
    let row = sqlx::query("SELECT s.capture_json,r.plan_json,
        CASE WHEN ? OR r.state_json ->> '$.stopping' THEN r.state_json
            ELSE json_set(r.state_json, '$.events', json('{}')) END AS state_json,
        r.source_json,r.snapshot_id,r.epoch,
        (SELECT json_group_array(h.effect_id) FROM engine_flow030_handoffs h
          WHERE h.system_id=r.system_id AND h.invocation_id=r.invocation_id
          AND h.receipt_json ->> '$.kind'='nativeOwnedHandoff030') AS handoffs,
        (SELECT json_group_array(c.activation_id) FROM engine_flow030_private_mcp p
          JOIN engine_flow030_calls c USING(call_id)
          WHERE c.system_id=r.system_id AND c.invocation_id=r.invocation_id
          AND (p.intent_ms IS NULL OR p.result IS NOT NULL)) AS private_mcp_resolved,
        EXISTS(SELECT 1 FROM engine_flow030_private_mcp p
          JOIN engine_flow030_calls c USING(call_id)
          WHERE c.system_id=r.system_id AND c.invocation_id=r.invocation_id
          AND p.intent_ms IS NOT NULL AND p.result IS NULL) AS private_mcp_unresolved,
        EXISTS(SELECT 1 FROM engine_flow030_interruptions i WHERE i.system_id=r.system_id) AS interrupted,
        EXISTS(SELECT 1 FROM engine_flow030_owners o WHERE o.system_id=r.system_id AND o.status='revoked') AS revoked FROM engine_start030_requests s JOIN engine_flow030_runs r ON r.system_id=s.system_id AND r.invocation_id=s.invocation_id WHERE s.system_id=?")
        .bind(matches!(selection, Selection::Delivery(_)))
        .bind(&query.system_start_id).fetch_optional(&mut *tx).await?
        .ok_or_else(|| failure("NOT_FOUND", "systemStartId", "Native flow capture is absent"))?;
    let capture: crate::persistence::start030::StartCapture030 =
        serde_json::from_str(row.try_get("capture_json")?)?;
    let mut state: crate::persistence::flow030::FlowState030 =
        serde_json::from_str(row.try_get("state_json")?)?;
    // Both fields are echoed by observation, including the read-only replay
    // report when state differs from the journal. Keep their wire types
    // closed even if stored state is malformed. "interrupted" is derived
    // below from the host interruption record, never from a flow verdict.
    crate::persistence::decimal(&state.revision)?;
    crate::persistence::require(
        matches!(
            state.verdict.as_deref(),
            None | Some("succeeded" | "failed" | "cancelled")
        ),
        "Invalid flow verdict",
    )?;
    let source: EngineSourceRevision = serde_json::from_str(row.try_get("source_json")?)?;
    if capture.source != query.source
        || capture.identity.system_start_id != query.system_start_id
        || state.identity != capture.identity
        || source != capture.source
        || row.try_get::<String, _>("snapshot_id")? != capture.identity.snapshot_id
        || row.try_get::<String, _>("epoch")? != capture.identity.epoch
        || row.try_get::<&str, _>("plan_json")? != capture.compiled_plan_json
        || state.plan_sha256.as_ref().is_some_and(|digest| {
            digest != &crate::source::sha256(capture.compiled_plan_json.as_bytes())
        })
        || query
            .snapshot_id
            .as_ref()
            .is_some_and(|id| *id != capture.identity.snapshot_id)
    {
        return Err(failure(
            "CORRELATION",
            "scope",
            "Projection source or snapshot differs",
        ));
    }
    let scope = RuntimeProjectionScope030 {
        system_start_id: query.system_start_id,
        source: query.source,
        snapshot_id: capture.identity.snapshot_id,
    };
    let plan: FlowPlan030 = serde_json::from_str(&capture.compiled_plan_json)?;
    let handoffs = serde_json::from_str(row.try_get("handoffs")?)?;
    let current = argentic_core::uses_040_flow(&plan.versions.contract);
    let inline_events = !state.events.is_empty();
    if current && state.stopping {
        crate::persistence::flow_store030::hydrate_steer_resolutions(&mut tx, &mut state)
            .await
            .map_err(|_| failure("CORRELATION", "projection", "Retained steer proof differs"))?;
    }
    let resolution = if current && state.stopping && state.verdict.is_none() {
        crate::agsdl_host_stop030::resolution::read(&mut tx, &scope.system_start_id).await?
    } else {
        None
    };
    tx.commit().await?;
    let interrupted: bool = row.try_get("interrupted")?;
    let revoked: bool = row.try_get("revoked")?;
    let private_mcp_resolved: BTreeSet<String> =
        serde_json::from_str(row.try_get("private_mcp_resolved")?)?;
    let private_mcp_unresolved: bool = row.try_get("private_mcp_unresolved")?;
    let mcp_uncertain = current
        && host
            .flow030()
            .supervisor_registry()
            .mcp_termination_uncertain(&scope.system_start_id);
    // Interruption is recorded outside the reducer, without changing its revision.
    let mut snapshot_version = (current || interrupted)
        .then(|| snapshot_version(&handoffs, interrupted, revoked, mcp_uncertain))
        .transpose()?;
    if resolution.is_some() || !private_mcp_resolved.is_empty() || private_mcp_unresolved {
        let facts = serde_json::to_vec(&(
            snapshot_version,
            &resolution,
            &private_mcp_resolved,
            private_mcp_unresolved,
        ))?;
        snapshot_version = Some(format!("{:x}", Sha256::digest(facts)));
    }
    let (continuation, first, total, limit) = match selection {
        Selection::Page(continuation) => (
            continuation,
            0,
            state.instances.len()
                + state.activations.len()
                + state.groups.len()
                + state.paths.len(),
            PAGE_SIZE,
        ),
        Selection::Delivery(event_id) => {
            let id = state.identity.delivery_activation_id(event_id);
            // The projector sorts by ID within each section but preserves
            // the reducer's original sequence number on the message.
            let first =
                state.instances.len() + state.activations.iter().filter(|a| a.id < id).count();
            let len = usize::from(state.activations.iter().any(|a| a.id == id));
            (None, first, len, len)
        }
    };
    let mut page = page(
        scope,
        continuation,
        &state.revision,
        snapshot_version,
        total,
        |offset| {
            runtime_projection030::project_runtime_page030(
                &plan,
                &state,
                &handoffs,
                first + offset,
                limit,
            )
            .map_err(|error| failure("CORRELATION", "projection", &error.to_string()))
        },
    )?;
    page.model_overrides = crate::capture::verify_model_overrides(
        &plan,
        &serde_json::from_str(&capture.registry_json)?,
    )?;
    if interrupted {
        page.verdict = Some("interrupted".into());
        page.stopping = false;
    }
    if current {
        page.stopping &= page.verdict.is_none() && resolution.is_none();
        page.stop_resolution = resolution.map(Box::new);
        page.paused = state.paused && page.verdict.is_none();
        page.interrupted_while_paused = state.paused && interrupted;
        page.operator_works = state
            .operator_holds
            .iter()
            .map(|(id, hold)| {
                let status = if interrupted {
                    OperatorWorkState::Interrupted {
                        code: "INTERRUPTED".into(),
                    }
                } else if hold.ready {
                    OperatorWorkState::Held
                } else {
                    OperatorWorkState::Holding
                };
                (id.clone(), status)
            })
            .collect();
    }
    page.termination_uncertain = (current && private_mcp_unresolved && (revoked || mcp_uncertain))
        || ((interrupted || (current && (revoked || mcp_uncertain) && page.verdict.is_none()))
            && state.activations.iter().any(|activation| {
                activation.physical && !private_mcp_resolved.contains(&activation.id)
            }));
    if !inline_events {
        // Steer hydration only materializes a subset of a detached journal.
        // Keep the original representation for subsequent event lookups.
        state.events.clear();
    }
    Ok((page, state))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::persistence::dto::EngineSourceOwner;

    fn test_page(
        scope: RuntimeProjectionScope030,
        continuation: Option<RuntimeProjectionContinuation030>,
        mut view: RuntimeProjection030,
        snapshot_version: Option<String>,
    ) -> Result<RuntimeProjectionPage030> {
        let revision = view.revision.clone();
        let total = view.instances.len();
        page(
            scope,
            continuation.as_ref(),
            &revision,
            snapshot_version,
            total,
            |offset| {
                view.instances = view
                    .instances
                    .into_iter()
                    .skip(offset)
                    .take(PAGE_SIZE)
                    .collect();
                Ok(view)
            },
        )
    }

    #[test]
    fn continuation_is_bound_to_scope_revision_and_external_facts() {
        let scope = RuntimeProjectionScope030 {
            system_start_id: "system".into(),
            snapshot_id: "snapshot".into(),
            source: EngineSourceRevision {
                owner: EngineSourceOwner {
                    project_id: "project".into(),
                    plan_id: "plan".into(),
                    branch: "develop".into(),
                },
                revision: "1".into(),
                source_sha256: "a".repeat(64),
            },
        };
        let instance = |id: usize| RuntimeInstance030 {
            id: format!("{id:03}"),
            agent: "worker".into(),
            selector_kind: "shared".into(),
            selector_name: None,
            current_activation_id: None,
            queue_activation_ids: vec![],
            discarded: false,
        };
        let view = RuntimeProjection030 {
            system_start_id: "system".into(),
            flow_invocation_id: "flow".into(),
            snapshot_id: "snapshot".into(),
            revision: "7".into(),
            stopping: false,
            verdict: None,
            instances: (0..101).map(instance).collect(),
            activations: vec![],
            groups: vec![],
            paths: vec![],
        };
        let handoffs = BTreeSet::new();
        let version = Some(snapshot_version(&handoffs, false, false, false).unwrap());
        let first = test_page(scope.clone(), None, view.clone(), version.clone()).unwrap();
        assert_eq!(first.items.len(), 100);
        let legacy = serde_json::to_value(&first).unwrap();
        assert!(legacy.get("terminationUncertain").is_none());
        assert_eq!(
            serde_json::from_value::<RuntimeProjectionPage030>(legacy).unwrap(),
            first
        );
        let mut uncertain = first.clone();
        uncertain.termination_uncertain = true;
        assert_eq!(
            serde_json::to_value(uncertain).unwrap()["terminationUncertain"],
            true
        );
        let next = first.next_page.unwrap();
        let mut exact_pages = view.clone();
        exact_pages.instances = (0..200).map(instance).collect();
        for offset in [0, 1, 99, 101, 200, u32::MAX] {
            let mut cursor = next.clone();
            cursor.offset = offset;
            let error = test_page(
                scope.clone(),
                Some(cursor),
                exact_pages.clone(),
                version.clone(),
            )
            .unwrap_err();
            assert_eq!(error.code, "CONFLICT", "offset {offset}");
            assert_eq!(error.pointer, "continuation");
        }
        assert_eq!(
            test_page(
                scope.clone(),
                Some(next.clone()),
                view.clone(),
                version.clone()
            )
            .unwrap()
            .items
            .len(),
            1
        );
        let old_page = test_page(scope.clone(), None, view.clone(), None).unwrap();
        let old_cursor = serde_json::to_value(old_page.next_page.unwrap()).unwrap();
        assert!(old_cursor.get("snapshotVersion").is_none());
        let old_cursor: RuntimeProjectionContinuation030 =
            serde_json::from_value(old_cursor).unwrap();
        assert_eq!(
            test_page(scope.clone(), Some(old_cursor.clone()), view.clone(), None)
                .unwrap()
                .items
                .len(),
            1
        );
        assert_eq!(
            test_page(
                scope.clone(),
                Some(old_cursor),
                view.clone(),
                version.clone()
            )
            .unwrap_err()
            .code,
            "CONFLICT"
        );
        let admitted = BTreeSet::from(["effect".into()]);
        for changed_version in [
            snapshot_version(&admitted, false, false, false).unwrap(),
            snapshot_version(&handoffs, true, true, false).unwrap(),
            snapshot_version(&handoffs, false, false, true).unwrap(),
        ] {
            assert_eq!(
                test_page(
                    scope.clone(),
                    Some(next.clone()),
                    view.clone(),
                    Some(changed_version)
                )
                .unwrap_err()
                .code,
                "CONFLICT"
            );
        }
        let mut changed = view.clone();
        changed.revision = "8".into();
        assert_eq!(
            test_page(scope.clone(), Some(next.clone()), changed, version.clone())
                .unwrap_err()
                .code,
            "CONFLICT"
        );
        let mut other = next;
        other.scope.snapshot_id = "other".into();
        assert_eq!(
            test_page(scope, Some(other), view, version)
                .unwrap_err()
                .code,
            "CONFLICT"
        );
    }
}
