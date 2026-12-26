//! Native call authority. No process or network grant is manufactured here.
use crate::{
    engine::calls::{CallAuthority030, CallCommitFence030},
    engine::flow::Authority,
    engine::host::{HostStartLease, HostState},
    persistence::{
        dto::EngineOwner,
        flow030::{FlowEffect030, FlowIdentity030},
        flow_store030::{Authority030, CheckFuture, StoreError030},
        start030::StartCapture030,
        Result,
    },
};
use sqlx::SqliteConnection;
use std::sync::Arc;
use tokio::sync::Mutex;

pub(crate) struct NativeCallAuthority030<'a> {
    host: &'a HostState,
    lease: HostStartLease,
    owner: EngineOwner,
    harnesses: crate::harness::HarnessRegistry030,
}
impl<'a> NativeCallAuthority030<'a> {
    pub(crate) async fn capture(host: &'a HostState, owner: &EngineOwner) -> Result<Self> {
        let lease = host.start_lease().await?;
        if lease.owner(&owner.system_start_id)? != *owner {
            return Err(crate::persistence::failure(
                "AUTHORITY",
                "call",
                "Foreign call owner",
            ));
        }
        Ok(Self {
            host,
            lease,
            owner: owner.clone(),
            harnesses: crate::harness::HarnessRegistry030::with_codex(),
        })
    }
    pub(crate) fn with_harnesses(mut self, harnesses: &crate::harness::HarnessRegistry030) -> Self {
        self.harnesses = harnesses.clone();
        self
    }
    fn flow_authority(&self) -> Authority<'_> {
        Authority {
            runtime: self.host.flow030(),
            lease: &self.lease,
            owner: self.owner.clone(),
        }
    }
}
impl Authority030 for NativeCallAuthority030<'_> {
    fn wait_wall_time_ms(&self) -> Option<u64> {
        self.flow_authority().wait_wall_time_ms()
    }

    fn owner<'a>(
        &'a self,
        db: &'a mut SqliteConnection,
        id: &'a FlowIdentity030,
    ) -> CheckFuture<'a> {
        Box::pin(async move { self.flow_authority().owner(db, id).await })
    }
    fn effect<'a>(
        &'a self,
        db: &'a mut SqliteConnection,
        effect: &'a FlowEffect030,
    ) -> CheckFuture<'a> {
        Box::pin(async move { self.flow_authority().effect(db, effect).await })
    }
    fn settlement<'a>(
        &'a self,
        db: &'a mut SqliteConnection,
        effect: &'a FlowEffect030,
        receipt: &'a serde_json::Value,
    ) -> CheckFuture<'a> {
        Box::pin(async move { self.flow_authority().settlement(db, effect, receipt).await })
    }
    fn owner_epoch(&self) -> &str {
        &self.owner.owner_epoch
    }
}
impl CallAuthority030 for NativeCallAuthority030<'_> {
    fn generation(&self) -> &str {
        self.lease.generation()
    }
    fn ensure_live(&self) -> Result<()> {
        self.lease.ensure_live()
    }
    fn call_commits(&self) -> &CallCommitFence030 {
        &self.host.flow030().call_commits
    }
    fn admission_lock(&self) -> Arc<Mutex<()>> {
        self.host.run_admission_lock(&self.owner.system_start_id)
    }
    fn qualify_tx<'a>(
        &'a self,
        db: &'a mut SqliteConnection,
        capture: &'a StartCapture030,
        effect: &'a FlowEffect030,
        declaration: &'a str,
    ) -> CheckFuture<'a> {
        Box::pin(async move {
            self.owner(db, &capture.identity).await?;
            self.effect(db, effect).await?;
            #[cfg(test)]
            if crate::engine::fixtures::example::qualify_synthetic_call030(
                capture,
                effect,
                declaration,
            )
            .is_ok()
            {
                return Ok(());
            }
            let step = argentic_core::durable_json::value(declaration)?;
            let document: serde_json::Value =
                argentic_core::durable_json::value(&capture.authored_source)?;
            if crate::engine::qualification::product_diagnostic030(
                &document,
                Some(&capture.compiled_plan_json),
                &self.harnesses,
            )
            .is_some()
                || step["type"] != "call"
                || step.get("command").is_some() == step.get("mcp").is_some()
            {
                return Err(StoreError030::Authority);
            }
            if let Some(mcp) = step.get("mcp") {
                let server = mcp["server"].as_str().ok_or(StoreError030::Authority)?;
                let declaration = &document["mcpServers"][server];
                if (mcp["requestSecret"] == true
                    && crate::engine::qualification::private_mcp_endpoint(declaration).is_none())
                    || (!declaration["command"].is_array() && !declaration["url"].is_string())
                    || crate::engine::qualification::mcp_endpoint_diagnostic(server, declaration)
                        .is_some()
                {
                    return Err(StoreError030::Authority);
                }
            }
            Ok(())
        })
    }
}

#[cfg(all(test, feature = "agsdl-engine-qa", debug_assertions))]
mod tests {
    use super::*;
    use crate::engine::calls::{self as calls, tests::Fixture};

    #[tokio::test]
    async fn native_authority_refuses_unqualified_transport_and_foreign_generation() {
        // This call names an MCP server absent from the retained capture.
        let f = Fixture::new(r#"{"type":"call","mcp":{"server":"missing","tool":"check"}}"#).await;
        let owner = EngineOwner {
            system_start_id: f.id.system_start_id.clone(),
            owner_epoch: "owner".into(),
        };
        let host = crate::engine::host::route_attestation_test_host030(owner.clone(), "generation");
        let authority = NativeCallAuthority030::capture(&host, &owner)
            .await
            .unwrap();
        let Err(error) = calls::reserve_call030(&f.pool, &authority, &f.effect).await else {
            panic!("Native authority reserved a call with no captured server");
        };
        assert_eq!(error.code, "AUTHORITY");
        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM engine_flow030_calls")
            .fetch_one(&f.pool)
            .await
            .unwrap();
        assert_eq!(count, 0);
        let other = crate::engine::host::route_attestation_test_host030(
            owner.clone(),
            "retired-generation",
        );
        let authority = NativeCallAuthority030::capture(&other, &owner)
            .await
            .unwrap();
        let mut tx = f.pool.begin().await.unwrap();
        assert!(matches!(
            authority.owner(&mut tx, &f.id).await,
            Err(StoreError030::Authority)
        ));
    }

    #[tokio::test]
    async fn unknown_call_commit_blocks_all_flow_dispatch_until_exact_readback() {
        let f = Fixture::new(r#"{"type":"call","command":"true"}"#).await;
        let attempt = f.reserve().await;
        let owner = EngineOwner {
            system_start_id: f.id.system_start_id.clone(),
            owner_epoch: "owner".into(),
        };
        let host = crate::engine::host::route_attestation_test_host030(owner.clone(), "generation");
        let authority = NativeCallAuthority030::capture(&host, &owner)
            .await
            .unwrap();
        let mut tx = f.pool.begin().await.unwrap();
        let marker = crate::persistence::call_protocol030::commit_marker_tx(&mut tx, &attempt)
            .await
            .unwrap();
        tx.commit().await.unwrap();
        authority.call_commits().begin(&marker).unwrap();
        assert!(host.flow030().available(&f.id).is_err());
        assert!(crate::engine::flow::claim_expected(
            host.flow030(),
            &host,
            &f.pool,
            &f.id,
            &f.effect.id
        )
        .await
        .is_err());
        assert!(calls::inspect_call_commit030(&f.pool, &authority, &f.id)
            .await
            .unwrap());
        assert!(host.flow030().available(&f.id).is_ok());
    }
}
