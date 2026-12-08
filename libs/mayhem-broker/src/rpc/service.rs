use serde_json::Value;

use crate::{
    Broker, BrokerError, RequestId, SessionId,
    caller::{CallerContext, Grant, Scope, SessionActor},
};

use super::{
    CONVERSATION_ASK, RpcAction, RpcIntent, RpcLookup, RpcObservation, RpcOperationsStore,
    RpcRecord, RpcRecovery, RpcResource, RpcSource, RpcStore, TURN_INVOKE, claim::ClaimProof,
    transition::RpcReport,
};

impl<S: RpcStore> Broker<S> {
    pub async fn ask(
        &self,
        caller: &CallerContext,
        scope: &Scope,
        key: &str,
        recipient_session_id: &SessionId,
        text: &str,
    ) -> Result<RpcRecord, BrokerError> {
        let payload = Value::String(text.to_owned());
        self.submit(
            caller,
            scope,
            key,
            RpcIntent {
                source: RpcSource::Ask,
                target: recipient_session_id,
                operation: CONVERSATION_ASK,
                payload: &payload,
                deadline_ms: None,
                correlation_id: None,
                parent_id: None,
                lease: None,
            },
        )
        .await
    }

    pub async fn submit(
        &self,
        caller: &CallerContext,
        scope: &Scope,
        key: &str,
        intent: RpcIntent<'_>,
    ) -> Result<RpcRecord, BrokerError> {
        intent.validate()?;
        validate_key(key)?;
        let action = match intent.source {
            RpcSource::Ask => RpcAction::Ask,
            RpcSource::Request => RpcAction::Request,
        };
        let actor = authorize(
            caller,
            scope,
            action,
            |resource| matches!(resource, RpcResource::Target(target) if target == intent.target),
        )?;
        require_turn_grant(caller, intent)?;
        self.store.accept_rpc(actor, key, intent).await
    }

    pub async fn lookup(
        &self,
        caller: &CallerContext,
        scope: &Scope,
        key: &str,
        intent: RpcIntent<'_>,
    ) -> Result<RpcLookup, BrokerError> {
        intent.validate()?;
        validate_key(key)?;
        let actor = authorize(
            caller,
            scope,
            RpcAction::Lookup,
            |resource| matches!(resource, RpcResource::Target(target) if target == intent.target),
        )?;
        require_turn_grant(caller, intent)?;
        self.store.lookup_rpc(actor, key, intent).await
    }

    pub async fn reply(
        &self,
        caller: &CallerContext,
        scope: &Scope,
        request_id: &RequestId,
        text: &str,
    ) -> Result<RpcRecord, BrokerError> {
        validate_key(request_id.as_str())?;
        validate_key(text)?;
        let actor = authorize(
            caller,
            scope,
            RpcAction::Reply,
            |resource| matches!(resource, RpcResource::Request(id) if id == request_id),
        )?;
        self.store.reply_rpc(actor, request_id, text).await
    }

    pub async fn status(
        &self,
        caller: &CallerContext,
        scope: &Scope,
        request_id: &RequestId,
    ) -> Result<RpcRecord, BrokerError> {
        validate_key(request_id.as_str())?;
        let actor = authorize(
            caller,
            scope,
            RpcAction::Status,
            |resource| matches!(resource, RpcResource::Request(id) if id == request_id),
        )?;
        self.store.rpc_status(actor, request_id).await
    }

    pub async fn reconcile_rpc_records(
        &self,
        mode: RpcRecovery,
        now_ms: i64,
    ) -> Result<u64, BrokerError> {
        self.store.reconcile_rpcs(mode, now_ms).await
    }
}

impl<S: RpcOperationsStore> Broker<S> {
    pub async fn cancel_rpc(
        &self,
        caller: &CallerContext,
        scope: &Scope,
        request_id: &RequestId,
    ) -> Result<RpcRecord, BrokerError> {
        validate_key(request_id.as_str())?;
        let actor = authorize(
            caller,
            scope,
            RpcAction::Cancel,
            |resource| matches!(resource, RpcResource::Request(id) if id == request_id),
        )?;
        self.store.cancel_rpc(actor, request_id).await
    }

    pub async fn report_rpc(
        &self,
        caller: &CallerContext,
        scope: &Scope,
        request_id: &RequestId,
        report: RpcReport<'_>,
        proof: Option<&ClaimProof>,
    ) -> Result<RpcObservation, BrokerError> {
        validate_key(request_id.as_str())?;
        let actor = authorize(
            caller,
            scope,
            RpcAction::Report,
            |resource| matches!(resource, RpcResource::Request(id) if id == request_id),
        )?;
        self.store
            .report_rpc(actor, request_id, report, proof)
            .await
    }
}

fn require_turn_grant(caller: &CallerContext, intent: RpcIntent<'_>) -> Result<(), BrokerError> {
    if intent.operation == TURN_INVOKE
        && !caller.grants.iter().any(|grant| matches!(grant, Grant::Rpc(grant)
            if grant.action == RpcAction::TurnInvoke
                && matches!(&grant.resource, Some(RpcResource::Target(target)) if target == intent.target)))
    {
        return Err(BrokerError::GrantDenied);
    }
    Ok(())
}

fn validate_key(value: &str) -> Result<(), BrokerError> {
    if value.trim().is_empty() {
        return Err(BrokerError::InvalidInput);
    }
    Ok(())
}

fn authorize<'a>(
    caller: &'a CallerContext,
    scope: &Scope,
    action: RpcAction,
    matches_resource: impl Fn(&RpcResource) -> bool,
) -> Result<SessionActor<'a>, BrokerError> {
    caller.require_scope(scope)?;
    if !caller.grants.iter().any(|grant| matches!(grant, Grant::Rpc(grant) if grant.action == action && grant.resource.as_ref().is_none_or(&matches_resource))) {
        return Err(BrokerError::GrantDenied);
    }
    caller.session_actor()
}
