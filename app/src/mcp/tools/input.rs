use serde_json::{Map, Value};

use super::Action;

pub(super) struct Input<'a> {
    pub args: &'a Map<String, Value>,
    pub workspace: &'a str,
    pub profile: &'a str,
    pub session_id: Option<&'a str>,
    pub incarnation: Option<i64>,
    pub idempotency_key: Option<&'a str>,
}

#[derive(Debug)]
pub(super) struct InputError {
    pub field: String,
}

pub(super) struct Validator;

impl Validator {
    pub(super) fn error(&self, field: &str) -> InputError {
        InputError {
            field: field.to_owned(),
        }
    }

    // Unknown keys are untrusted and can themselves contain secrets.
    pub(super) fn keys(
        &self,
        object: &Map<String, Value>,
        allowed: &[&str],
        field: &str,
    ) -> Result<(), InputError> {
        if object.keys().any(|key| !allowed.contains(&key.as_str())) {
            return Err(self.error(field));
        }
        Ok(())
    }

    pub(super) fn object<'a>(
        &self,
        object: &'a Map<String, Value>,
        key: &str,
        field: &str,
    ) -> Result<&'a Map<String, Value>, InputError> {
        object
            .get(key)
            .and_then(Value::as_object)
            .ok_or_else(|| self.error(field))
    }

    pub(super) fn string<'a>(
        &self,
        object: &'a Map<String, Value>,
        key: &str,
        field: &str,
    ) -> Result<&'a str, InputError> {
        object
            .get(key)
            .and_then(Value::as_str)
            .filter(|value| !value.trim().is_empty())
            .ok_or_else(|| self.error(field))
    }

    pub(super) fn optional_string<'a>(
        &self,
        object: &'a Map<String, Value>,
        key: &str,
        field: &str,
    ) -> Result<Option<&'a str>, InputError> {
        if object.contains_key(key) {
            self.string(object, key, field).map(Some)
        } else {
            Ok(None)
        }
    }

    fn positive(
        &self,
        object: &Map<String, Value>,
        key: &str,
        field: &str,
    ) -> Result<i64, InputError> {
        object
            .get(key)
            .and_then(Value::as_i64)
            .filter(|value| *value > 0)
            .ok_or_else(|| self.error(field))
    }

    pub(super) fn optional_positive(
        &self,
        object: &Map<String, Value>,
        key: &str,
        field: &str,
    ) -> Result<Option<i64>, InputError> {
        if object.contains_key(key) {
            self.positive(object, key, field).map(Some)
        } else {
            Ok(None)
        }
    }

    fn capabilities(&self, args: &Map<String, Value>, required: bool) -> Result<(), InputError> {
        if !required && !args.contains_key("capabilities") {
            return Ok(());
        }
        let items = args
            .get("capabilities")
            .and_then(Value::as_array)
            .ok_or_else(|| self.error("args.capabilities"))?;
        if items
            .iter()
            .any(|item| item.as_str().is_none_or(|s| s.trim().is_empty()))
        {
            return Err(self.error("args.capabilities"));
        }
        Ok(())
    }

    fn presence(&self, args: &Map<String, Value>) -> Result<(), InputError> {
        self.optional_string(args, "display_name", "args.display_name")?;
        self.optional_string(args, "host_status", "args.host_status")?;
        self.optional_positive(args, "presence_ttl_ms", "args.presence_ttl_ms")?;
        Ok(())
    }

    fn args(&self, action: Action, args: &Map<String, Value>) -> Result<(), InputError> {
        use Action::*;
        match action {
            Lease(operation) => {
                super::leases::validate(operation, args).map_err(|field| self.error(field))?
            }
            List | ListCwd | ListMachine => {
                let allowed: &[&str] = match action {
                    List => &["cursor", "machine_name", "cwd"],
                    ListCwd => &["cursor", "cwd"],
                    _ => &["cursor", "machine_name"],
                };
                self.keys(args, allowed, "args")?;
                self.optional_string(args, "cursor", "args.cursor")?;
                self.optional_string(args, "machine_name", "args.machine_name")?;
                self.optional_string(args, "cwd", "args.cwd")?;
            }
            Inbox => {
                self.keys(args, &["cursor", "wait_ms"], "args")?;
                if args
                    .get("wait_ms")
                    .is_some_and(|value| !value.as_u64().is_some_and(|ms| ms <= 30_000))
                {
                    return Err(self.error("args.wait_ms"));
                }
                self.optional_string(args, "cursor", "args.cursor")?;
            }
            Send | Ask => {
                self.keys(args, &["recipient_session_id", "text"], "args")?;
                self.string(args, "recipient_session_id", "args.recipient_session_id")?;
                self.string(args, "text", "args.text")?;
            }
            Reply => {
                self.keys(args, &["request_id", "text"], "args")?;
                self.string(args, "request_id", "args.request_id")?;
                self.string(args, "text", "args.text")?;
            }
            Status | RpcStatus | RpcCancel => {
                self.keys(args, &["request_id"], "args")?;
                self.string(args, "request_id", "args.request_id")?;
            }
            RpcReport => {
                self.keys(args, &["request_id", "report", "claim_proof"], "args")?;
                self.string(args, "request_id", "args.request_id")?;
                let report = self.object(args, "report", "args.report")?;
                let kind = self.string(report, "kind", "args.report.kind")?;
                if args.contains_key("claim_proof") {
                    if !matches!(kind, "result" | "error") {
                        return Err(self.error("args.claim_proof"));
                    }
                    let proof = self.string(args, "claim_proof", "args.claim_proof")?;
                    if proof.len() != 64
                        || !proof
                            .bytes()
                            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
                    {
                        return Err(self.error("args.claim_proof"));
                    }
                }
                match kind {
                    "running" => self.keys(report, &["kind"], "args.report")?,
                    "result" => {
                        self.keys(report, &["kind", "result"], "args.report")?;
                        if !report.contains_key("result") {
                            return Err(self.error("args.report.result"));
                        }
                    }
                    "error" => {
                        self.keys(report, &["kind", "error"], "args.report")?;
                        self.string(report, "error", "args.report.error")?;
                    }
                    "cancel_ack" => {
                        self.keys(report, &["kind", "not_started"], "args.report")?;
                        if !report.get("not_started").is_some_and(Value::is_boolean) {
                            return Err(self.error("args.report.not_started"));
                        }
                    }
                    _ => return Err(self.error("args.report.kind")),
                }
            }
            Register => {
                self.keys(
                    args,
                    &[
                        "host_kind",
                        "machine_name",
                        "cwd",
                        "capabilities",
                        "display_name",
                        "host_status",
                        "presence_ttl_ms",
                        "introduction",
                        "resume_session_id",
                        "resume_secret",
                    ],
                    "args",
                )?;
                self.string(args, "host_kind", "args.host_kind")?;
                self.optional_string(args, "cwd", "args.cwd")?;
                self.capabilities(args, true)?;
                self.presence(args)?;
                let session =
                    self.optional_string(args, "resume_session_id", "args.resume_session_id")?;
                let secret = self.optional_string(args, "resume_secret", "args.resume_secret")?;
                match (session, secret) {
                    (Some(_), None) => return Err(self.error("args.resume_secret")),
                    (None, Some(_)) => return Err(self.error("args.resume_session_id")),
                    (Some(_), Some(_)) if args.contains_key("introduction") => {
                        return Err(self.error("args.introduction"));
                    }
                    (Some(_), Some(_)) if args.contains_key("machine_name") => {
                        return Err(self.error("args.machine_name"));
                    }
                    (None, None) => {
                        self.optional_string(args, "introduction", "args.introduction")?;
                        self.optional_string(args, "machine_name", "args.machine_name")?;
                    }
                    _ => {}
                }
            }
            UpdateIntroduction => {
                self.keys(args, &["introduction"], "args")?;
                self.string(args, "introduction", "args.introduction")?;
            }
            Heartbeat => {
                self.keys(
                    args,
                    &[
                        "display_name",
                        "host_status",
                        "capabilities",
                        "presence_ttl_ms",
                    ],
                    "args",
                )?;
                self.presence(args)?;
                self.capabilities(args, false)?;
            }
            Close => self.keys(args, &[], "args")?,
            MessagesRead => {
                self.keys(args, &["cursor", "limit", "include_acked"], "args")?;
                self.optional_string(args, "cursor", "args.cursor")?;
                self.optional_positive(args, "limit", "args.limit")?;
                if args.contains_key("include_acked") && !args["include_acked"].is_boolean() {
                    return Err(self.error("args.include_acked"));
                }
            }
            MessagesAck => {
                self.keys(args, &["delivery_id", "stage", "evidence"], "args")?;
                self.string(args, "delivery_id", "args.delivery_id")?;
                self.string(args, "stage", "args.stage")?;
                if args.contains_key("evidence") {
                    self.object(args, "evidence", "args.evidence")?;
                }
            }
            MessagesStatus => {
                self.keys(args, &["message_id"], "args")?;
                self.string(args, "message_id", "args.message_id")?;
            }
            RpcLookup | RpcRequest => {
                self.keys(
                    args,
                    &[
                        "target_session_id",
                        "operation",
                        "payload",
                        "deadline_ms",
                        "correlation_id",
                        "parent_id",
                        "lease",
                    ],
                    "args",
                )?;
                self.string(args, "target_session_id", "args.target_session_id")?;
                let operation = self.string(args, "operation", "args.operation")?;
                let payload = args
                    .get("payload")
                    .ok_or_else(|| self.error("args.payload"))?;
                if action == RpcRequest || args.contains_key("deadline_ms") {
                    self.positive(args, "deadline_ms", "args.deadline_ms")?;
                    self.optional_string(args, "correlation_id", "args.correlation_id")?;
                    self.optional_string(args, "parent_id", "args.parent_id")?;
                    if args.contains_key("lease") {
                        let lease = self.object(args, "lease", "args.lease")?;
                        self.keys(lease, &["resource_key", "fencing_token"], "args.lease")?;
                        self.string(lease, "resource_key", "args.lease.resource_key")?;
                        self.positive(lease, "fencing_token", "args.lease.fencing_token")?;
                    }
                } else {
                    if operation != "conversation.ask" {
                        return Err(self.error("args.operation"));
                    }
                    if payload.as_str().is_none_or(|s| s.trim().is_empty()) {
                        return Err(self.error("args.payload"));
                    }
                    for key in ["correlation_id", "parent_id", "lease"] {
                        if args.contains_key(key) {
                            return Err(self.error(match key {
                                "correlation_id" => "args.correlation_id",
                                "parent_id" => "args.parent_id",
                                _ => "args.lease",
                            }));
                        }
                    }
                }
            }
        }
        Ok(())
    }
}

pub(super) fn parse(
    action: Action,
    arguments: &Map<String, Value>,
) -> Result<Input<'_>, InputError> {
    let binding = match action {
        Action::Register => Binding::Unbound,
        Action::List | Action::ListCwd | Action::ListMachine => Binding::Optional,
        _ => Binding::Required,
    };
    let input = envelope(arguments, action.name(), binding, action.requires_key())?;
    Validator.args(action, input.args)?;
    Ok(input)
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Binding {
    Unbound,
    Optional,
    Required,
}

pub(super) fn envelope<'a>(
    arguments: &'a Map<String, Value>,
    action: &str,
    binding: Binding,
    requires_key: bool,
) -> Result<Input<'a>, InputError> {
    let v = Validator;
    v.keys(arguments, &["action", "args", "context"], "arguments")?;
    if arguments.get("action").and_then(Value::as_str) != Some(action) {
        return Err(v.error("action"));
    }
    let args = v.object(arguments, "args", "args")?;
    let context = v.object(arguments, "context", "context")?;
    v.keys(
        context,
        &["scope", "session_id", "incarnation", "idempotency_key"],
        "context",
    )?;
    let scope = v.object(context, "scope", "context.scope")?;
    v.keys(scope, &["workspace", "profile"], "context.scope")?;
    let workspace = v.string(scope, "workspace", "context.scope.workspace")?;
    let profile = v.string(scope, "profile", "context.scope.profile")?;

    if binding == Binding::Unbound {
        if context.contains_key("session_id") {
            return Err(v.error("context.session_id"));
        }
        if context.contains_key("incarnation") {
            return Err(v.error("context.incarnation"));
        }
    }
    let session_id = v.optional_string(context, "session_id", "context.session_id")?;
    let incarnation = v.optional_positive(context, "incarnation", "context.incarnation")?;
    if binding == Binding::Required
        || (binding == Binding::Optional && (session_id.is_some() || incarnation.is_some()))
    {
        if session_id.is_none() {
            return Err(v.error("context.session_id"));
        }
        if incarnation.is_none() {
            return Err(v.error("context.incarnation"));
        }
    }
    let idempotency_key = if requires_key {
        let key = v.string(context, "idempotency_key", "context.idempotency_key")?;
        if key.len() > 256 {
            return Err(v.error("context.idempotency_key"));
        }
        Some(key)
    } else {
        if context.contains_key("idempotency_key") {
            return Err(v.error("context.idempotency_key"));
        }
        None
    };
    Ok(Input {
        args,
        workspace,
        profile,
        session_id,
        incarnation,
        idempotency_key,
    })
}

#[cfg(test)]
#[path = "input.spec.rs"]
mod tests;
