use super::{build_schema, Delivery, DomainObject, Message, Resource, Session, Subscription, Workspace};
use async_graphql::{EmptyMutation, EmptySubscription, Object, Schema};
use mayhem_common::{delivery, message, resource, session, subscription, workspace};
use serde_json::{json, Value};

const LARGE: i64 = 9_007_199_254_740_993;

struct Query;

#[Object]
impl Query {
    async fn workspace(&self) -> Workspace {
        workspace::entity::Model {
            id: LARGE,
            _created_at: LARGE,
            _updated_at: -LARGE,
            _version: LARGE,
            workspace_key: "workspace".into(),
            display_name: Some("Workspace".into()),
            machine_name: None,
            cwd: Some("/tmp".into()),
        }.into()
    }

    async fn session(&self) -> Session {
        session::entity::Model {
            id: LARGE,
            _created_at: LARGE,
            _updated_at: LARGE,
            _version: 1,
            session_key: "session".into(),
            principal: "principal".into(),
            ref_workspace_id: LARGE,
            profile: "profile".into(),
            host_kind: "OMP".into(),
            display_name: None,
            machine_name: None,
            cwd: None,
            capabilities: json!(["send", {"nested": true}]),
            incarnation: LARGE,
            status: "ONLINE".into(),
            host_status: None,
            last_heartbeat_at: LARGE,
            expires_at: LARGE,
            resume_secret_digest: Some(vec![1, 2]),
            reconnect_until: Some(LARGE),
            introduction: None,
            introduction_updated_at: None,
        }.into()
    }

    async fn messages(&self) -> Vec<Message> {
        let model = message::entity::Model {
            id: LARGE,
            _created_at: LARGE,
            _updated_at: LARGE,
            _version: 1,
            message_key: "message".into(),
            ref_workspace_id: LARGE,
            profile: "profile".into(),
            ref_sender_session_id: LARGE,
            sender_incarnation: LARGE,
            delivery_type: "DIRECT".into(),
            ref_target_session_id: Some(LARGE),
            topic: None,
            message_kind: "RPC_REQUEST".into(),
            operation: "rpc.call".into(),
            payload_type: "json".into(),
            payload: json!({"nested": [1, null, {"ok": true}]}),
            accepted_at: LARGE,
            expires_at: LARGE,
            idempotency_key: Some("idempotency".into()),
            semantic_digest: Some(vec![3, 4]),
            request_key: Some("request".into()),
            rpc_operation: Some("operation".into()),
            rpc_intake_source: None,
            rpc_cancel_requested_at: None,
            rpc_status: Some("COMPLETED".into()),
            rpc_deadline_at: Some(LARGE),
            intake_incarnation: Some(LARGE),
            target_incarnation: Some(LARGE),
            correlation_request_key: Some("correlation".into()),
            parent_request_key: Some("parent".into()),
            completed_at: Some(LARGE),
            claim_state: Some("CLAIMED".into()),
            claim_proof_digest: Some(vec![5, 6]),
            result: None,
            error_code: None,
            lease_resource_key: Some("resource".into()),
            lease_fencing_token: Some(LARGE),
        };
        let mut json_null = model.clone();
        json_null.result = Some(Value::Null);
        let mut json_object = model.clone();
        json_object.result = Some(json!({"answer": [true, null, 42]}));
        vec![model.into(), json_null.into(), json_object.into()]
    }

    async fn delivery(&self) -> Delivery {
        delivery::entity::Model {
            id: LARGE,
            _created_at: LARGE,
            _updated_at: LARGE,
            _version: 1,
            delivery_key: "delivery".into(),
            ref_message_id: LARGE,
            ref_recipient_session_id: LARGE,
            recipient_incarnation: LARGE,
            stream: "inbox".into(),
            attempt: 3,
            next_retry_at: Some(LARGE),
            expires_at: LARGE,
            stage: "DELIVERED".into(),
            receipt_history: json!([{"stage": "DELIVERED", "evidence": null}]),
            last_receipt_at: Some(LARGE),
        }.into()
    }

    async fn subscription(&self) -> Subscription {
        subscription::entity::Model {
            id: LARGE,
            _created_at: LARGE,
            _updated_at: LARGE,
            _version: 1,
            subscription_key: "subscription".into(),
            ref_workspace_id: LARGE,
            ref_session_id: LARGE,
            profile: "profile".into(),
            topic: "topic".into(),
            incarnation: LARGE,
            mode: "DURABLE".into(),
            cursor_delivery_id: LARGE,
            subscribed_at: LARGE,
            active: true,
        }.into()
    }

    async fn resources(&self) -> Vec<Resource> {
        let model = resource::entity::Model {
            id: LARGE,
            _created_at: LARGE,
            _updated_at: LARGE,
            _version: 1,
            ref_workspace_id: LARGE,
            profile: "profile".into(),
            resource_key: "resource".into(),
            ref_owner_session_id: Some(LARGE),
            owner_principal: Some("principal".into()),
            owner_incarnation: Some(LARGE),
            expires_at: Some(LARGE),
            fencing_token: LARGE,
            last_applied_fencing_token: LARGE,
            value: None,
        };
        let mut json_null = model.clone();
        json_null.value = Some(Value::Null);
        let mut json_array = model.clone();
        json_array.value = Some(json!([false, {"value": "ok"}]));
        vec![model.into(), json_null.into(), json_array.into()]
    }
}

#[tokio::test]
async fn exposes_converted_fields_without_digests() {
    let schema = Schema::new(Query, EmptyMutation, EmptySubscription);
    let sdl = schema.sdl();
    for forbidden in ["resumeSecretDigest", "semanticDigest", "claimProofDigest"] {
        assert!(!sdl.contains(forbidden), "digest exposed: {forbidden}");
    }
    for field in [
        "id: ID!", "createdAt: StringNumber!", "refWorkspaceId: ID!",
        "refTargetSessionId: ID", "cursorDeliveryId: ID!",
        "leaseFencingToken: StringNumber", "resultPresent: Boolean!",
        "valuePresent: Boolean!",
    ] {
        assert!(sdl.contains(field), "missing schema field: {field}");
    }

    let response = schema.execute(r#"{
        workspace { id createdAt updatedAt version workspaceKey displayName machineName cwd }
        session { id createdAt updatedAt version sessionKey principal refWorkspaceId profile
            hostKind displayName capabilities incarnation status hostStatus lastHeartbeatAt
            expiresAt reconnectUntil }
        messages { id createdAt updatedAt version messageKey refWorkspaceId profile
            refSenderSessionId senderIncarnation deliveryType refTargetSessionId topic
            messageKind operation payloadType payload acceptedAt expiresAt idempotencyKey
            requestKey rpcOperation rpcStatus rpcDeadlineAt intakeIncarnation targetIncarnation
            correlationRequestKey parentRequestKey completedAt claimState result resultPresent
            errorCode leaseResourceKey leaseFencingToken }
        delivery { id createdAt updatedAt version deliveryKey refMessageId refRecipientSessionId
            recipientIncarnation stream attempt nextRetryAt expiresAt stage receiptHistory
            lastReceiptAt }
        subscription { id createdAt updatedAt version subscriptionKey refWorkspaceId refSessionId
            profile topic incarnation mode cursorDeliveryId subscribedAt active }
        resources { id createdAt updatedAt version refWorkspaceId profile resourceKey
            refOwnerSessionId ownerPrincipal ownerIncarnation expiresAt fencingToken
            lastAppliedFencingToken value valuePresent }
    }"#).await;
    assert!(response.errors.is_empty(), "{:?}", response.errors);
    let data = response.data.into_json().unwrap();
    assert_eq!(data["workspace"]["id"], json!("9007199254740993"));
    assert_eq!(data["workspace"]["createdAt"], json!("9007199254740993"));
    assert_eq!(data["workspace"]["updatedAt"], json!("-9007199254740993"));
    assert_eq!(data["workspace"]["version"], json!("9007199254740993"));
    assert_eq!(data["workspace"]["machineName"], Value::Null);
    assert_eq!(data["session"]["refWorkspaceId"], json!("9007199254740993"));
    assert_eq!(data["session"]["reconnectUntil"], json!("9007199254740993"));
    assert_eq!(data["session"]["capabilities"], json!(["send", {"nested": true}]));
    assert_eq!(data["messages"][0]["refTargetSessionId"], json!("9007199254740993"));
    assert_eq!(data["messages"][0]["payload"], json!({"nested": [1, null, {"ok": true}]}));
    assert_eq!(data["messages"][0]["leaseFencingToken"], json!("9007199254740993"));
    assert_eq!(data["delivery"]["attempt"], json!(3));
    assert_eq!(data["delivery"]["receiptHistory"], json!([{"stage": "DELIVERED", "evidence": null}]));
    assert_eq!(data["subscription"]["cursorDeliveryId"], json!("9007199254740993"));
    assert_eq!(data["subscription"]["active"], json!(true));
    assert_eq!(data["resources"][0]["fencingToken"], json!("9007199254740993"));

    for (collection, field, present) in [
        ("messages", "result", "resultPresent"),
        ("resources", "value", "valuePresent"),
    ] {
        assert_eq!(data[collection][0][field], Value::Null);
        assert_eq!(data[collection][0][present], json!(false));
        assert_eq!(data[collection][1][field], Value::Null);
        assert_eq!(data[collection][1][present], json!(true));
        assert_eq!(data[collection][2][present], json!(true));
    }
    assert_eq!(data["messages"][2]["result"], json!({"answer": [true, null, 42]}));
    assert_eq!(data["resources"][2]["value"], json!([false, {"value": "ok"}]));
}

#[tokio::test]
async fn introspection_exposes_documented_domain_interface_and_fields() {
    // Introspection does not execute database operations.
    let schema = build_schema(sea_orm::DatabaseConnection::default());
    let response = schema.execute(r#"{
        __schema {
            types {
                name kind
                fields { name description type { kind name ofType { kind name } } }
                inputFields { name description }
                interfaces { name }
                possibleTypes { name }
            }
        }
    }"#).await;
    assert!(response.errors.is_empty(), "{:?}", response.errors);
    let data = response.data.into_json().unwrap();
    let types = data["__schema"]["types"].as_array().unwrap();
    let lookup = |name: &str| types.iter().find(|ty| ty["name"] == name)
        .unwrap_or_else(|| panic!("missing GraphQL type {name}"));

    let objects = ["Workspace", "Session", "Message", "Delivery", "Subscription", "Resource"];
    let interface = lookup("DomainObject");
    assert_eq!(interface["kind"], "INTERFACE");
    let mut possible_types: Vec<&str> = interface["possibleTypes"].as_array().unwrap()
        .iter().map(|ty| ty["name"].as_str().unwrap()).collect();
    possible_types.sort_unstable();
    let mut expected_types = objects.to_vec();
    expected_types.sort_unstable();
    assert_eq!(possible_types, expected_types);

    let assert_descriptions = |name: &str, fields: &Value| {
        let fields = fields.as_array().unwrap_or_else(|| panic!("missing fields for {name}"));
        assert!(!fields.is_empty(), "no fields for {name}");
        for field in fields {
            let description = field["description"].as_str()
                .unwrap_or_else(|| panic!("missing description for {name}.{}", field["name"]));
            assert!(description.chars().any(|c| ('가'..='힣').contains(&c)),
                "missing Korean description for {name}.{}", field["name"]);
        }
    };

    let assert_metadata = |name: &str, fields: &Value| {
        let fields = fields.as_array().unwrap();
        for (field_name, scalar) in [
            ("id", "ID"), ("createdAt", "StringNumber"),
            ("updatedAt", "StringNumber"), ("version", "StringNumber"),
        ] {
            let field = fields.iter().find(|field| field["name"] == field_name)
                .unwrap_or_else(|| panic!("missing {name}.{field_name}"));
            assert_eq!(field["type"]["kind"], "NON_NULL", "{name}.{field_name}");
            assert_eq!(field["type"]["ofType"]["kind"], "SCALAR", "{name}.{field_name}");
            assert_eq!(field["type"]["ofType"]["name"], scalar, "{name}.{field_name}");
        }
    };
    assert_descriptions("DomainObject", &interface["fields"]);
    assert_metadata("DomainObject", &interface["fields"]);
    for name in objects {
        let object = lookup(name);
        assert_eq!(object["kind"], "OBJECT");
        assert!(object["interfaces"].as_array().unwrap().iter().any(|interface| interface["name"] == "DomainObject"),
            "{name} does not implement DomainObject");
        assert_descriptions(name, &object["fields"]);
        assert_metadata(name, &object["fields"]);
        for prefix in ["Create", "Update"] {
            let input_name = format!("{prefix}{name}Input");
            let input = lookup(&input_name);
            assert_eq!(input["kind"], "INPUT_OBJECT");
            assert_descriptions(&input_name, &input["inputFields"]);
        }
    }
}

#[tokio::test]
async fn interface_fragment_resolves_metadata_on_a_domain_object() {
    let schema = Schema::build(Query, EmptyMutation, EmptySubscription)
        .register_output_type::<DomainObject>()
        .finish();
    let response = schema.execute(r#"{
        workspace { ... on DomainObject { id createdAt updatedAt version } }
    }"#).await;
    assert!(response.errors.is_empty(), "{:?}", response.errors);
    let data = response.data.into_json().unwrap();
    assert_eq!(data["workspace"], json!({
        "id": "9007199254740993",
        "createdAt": "9007199254740993",
        "updatedAt": "-9007199254740993",
        "version": "9007199254740993"
    }));
}
