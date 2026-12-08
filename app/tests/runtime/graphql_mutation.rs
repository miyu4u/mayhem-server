use async_graphql::Schema;
use mayhem_migrations::{Migrator, MigratorTrait};
use sea_orm::Database;
use serde_json::{json, Value};

use mayhem_core::graphql::schema::build_schema;

async fn execute<Q, M, S>(schema: &Schema<Q, M, S>, query: &str) -> Value
where
    Q: async_graphql::ObjectType + 'static,
    M: async_graphql::ObjectType + 'static,
    S: async_graphql::SubscriptionType + 'static,
{
    let response = schema.execute(query).await;
    assert!(response.errors.is_empty(), "{:?}", response.errors);
    response.data.into_json().unwrap()
}

#[tokio::test]
async fn mutations_round_trip_all_domains() {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    Migrator::up(&db, None).await.unwrap();
    let schema = build_schema(db);
    let sdl = schema.sdl();
    for forbidden in ["resumeSecretDigest", "semanticDigest", "claimProofDigest"] {
        assert!(!sdl.contains(forbidden));
    }
    for input in [
        "CreateWorkspaceInput", "UpdateWorkspaceInput", "CreateSessionInput", "UpdateSessionInput",
        "CreateMessageInput", "UpdateMessageInput", "CreateDeliveryInput", "UpdateDeliveryInput",
        "CreateSubscriptionInput", "UpdateSubscriptionInput", "CreateResourceInput", "UpdateResourceInput",
    ] {
        assert!(sdl.contains(&format!("input {input} {{")), "{input}");
    }

    let workspace = execute(&schema, r#"mutation {
        createWorkspace(input: {workspaceKey: "w", displayName: "original", cwd: "/tmp"}) {
            id createdAt updatedAt version displayName cwd
        }
    }"#).await;
    assert_eq!(workspace["createWorkspace"]["id"], "1");
    assert_eq!(workspace["createWorkspace"]["version"], "1");
    assert_eq!(workspace["createWorkspace"]["createdAt"], workspace["createWorkspace"]["updatedAt"]);

    execute(&schema, r#"mutation {
        createSession(input: {
            sessionKey: "s", principal: "p", refWorkspaceId: "1", profile: "p",
            hostKind: "OMP", displayName: "session", capabilities: ["send"],
            incarnation: "9007199254740993", status: "ONLINE",
            lastHeartbeatAt: "1", expiresAt: "2"
        }) { id }
    }"#).await;
    execute(&schema, r#"mutation {
        createMessage(input: {
            messageKey: "m", refWorkspaceId: "1", profile: "p", refSenderSessionId: "1",
            senderIncarnation: "1", deliveryType: "DIRECT", refTargetSessionId: "1",
            messageKind: "STANDARD", operation: "send", payloadType: "json",
            payload: {nested: [1, null]}, acceptedAt: "1", expiresAt: "2", resultJsonNull: true
        }) { id resultPresent }
    }"#).await;
    let delivery = execute(&schema, r#"mutation {
        createDelivery(input: {
            deliveryKey: "d", refMessageId: "1", refRecipientSessionId: "1",
            recipientIncarnation: "1", stream: "inbox", expiresAt: "2",
            nextRetryAt: "9007199254740993", receiptHistory: []
        }) { id attempt stage }
    }"#).await;
    assert_eq!(delivery["createDelivery"]["attempt"], 0);
    assert_eq!(delivery["createDelivery"]["stage"], "QUEUED");
    let subscription = execute(&schema, r#"mutation {
        createSubscription(input: {
            subscriptionKey: "sub", refWorkspaceId: "1", refSessionId: "1",
            profile: "p", topic: "t", incarnation: "1", mode: "DURABLE", subscribedAt: "1"
        }) { id cursorDeliveryId active }
    }"#).await;
    assert_eq!(subscription["createSubscription"]["cursorDeliveryId"], "0");
    assert_eq!(subscription["createSubscription"]["active"], true);
    let resource = execute(&schema, r#"mutation {
        createResource(input: {refWorkspaceId: "1", profile: "p", resourceKey: "r", valueJsonNull: true}) {
            id value valuePresent fencingToken
        }
    }"#).await;
    assert_eq!(resource["createResource"]["value"], Value::Null);
    assert_eq!(resource["createResource"]["valuePresent"], true);
    assert_eq!(resource["createResource"]["fencingToken"], "0");

    let read = execute(&schema, r#"{
        workspace(id: "1") { id }
        session(id: "1") { id }
        message(id: "1") { id }
        delivery(id: "1") { id }
        subscription(id: "1") { id }
        resource(id: "1") { id }
        workspaces(limit: 1) { id }
        sessions(limit: 1) { id }
        messages(limit: 1) { id }
        deliveries(limit: 1) { id }
        subscriptions(limit: 1) { id }
        resources(limit: 1) { id }
    }"#).await;
    for field in ["workspace", "session", "message", "delivery", "subscription", "resource"] {
        assert_eq!(read[field]["id"], "1", "{field}");
    }
    for field in ["workspaces", "sessions", "messages", "deliveries", "subscriptions", "resources"] {
        assert_eq!(read[field][0]["id"], "1", "{field}");
    }

    let workspace = execute(&schema, r#"mutation {
        updateWorkspace(id: "1", input: {displayName: null}) { displayName cwd version }
    }"#).await;
    assert_eq!(workspace["updateWorkspace"]["displayName"], Value::Null);
    assert_eq!(workspace["updateWorkspace"]["cwd"], "/tmp");
    assert_eq!(workspace["updateWorkspace"]["version"], "2");
    let updated = execute(&schema, r#"mutation {
        s: updateSession(id: "1", input: {displayName: null, incarnation: "9007199254740993"}) { displayName incarnation version }
        m: updateMessage(id: "1", input: {result: null, topic: "topic"}) { resultPresent topic version }
        d: updateDelivery(id: "1", input: {attempt: 2}) { attempt nextRetryAt version }
        sub: updateSubscription(id: "1", input: {cursorDeliveryId: "1", active: false}) { cursorDeliveryId active version }
        r: updateResource(id: "1", input: {value: null}) { valuePresent version }
    }"#).await;
    assert_eq!(updated["s"]["displayName"], Value::Null);
    assert_eq!(updated["s"]["incarnation"], "9007199254740993");
    assert_eq!(updated["m"]["resultPresent"], false);
    assert_eq!(updated["m"]["topic"], "topic");
    assert_eq!(updated["d"]["attempt"], 2);
    assert_eq!(updated["d"]["nextRetryAt"], "9007199254740993");
    assert_eq!(updated["sub"]["cursorDeliveryId"], "1");
    assert_eq!(updated["sub"]["active"], false);
    assert_eq!(updated["r"]["valuePresent"], false);
    for field in ["s", "m", "d", "sub", "r"] {
        assert_eq!(updated[field]["version"], "2");
    }

    let json_null = execute(&schema, r#"mutation {
        m: updateMessage(id: "1", input: {resultJsonNull: true}) { result resultPresent }
        r: updateResource(id: "1", input: {valueJsonNull: true}) { value valuePresent }
    }"#).await;
    assert_eq!(json_null["m"], json!({"result": null, "resultPresent": true}));
    assert_eq!(json_null["r"], json!({"value": null, "valuePresent": true}));

    let omitted = execute(&schema, r#"mutation {
        m: updateMessage(id: "1", input: {}) { result resultPresent }
        r: updateResource(id: "1", input: {}) { value valuePresent }
        d: updateDelivery(id: "1", input: {nextRetryAt: null}) { nextRetryAt }
    }"#).await;
    assert_eq!(omitted["m"], json!({"result": null, "resultPresent": true}));
    assert_eq!(omitted["r"], json!({"value": null, "valuePresent": true}));
    assert_eq!(omitted["d"], json!({"nextRetryAt": null}));

    let bad_id = schema.execute(r#"mutation { deleteWorkspace(id: "0") }"#).await;
    assert!(!bad_id.errors.is_empty());
    let bad_reference = schema.execute(r#"mutation { updateSession(id: "1", input: {refWorkspaceId: "-1"}) { id } }"#).await;
    assert!(!bad_reference.errors.is_empty());
    let conflicting_json = schema.execute(r#"mutation {
        updateResource(id: "1", input: {value: null, valueJsonNull: true}) { id }
    }"#).await;
    assert!(!conflicting_json.errors.is_empty());
    assert_eq!(conflicting_json.errors[0].message, "JSON null flag cannot be combined with a value");
    let conflicting_result = schema.execute(r#"mutation {
        updateMessage(id: "1", input: {result: null, resultJsonNull: true}) { id }
    }"#).await;
    assert_eq!(conflicting_result.errors[0].message, "JSON null flag cannot be combined with a value");

    let deleted = execute(&schema, r#"mutation {
        d: deleteDelivery(id: "1")
        sub: deleteSubscription(id: "1")
        r: deleteResource(id: "1")
        m: deleteMessage(id: "1")
        s: deleteSession(id: "1")
        w: deleteWorkspace(id: "1")
        missing: deleteWorkspace(id: "1")
    }"#).await;
    for field in ["d", "sub", "r", "m", "s", "w"] {
        assert_eq!(deleted[field], true);
    }
    assert_eq!(deleted["missing"], false);
}
