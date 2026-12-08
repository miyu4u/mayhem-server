use sea_orm::entity::prelude::*;

/// messages persistence model; timestamps are Unix milliseconds (i64).
#[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
#[sea_orm(table_name = "messages")]
pub struct Model {
    #[sea_orm(primary_key, auto_increment = true)]
    pub id: i64,
    #[sea_orm(column_name = "_created_at", column_type = "BigInteger")]
    pub _created_at: i64,
    #[sea_orm(column_name = "_updated_at", column_type = "BigInteger")]
    pub _updated_at: i64,
    #[sea_orm(
        column_name = "_version",
        column_type = "BigInteger",
        default_value = 1,
        extra = "CHECK (_version >= 1)"
    )]
    pub _version: i64,
    #[sea_orm(column_type = "Text", unique)]
    pub message_key: String,
    #[sea_orm(column_type = "BigInteger", indexed)]
    pub ref_workspace_id: i64,
    #[sea_orm(column_type = "Text")]
    pub profile: String,
    #[sea_orm(column_type = "BigInteger", indexed, unique_key = "dedup_scope")]
    pub ref_sender_session_id: i64,
    #[sea_orm(column_type = "BigInteger")]
    pub sender_incarnation: i64,
    /// DIRECT or TOPIC.
    #[sea_orm(column_type = "Text")]
    pub delivery_type: String,
    /// Required for DIRECT; absent for TOPIC.
    #[sea_orm(column_type = "BigInteger", nullable, indexed)]
    pub ref_target_session_id: Option<i64>,
    /// Required for TOPIC; absent for DIRECT.
    #[sea_orm(column_type = "Text", nullable, indexed)]
    pub topic: Option<String>,
    /// STANDARD or RPC_REQUEST.
    #[sea_orm(column_type = "Text")]
    pub message_kind: String,
    /// API operation (messages.send, topics.publish, rpc.call, turn.invoke).
    #[sea_orm(column_type = "Text", unique_key = "dedup_scope")]
    pub operation: String,
    #[sea_orm(column_type = "Text")]
    pub payload_type: String,
    #[sea_orm(column_type = "Json")]
    pub payload: Json,
    #[sea_orm(column_type = "BigInteger")]
    pub accepted_at: i64,
    #[sea_orm(column_type = "BigInteger", indexed)]
    pub expires_at: i64,
    /// Null keys allow unlimited non-idempotent requests on SQLite.
    #[sea_orm(column_type = "Text", nullable, unique_key = "dedup_scope")]
    pub idempotency_key: Option<String>,
    #[sea_orm(column_type = "Blob", nullable)]
    pub semantic_digest: Option<Vec<u8>>,
    /// RPC fields are NULL on STANDARD messages.
    #[sea_orm(column_type = "Text", nullable, unique)]
    pub request_key: Option<String>,
    #[sea_orm(column_type = "Text", nullable)]
    pub rpc_operation: Option<String>,
    /// Original RPC entry point (`mayhem.ask` or `rpc.request`); NULL if unknown or not RPC.
    #[sea_orm(column_type = "Text", nullable)]
    pub rpc_intake_source: Option<String>,
    #[sea_orm(column_type = "Text", nullable, indexed)]
    pub rpc_status: Option<String>,
    #[sea_orm(column_type = "BigInteger", nullable)]
    pub rpc_cancel_requested_at: Option<i64>,
    #[sea_orm(column_type = "BigInteger", nullable, indexed)]
    pub rpc_deadline_at: Option<i64>,
    #[sea_orm(column_type = "BigInteger", nullable)]
    pub intake_incarnation: Option<i64>,
    #[sea_orm(column_type = "BigInteger", nullable)]
    pub target_incarnation: Option<i64>,
    #[sea_orm(column_type = "Text", nullable, indexed)]
    pub correlation_request_key: Option<String>,
    #[sea_orm(column_type = "Text", nullable, indexed)]
    pub parent_request_key: Option<String>,
    #[sea_orm(column_type = "BigInteger", nullable)]
    pub completed_at: Option<i64>,
    #[sea_orm(column_type = "Text", nullable)]
    pub claim_state: Option<String>,
    #[sea_orm(column_type = "Blob", nullable)]
    pub claim_proof_digest: Option<Vec<u8>>,
    /// SQL NULL is no result; JSON null is a valid successful result.
    #[sea_orm(column_type = "Json", nullable)]
    pub result: Option<Json>,
    #[sea_orm(column_type = "Text", nullable)]
    pub error_code: Option<String>,
    /// Snapshot of an optional lease proof at acceptance time.
    #[sea_orm(column_type = "Text", nullable)]
    pub lease_resource_key: Option<String>,
    #[sea_orm(column_type = "BigInteger", nullable)]
    pub lease_fencing_token: Option<i64>,
}

#[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
pub enum Relation {
    #[sea_orm(
        belongs_to = "crate::workspace::entity::Entity",
        from = "Column::RefWorkspaceId",
        to = "crate::workspace::entity::Column::Id",
        on_update = "NoAction",
        on_delete = "Restrict"
    )]
    Workspace,
    #[sea_orm(
        belongs_to = "crate::session::entity::Entity",
        from = "Column::RefSenderSessionId",
        to = "crate::session::entity::Column::Id",
        on_update = "NoAction",
        on_delete = "Restrict"
    )]
    SenderSession,
    #[sea_orm(
        belongs_to = "crate::session::entity::Entity",
        from = "Column::RefTargetSessionId",
        to = "crate::session::entity::Column::Id",
        on_update = "NoAction",
        on_delete = "Restrict"
    )]
    TargetSession,
}

impl ActiveModelBehavior for ActiveModel {}

impl Related<crate::workspace::entity::Entity> for Entity {
    fn to() -> RelationDef {
        Relation::Workspace.def()
    }
}
