use sea_orm::entity::prelude::*;

/// sessions persistence model; timestamps are Unix milliseconds (i64).
#[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
#[sea_orm(table_name = "sessions")]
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
    pub session_key: String,
    #[sea_orm(column_type = "Text", indexed)]
    pub principal: String,
    #[sea_orm(column_type = "BigInteger", indexed)]
    pub ref_workspace_id: i64,
    #[sea_orm(column_type = "Text")]
    pub profile: String,
    /// PI, OMP, HERMES, or a future adapter kind.
    #[sea_orm(column_type = "Text", indexed)]
    pub host_kind: String,
    #[sea_orm(column_type = "Text", nullable)]
    pub display_name: Option<String>,
    /// Host capability names, stored as a JSON array.
    #[sea_orm(column_type = "Json")]
    pub capabilities: Json,
    #[sea_orm(column_type = "BigInteger")]
    pub incarnation: i64,
    /// ONLINE, STALE, or ENDED.
    #[sea_orm(column_type = "Text", indexed)]
    pub status: String,
    #[sea_orm(column_type = "Text", nullable)]
    pub host_status: Option<String>,
    #[sea_orm(column_type = "BigInteger")]
    pub last_heartbeat_at: i64,
    #[sea_orm(column_type = "BigInteger", indexed)]
    pub expires_at: i64,
    /// Persist only a digest, never the resume secret itself.
    #[sea_orm(column_type = "Blob", nullable)]
    pub resume_secret_digest: Option<Vec<u8>>,
    #[sea_orm(column_type = "BigInteger", nullable, indexed)]
    pub reconnect_until: Option<i64>,
    #[sea_orm(column_type = "Text", nullable)]
    pub introduction: Option<String>,
    #[sea_orm(column_type = "BigInteger", nullable)]
    pub introduction_updated_at: Option<i64>,
    /// Operator-supplied display label at registration; not a machine identifier.
    #[sea_orm(column_type = "Text", nullable)]
    pub machine_name: Option<String>,
    #[sea_orm(column_type = "Text", nullable)]
    pub cwd: Option<String>,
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
}

impl ActiveModelBehavior for ActiveModel {}

impl Related<crate::workspace::entity::Entity> for Entity {
    fn to() -> RelationDef {
        Relation::Workspace.def()
    }
}
