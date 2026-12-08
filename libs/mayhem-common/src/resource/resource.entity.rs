use sea_orm::entity::prelude::*;

/// resources persistence model; timestamps are Unix milliseconds (i64).
#[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
#[sea_orm(table_name = "resources")]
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
        extra = "CHECK (_version >= 1)",
    )]
    pub _version: i64,
    /// Resources persist after lease release to preserve fencing counters.
    #[sea_orm(column_type = "BigInteger", indexed, unique_key = "resource_scope")]
    pub ref_workspace_id: i64,
    #[sea_orm(column_type = "Text", unique_key = "resource_scope")]
    pub profile: String,
    #[sea_orm(column_type = "Text", unique_key = "resource_scope")]
    pub resource_key: String,
    #[sea_orm(column_type = "BigInteger", nullable, indexed)]
    pub ref_owner_session_id: Option<i64>,
    #[sea_orm(column_type = "Text", nullable)]
    pub owner_principal: Option<String>,
    #[sea_orm(column_type = "BigInteger", nullable)]
    pub owner_incarnation: Option<i64>,
    #[sea_orm(column_type = "BigInteger", nullable, indexed)]
    pub expires_at: Option<i64>,
    /// Highest token issued for this resource, also after release.
    #[sea_orm(column_type = "BigInteger", default_value = 0, extra = "CHECK (fencing_token >= 0)")]
    pub fencing_token: i64,
    /// Highest token that last modified the protected value.
    #[sea_orm(
        column_type = "BigInteger",
        default_value = 0,
        extra = "CHECK (last_applied_fencing_token >= 0)",
    )]
    pub last_applied_fencing_token: i64,
    #[sea_orm(column_type = "Json", nullable)]
    pub value: Option<Json>,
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
        from = "Column::RefOwnerSessionId",
        to = "crate::session::entity::Column::Id",
        on_update = "NoAction",
        on_delete = "Restrict"
    )]
    OwnerSession,
}

impl ActiveModelBehavior for ActiveModel {}

impl Related<crate::workspace::entity::Entity> for Entity {
    fn to() -> RelationDef {
        Relation::Workspace.def()
    }
}
