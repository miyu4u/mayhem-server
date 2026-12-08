use mayhem_graphql::graphql_shape;
use sea_orm::entity::prelude::*;

/// deliveries persistence model; timestamps are Unix milliseconds (i64).
#[graphql_shape(delivery_fields)]
#[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
#[sea_orm(table_name = "deliveries")]
pub struct Model {
    /// 전달의 식별자.
    #[gql(output, scalar = Id)]
    #[sea_orm(primary_key, auto_increment = true)]
    pub id: i64,
    /// 생성 시각의 Unix 밀리초.
    #[gql(output, name = created_at, scalar = StringNumber)]
    #[sea_orm(column_name = "_created_at", column_type = "BigInteger")]
    pub _created_at: i64,
    /// 마지막 수정 시각의 Unix 밀리초.
    #[gql(output, name = updated_at, scalar = StringNumber)]
    #[sea_orm(column_name = "_updated_at", column_type = "BigInteger")]
    pub _updated_at: i64,
    /// 전달의 변경 버전.
    #[gql(output, name = version, scalar = StringNumber)]
    #[sea_orm(
        column_name = "_version",
        column_type = "BigInteger",
        default_value = 1,
        extra = "CHECK (_version >= 1)",
    )]
    pub _version: i64,
    /// 전달을 식별하는 키.
    #[gql(output, input)]
    #[sea_orm(column_type = "Text", unique)]
    pub delivery_key: String,
    /// 전달할 메시지의 식별자.
    #[gql(output, input, scalar = Id)]
    #[sea_orm(column_type = "BigInteger", indexed)]
    pub ref_message_id: i64,
    /// 수신 세션의 식별자.
    #[gql(output, input, scalar = Id)]
    #[sea_orm(column_type = "BigInteger", indexed)]
    pub ref_recipient_session_id: i64,
    /// 수신 세션의 세대 번호.
    #[gql(output, input, scalar = StringNumber)]
    #[sea_orm(column_type = "BigInteger")]
    pub recipient_incarnation: i64,
    /// 전달 스트림 (`inbox` 또는 `subscription/<subscription_key>`).
    #[gql(output, input)]
    #[sea_orm(column_type = "Text", indexed)]
    pub stream: String,
    /// 전달 시도 횟수.
    #[gql(output, input, create_optional)]
    #[sea_orm(column_type = "Integer", default_value = 0, extra = "CHECK (attempt >= 0)")]
    pub attempt: i32,
    /// 다음 재시도 시각의 Unix 밀리초.
    #[gql(output, input, scalar = StringNumber, patch = TriState)]
    #[sea_orm(column_type = "BigInteger", nullable, indexed)]
    pub next_retry_at: Option<i64>,
    /// 전달 만료 시각의 Unix 밀리초.
    #[gql(output, input, scalar = StringNumber)]
    #[sea_orm(column_type = "BigInteger", indexed)]
    pub expires_at: i64,
    /// 전달 진행 단계 (`QUEUED`, `DELIVERED`, `CONTEXT_ENQUEUED`, `PROCESSED`, `REPLIED`).
    #[gql(output, input, create_optional)]
    #[sea_orm(column_type = "Text", indexed, default_value = "QUEUED")]
    pub stage: String,
    /// 수신 확인 이력을 담은 추가 전용 JSON 배열 (`stage`, `observed_at`, `incarnation`, `evidence`).
    #[gql(output, input, scalar = Json)]
    #[sea_orm(column_type = "Json")]
    pub receipt_history: Json,
    /// 마지막 수신 확인 시각의 Unix 밀리초.
    #[gql(output, input, scalar = StringNumber, patch = TriState)]
    #[sea_orm(column_type = "BigInteger", nullable)]
    pub last_receipt_at: Option<i64>,
}

#[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
pub enum Relation {
    #[sea_orm(
        belongs_to = "crate::message::entity::Entity",
        from = "Column::RefMessageId",
        to = "crate::message::entity::Column::Id",
        on_update = "NoAction",
        on_delete = "Restrict"
    )]
    Message,
    #[sea_orm(
        belongs_to = "crate::session::entity::Entity",
        from = "Column::RefRecipientSessionId",
        to = "crate::session::entity::Column::Id",
        on_update = "NoAction",
        on_delete = "Restrict"
    )]
    RecipientSession,
}

impl ActiveModelBehavior for ActiveModel {}

impl Related<crate::message::entity::Entity> for Entity {
    fn to() -> RelationDef {
        Relation::Message.def()
    }
}
