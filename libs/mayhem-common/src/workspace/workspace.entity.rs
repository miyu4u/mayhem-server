use sea_orm::{entity::prelude::*};

#[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
#[sea_orm(table_name = "workspace")]
pub struct Model {
    #[sea_orm(primary_key, auto_increment = true)]
    pub id: i64,

    #[sea_orm(column_name = "_created_at",column_type = "BigInteger")]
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

    /**
     * Workspace key
     * 워크페이스에 대한 앱 할당 구분자
     */
    #[sea_orm(column_type = "Text", unique)]
    pub workspace_key: String,

    /**
     * Display name
     * 표시 이름
     */
    #[sea_orm(column_type = "Text", nullable)]
    pub display_name: Option<String>,

    /**
     * Machine name
     * 기기 이름
     */
    #[sea_orm(column_type = "Text", nullable)]
    pub machine_name: Option<String>,

    /**
     * Current working directory
     * 현재 작업 디렉토리
     */
    #[sea_orm(column_type = "Text", nullable)]
    pub cwd: Option<String>,
}

#[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
pub enum Relation {
    #[sea_orm(has_many = "crate::session::entity::Entity")]
    Sessions,
    #[sea_orm(has_many = "crate::message::entity::Entity")]
    Messages,
    #[sea_orm(has_many = "crate::subscription::entity::Entity")]
    Subscriptions,
    #[sea_orm(has_many = "crate::resource::entity::Entity")]
    Resources,
}

impl ActiveModelBehavior for ActiveModel {}
