use async_graphql::{InputObject, Json, MaybeUndefined, Result, SimpleObject, StringNumber, ID};
use crate::graphql::crud_resolver::crud_resolver;
use mayhem_common::resource;
use sea_orm::Set;
use serde_json::Value;

use super::conversion::{changed, id, json_column, optional, timestamp};

#[derive(InputObject)]
pub struct CreateResourceInput {
    /// 리소스가 속한 작업 공간의 식별자.
    pub ref_workspace_id: ID,
    /// 리소스의 프로필.
    pub profile: String,
    /// 리소스를 식별하는 키.
    pub resource_key: String,
    /// 소유 세션의 식별자.
    pub ref_owner_session_id: Option<ID>,
    /// 리소스 소유 주체.
    pub owner_principal: Option<String>,
    /// 소유 세션의 세대 번호.
    pub owner_incarnation: Option<StringNumber<i64>>,
    /// 소유권 만료 시각의 Unix 밀리초.
    pub expires_at: Option<StringNumber<i64>>,
    /// 리소스 소유권의 펜싱 토큰.
    pub fencing_token: Option<StringNumber<i64>>,
    /// 마지막으로 적용된 펜싱 토큰.
    pub last_applied_fencing_token: Option<StringNumber<i64>>,
    /// 저장할 JSON 값. null은 SQL NULL을 뜻한다.
    pub value: MaybeUndefined<Json<Value>>,
    /// true이면 값을 생략하고 JSON null을 저장한다.
    pub value_json_null: Option<bool>,
}

impl CreateResourceInput {
    pub fn into_model(self) -> Result<resource::entity::ActiveModel> {
        let now = timestamp()?;
        Ok(resource::entity::ActiveModel {
            _created_at: Set(now), _updated_at: Set(now), ref_workspace_id: Set(id(self.ref_workspace_id)?),
            profile: Set(self.profile), resource_key: Set(self.resource_key),
            ref_owner_session_id: Set(self.ref_owner_session_id.map(id).transpose()?),
            owner_principal: Set(self.owner_principal), owner_incarnation: Set(self.owner_incarnation.map(|v| v.0)),
            expires_at: Set(self.expires_at.map(|v| v.0)), fencing_token: changed(self.fencing_token, |v| Ok(v.0))?,
            last_applied_fencing_token: changed(self.last_applied_fencing_token, |v| Ok(v.0))?,
            value: json_column(self.value, self.value_json_null)?, ..Default::default()
        })
    }
}

#[derive(InputObject)]
pub struct UpdateResourceInput {
    /// 리소스가 속한 작업 공간의 식별자.
    pub ref_workspace_id: Option<ID>,
    /// 리소스의 프로필.
    pub profile: Option<String>,
    /// 리소스를 식별하는 키.
    pub resource_key: Option<String>,
    /// 소유 세션의 식별자.
    pub ref_owner_session_id: MaybeUndefined<ID>,
    /// 리소스 소유 주체.
    pub owner_principal: MaybeUndefined<String>,
    /// 소유 세션의 세대 번호.
    pub owner_incarnation: MaybeUndefined<StringNumber<i64>>,
    /// 소유권 만료 시각의 Unix 밀리초.
    pub expires_at: MaybeUndefined<StringNumber<i64>>,
    /// 리소스 소유권의 펜싱 토큰.
    pub fencing_token: Option<StringNumber<i64>>,
    /// 마지막으로 적용된 펜싱 토큰.
    pub last_applied_fencing_token: Option<StringNumber<i64>>,
    /// 저장할 JSON 값. 생략하면 유지하고 null은 SQL NULL을 뜻한다.
    pub value: MaybeUndefined<Json<Value>>,
    /// true이면 값을 생략하고 JSON null을 저장한다.
    pub value_json_null: Option<bool>,
}

impl UpdateResourceInput {
    pub fn into_model(self) -> Result<resource::entity::ActiveModel> {
        Ok(resource::entity::ActiveModel {
            _updated_at: Set(timestamp()?), ref_workspace_id: changed(self.ref_workspace_id, id)?,
            profile: changed(self.profile, Ok)?, resource_key: changed(self.resource_key, Ok)?,
            ref_owner_session_id: optional(self.ref_owner_session_id, id)?, owner_principal: optional(self.owner_principal, Ok)?,
            owner_incarnation: optional(self.owner_incarnation, |v| Ok(v.0))?, expires_at: optional(self.expires_at, |v| Ok(v.0))?,
            fencing_token: changed(self.fencing_token, |v| Ok(v.0))?,
            last_applied_fencing_token: changed(self.last_applied_fencing_token, |v| Ok(v.0))?,
            value: json_column(self.value, self.value_json_null)?, ..Default::default()
        })
    }
}

#[derive(Clone, Debug, SimpleObject)]
pub struct Resource {
    /// 리소스의 식별자.
    pub id: ID,
    /// 생성 시각의 Unix 밀리초.
    pub created_at: StringNumber<i64>,
    /// 마지막 수정 시각의 Unix 밀리초.
    pub updated_at: StringNumber<i64>,
    /// 리소스의 변경 버전.
    pub version: StringNumber<i64>,
    /// 리소스가 속한 작업 공간의 식별자.
    pub ref_workspace_id: ID,
    /// 리소스의 프로필.
    pub profile: String,
    /// 리소스를 식별하는 키.
    pub resource_key: String,
    /// 소유 세션의 식별자.
    pub ref_owner_session_id: Option<ID>,
    /// 리소스 소유 주체.
    pub owner_principal: Option<String>,
    /// 소유 세션의 세대 번호.
    pub owner_incarnation: Option<StringNumber<i64>>,
    /// 소유권 만료 시각의 Unix 밀리초.
    pub expires_at: Option<StringNumber<i64>>,
    /// 리소스 소유권의 펜싱 토큰.
    pub fencing_token: StringNumber<i64>,
    /// 마지막으로 적용된 펜싱 토큰.
    pub last_applied_fencing_token: StringNumber<i64>,
    /// 저장된 JSON 값.
    pub value: Option<Json<Value>>,
    /// Whether a value is stored, including a value whose JSON value is null.
    /// JSON null을 포함한 값이 저장되어 있는지 여부.
    pub value_present: bool,
}

impl From<resource::entity::Model> for Resource {
    fn from(model: resource::entity::Model) -> Self {
        Self {
            id: ID(model.id.to_string()),
            created_at: StringNumber(model._created_at),
            updated_at: StringNumber(model._updated_at),
            version: StringNumber(model._version),
            ref_workspace_id: ID(model.ref_workspace_id.to_string()),
            profile: model.profile,
            resource_key: model.resource_key,
            ref_owner_session_id: model.ref_owner_session_id.map(|id| ID(id.to_string())),
            owner_principal: model.owner_principal,
            owner_incarnation: model.owner_incarnation.map(StringNumber),
            expires_at: model.expires_at.map(StringNumber),
            fencing_token: StringNumber(model.fencing_token),
            last_applied_fencing_token: StringNumber(model.last_applied_fencing_token),
            value_present: model.value.is_some(),
            value: model.value.map(Json),
        }
    }
}

crud_resolver! {
    Resource, resource::service::ResourceService;
    ResourceQuery { resource, resources }
    ResourceMutation {
        create_resource(CreateResourceInput),
        update_resource(UpdateResourceInput),
        delete_resource,
    }
}
