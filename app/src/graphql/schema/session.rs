use async_graphql::{InputObject, Json, MaybeUndefined, Result, SimpleObject, StringNumber, ID};
use crate::graphql::crud_resolver::crud_resolver;
use mayhem_common::session;
use sea_orm::Set;
use serde_json::Value;

use super::conversion::{changed, id, optional, timestamp};

#[derive(InputObject)]
pub struct CreateSessionInput {
    /// 세션을 식별하는 키.
    pub session_key: String,
    /// 세션 주체.
    pub principal: String,
    /// 세션이 속한 작업 공간의 식별자.
    pub ref_workspace_id: ID,
    /// 세션의 프로필.
    pub profile: String,
    /// 세션 호스트의 종류.
    pub host_kind: String,
    /// 표시할 세션 이름.
    pub display_name: Option<String>,
    /// 세션이 제공하는 기능을 담은 JSON.
    pub capabilities: Json<Value>,
    /// 세션 인스턴스를 구분하는 세대 번호.
    pub incarnation: StringNumber<i64>,
    /// 세션의 상태.
    pub status: String,
    /// 호스트의 상태.
    pub host_status: Option<String>,
    /// 마지막 하트비트 시각의 Unix 밀리초.
    pub last_heartbeat_at: StringNumber<i64>,
    /// 세션 만료 시각의 Unix 밀리초.
    pub expires_at: StringNumber<i64>,
    /// 재연결 허용 기한의 Unix 밀리초.
    pub reconnect_until: Option<StringNumber<i64>>,
}

impl CreateSessionInput {
    pub fn into_model(self) -> Result<session::entity::ActiveModel> {
        let now = timestamp()?;
        Ok(session::entity::ActiveModel {
            _created_at: Set(now), _updated_at: Set(now), session_key: Set(self.session_key),
            principal: Set(self.principal), ref_workspace_id: Set(id(self.ref_workspace_id)?),
            profile: Set(self.profile), host_kind: Set(self.host_kind), display_name: Set(self.display_name),
            capabilities: Set(self.capabilities.0), incarnation: Set(self.incarnation.0),
            status: Set(self.status), host_status: Set(self.host_status),
            last_heartbeat_at: Set(self.last_heartbeat_at.0), expires_at: Set(self.expires_at.0),
            reconnect_until: Set(self.reconnect_until.map(|v| v.0)), ..Default::default()
        })
    }
}

#[derive(InputObject)]
pub struct UpdateSessionInput {
    /// 세션을 식별하는 키.
    pub session_key: Option<String>,
    /// 세션 주체.
    pub principal: Option<String>,
    /// 세션이 속한 작업 공간의 식별자.
    pub ref_workspace_id: Option<ID>,
    /// 세션의 프로필.
    pub profile: Option<String>,
    /// 세션 호스트의 종류.
    pub host_kind: Option<String>,
    /// 표시할 세션 이름.
    pub display_name: MaybeUndefined<String>,
    /// 세션이 제공하는 기능을 담은 JSON.
    pub capabilities: Option<Json<Value>>,
    /// 세션 인스턴스를 구분하는 세대 번호.
    pub incarnation: Option<StringNumber<i64>>,
    /// 세션의 상태.
    pub status: Option<String>,
    /// 호스트의 상태.
    pub host_status: MaybeUndefined<String>,
    /// 마지막 하트비트 시각의 Unix 밀리초.
    pub last_heartbeat_at: Option<StringNumber<i64>>,
    /// 세션 만료 시각의 Unix 밀리초.
    pub expires_at: Option<StringNumber<i64>>,
    /// 재연결 허용 기한의 Unix 밀리초.
    pub reconnect_until: MaybeUndefined<StringNumber<i64>>,
}

impl UpdateSessionInput {
    pub fn into_model(self) -> Result<session::entity::ActiveModel> {
        Ok(session::entity::ActiveModel {
            _updated_at: Set(timestamp()?), session_key: changed(self.session_key, Ok)?,
            principal: changed(self.principal, Ok)?, ref_workspace_id: changed(self.ref_workspace_id, id)?,
            profile: changed(self.profile, Ok)?, host_kind: changed(self.host_kind, Ok)?,
            display_name: optional(self.display_name, Ok)?, capabilities: changed(self.capabilities, |v| Ok(v.0))?,
            incarnation: changed(self.incarnation, |v| Ok(v.0))?, status: changed(self.status, Ok)?,
            host_status: optional(self.host_status, Ok)?, last_heartbeat_at: changed(self.last_heartbeat_at, |v| Ok(v.0))?,
            expires_at: changed(self.expires_at, |v| Ok(v.0))?, reconnect_until: optional(self.reconnect_until, |v| Ok(v.0))?,
            ..Default::default()
        })
    }
}

#[derive(Clone, Debug, SimpleObject)]
pub struct Session {
    /// 세션의 식별자.
    pub id: ID,
    /// 생성 시각의 Unix 밀리초.
    pub created_at: StringNumber<i64>,
    /// 마지막 수정 시각의 Unix 밀리초.
    pub updated_at: StringNumber<i64>,
    /// 세션의 변경 버전.
    pub version: StringNumber<i64>,
    /// 세션을 식별하는 키.
    pub session_key: String,
    /// 세션 주체.
    pub principal: String,
    /// 세션이 속한 작업 공간의 식별자.
    pub ref_workspace_id: ID,
    /// 세션의 프로필.
    pub profile: String,
    /// 세션 호스트의 종류.
    pub host_kind: String,
    /// 표시할 세션 이름.
    pub display_name: Option<String>,
    /// 세션이 제공하는 기능을 담은 JSON.
    pub capabilities: Json<Value>,
    /// 세션 인스턴스를 구분하는 세대 번호.
    pub incarnation: StringNumber<i64>,
    /// 세션의 상태.
    pub status: String,
    /// 호스트의 상태.
    pub host_status: Option<String>,
    /// 마지막 하트비트 시각의 Unix 밀리초.
    pub last_heartbeat_at: StringNumber<i64>,
    /// 세션 만료 시각의 Unix 밀리초.
    pub expires_at: StringNumber<i64>,
    /// 재연결 허용 기한의 Unix 밀리초.
    pub reconnect_until: Option<StringNumber<i64>>,
}

impl From<session::entity::Model> for Session {
    fn from(model: session::entity::Model) -> Self {
        Self {
            id: ID(model.id.to_string()),
            created_at: StringNumber(model._created_at),
            updated_at: StringNumber(model._updated_at),
            version: StringNumber(model._version),
            session_key: model.session_key,
            principal: model.principal,
            ref_workspace_id: ID(model.ref_workspace_id.to_string()),
            profile: model.profile,
            host_kind: model.host_kind,
            display_name: model.display_name,
            capabilities: Json(model.capabilities),
            incarnation: StringNumber(model.incarnation),
            status: model.status,
            host_status: model.host_status,
            last_heartbeat_at: StringNumber(model.last_heartbeat_at),
            expires_at: StringNumber(model.expires_at),
            reconnect_until: model.reconnect_until.map(StringNumber),
        }
    }
}

crud_resolver! {
    Session, session::service::SessionService;
    SessionQuery { session, sessions }
    SessionMutation {
        create_session(CreateSessionInput),
        update_session(UpdateSessionInput),
        delete_session,
    }
}
