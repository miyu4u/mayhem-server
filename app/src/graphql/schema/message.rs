use async_graphql::{InputObject, Json, MaybeUndefined, Result, SimpleObject, StringNumber, ID};
use crate::graphql::crud_resolver::crud_resolver;
use mayhem_common::message;
use sea_orm::Set;
use serde_json::Value;

use super::conversion::{changed, id, json_column, optional, timestamp};

#[derive(InputObject)]
pub struct CreateMessageInput {
    /// 메시지를 식별하는 키.
    pub message_key: String,
    /// 메시지가 속한 작업 공간의 식별자.
    pub ref_workspace_id: ID,
    /// 메시지의 프로필.
    pub profile: String,
    /// 발신 세션의 식별자.
    pub ref_sender_session_id: ID,
    /// 발신 세션의 세대 번호.
    pub sender_incarnation: StringNumber<i64>,
    /// 메시지 전달 방식.
    pub delivery_type: String,
    /// 대상 세션의 식별자.
    pub ref_target_session_id: Option<ID>,
    /// 메시지의 토픽.
    pub topic: Option<String>,
    /// 메시지의 종류.
    pub message_kind: String,
    /// 메시지에 지정된 작업.
    pub operation: String,
    /// 페이로드의 종류.
    pub payload_type: String,
    /// 메시지 페이로드를 담은 JSON.
    pub payload: Json<Value>,
    /// 메시지 접수 시각의 Unix 밀리초.
    pub accepted_at: StringNumber<i64>,
    /// 메시지 만료 시각의 Unix 밀리초.
    pub expires_at: StringNumber<i64>,
    /// 중복 요청을 식별하는 멱등성 키.
    pub idempotency_key: Option<String>,
    /// 요청을 식별하는 키.
    pub request_key: Option<String>,
    /// RPC 요청의 작업.
    pub rpc_operation: Option<String>,
    /// RPC 요청의 상태.
    pub rpc_status: Option<String>,
    /// RPC 요청 기한의 Unix 밀리초.
    pub rpc_deadline_at: Option<StringNumber<i64>>,
    /// 요청을 접수한 인스턴스의 세대 번호.
    pub intake_incarnation: Option<StringNumber<i64>>,
    /// 대상 세션의 세대 번호.
    pub target_incarnation: Option<StringNumber<i64>>,
    /// 연관 요청을 식별하는 키.
    pub correlation_request_key: Option<String>,
    /// 상위 요청을 식별하는 키.
    pub parent_request_key: Option<String>,
    /// 완료 시각의 Unix 밀리초.
    pub completed_at: Option<StringNumber<i64>>,
    /// 요청 점유 상태.
    pub claim_state: Option<String>,
    /// 저장할 결과 JSON. null은 SQL NULL을 뜻한다.
    pub result: MaybeUndefined<Json<Value>>,
    /// true이면 결과를 생략하고 JSON null을 저장한다.
    pub result_json_null: Option<bool>,
    /// 처리 오류 코드.
    pub error_code: Option<String>,
    /// 연결된 리스 리소스의 키.
    pub lease_resource_key: Option<String>,
    /// 연결된 리스의 펜싱 토큰.
    pub lease_fencing_token: Option<StringNumber<i64>>,
}

impl CreateMessageInput {
    pub fn into_model(self) -> Result<message::entity::ActiveModel> {
        let now = timestamp()?;
        Ok(message::entity::ActiveModel {
            _created_at: Set(now), _updated_at: Set(now), message_key: Set(self.message_key),
            ref_workspace_id: Set(id(self.ref_workspace_id)?), profile: Set(self.profile),
            ref_sender_session_id: Set(id(self.ref_sender_session_id)?), sender_incarnation: Set(self.sender_incarnation.0),
            delivery_type: Set(self.delivery_type), ref_target_session_id: Set(self.ref_target_session_id.map(id).transpose()?),
            topic: Set(self.topic), message_kind: Set(self.message_kind), operation: Set(self.operation),
            payload_type: Set(self.payload_type), payload: Set(self.payload.0), accepted_at: Set(self.accepted_at.0),
            expires_at: Set(self.expires_at.0), idempotency_key: Set(self.idempotency_key),
            request_key: Set(self.request_key), rpc_operation: Set(self.rpc_operation), rpc_status: Set(self.rpc_status),
            rpc_deadline_at: Set(self.rpc_deadline_at.map(|v| v.0)), intake_incarnation: Set(self.intake_incarnation.map(|v| v.0)),
            target_incarnation: Set(self.target_incarnation.map(|v| v.0)), correlation_request_key: Set(self.correlation_request_key),
            parent_request_key: Set(self.parent_request_key), completed_at: Set(self.completed_at.map(|v| v.0)),
            claim_state: Set(self.claim_state), result: json_column(self.result, self.result_json_null)?,
            error_code: Set(self.error_code), lease_resource_key: Set(self.lease_resource_key),
            lease_fencing_token: Set(self.lease_fencing_token.map(|v| v.0)), ..Default::default()
        })
    }
}

#[derive(InputObject)]
pub struct UpdateMessageInput {
    /// 메시지를 식별하는 키.
    pub message_key: Option<String>,
    /// 메시지가 속한 작업 공간의 식별자.
    pub ref_workspace_id: Option<ID>,
    /// 메시지의 프로필.
    pub profile: Option<String>,
    /// 발신 세션의 식별자.
    pub ref_sender_session_id: Option<ID>,
    /// 발신 세션의 세대 번호.
    pub sender_incarnation: Option<StringNumber<i64>>,
    /// 메시지 전달 방식.
    pub delivery_type: Option<String>,
    /// 대상 세션의 식별자.
    pub ref_target_session_id: MaybeUndefined<ID>,
    /// 메시지의 토픽.
    pub topic: MaybeUndefined<String>,
    /// 메시지의 종류.
    pub message_kind: Option<String>,
    /// 메시지에 지정된 작업.
    pub operation: Option<String>,
    /// 페이로드의 종류.
    pub payload_type: Option<String>,
    /// 메시지 페이로드를 담은 JSON.
    pub payload: Option<Json<Value>>,
    /// 메시지 접수 시각의 Unix 밀리초.
    pub accepted_at: Option<StringNumber<i64>>,
    /// 메시지 만료 시각의 Unix 밀리초.
    pub expires_at: Option<StringNumber<i64>>,
    /// 중복 요청을 식별하는 멱등성 키.
    pub idempotency_key: MaybeUndefined<String>,
    /// 요청을 식별하는 키.
    pub request_key: MaybeUndefined<String>,
    /// RPC 요청의 작업.
    pub rpc_operation: MaybeUndefined<String>,
    /// RPC 요청의 상태.
    pub rpc_status: MaybeUndefined<String>,
    /// RPC 요청 기한의 Unix 밀리초.
    pub rpc_deadline_at: MaybeUndefined<StringNumber<i64>>,
    /// 요청을 접수한 인스턴스의 세대 번호.
    pub intake_incarnation: MaybeUndefined<StringNumber<i64>>,
    /// 대상 세션의 세대 번호.
    pub target_incarnation: MaybeUndefined<StringNumber<i64>>,
    /// 연관 요청을 식별하는 키.
    pub correlation_request_key: MaybeUndefined<String>,
    /// 상위 요청을 식별하는 키.
    pub parent_request_key: MaybeUndefined<String>,
    /// 완료 시각의 Unix 밀리초.
    pub completed_at: MaybeUndefined<StringNumber<i64>>,
    /// 요청 점유 상태.
    pub claim_state: MaybeUndefined<String>,
    /// 저장할 결과 JSON. 생략하면 유지하고 null은 SQL NULL을 뜻한다.
    pub result: MaybeUndefined<Json<Value>>,
    /// true이면 결과를 생략하고 JSON null을 저장한다.
    pub result_json_null: Option<bool>,
    /// 처리 오류 코드.
    pub error_code: MaybeUndefined<String>,
    /// 연결된 리스 리소스의 키.
    pub lease_resource_key: MaybeUndefined<String>,
    /// 연결된 리스의 펜싱 토큰.
    pub lease_fencing_token: MaybeUndefined<StringNumber<i64>>,
}

impl UpdateMessageInput {
    pub fn into_model(self) -> Result<message::entity::ActiveModel> {
        Ok(message::entity::ActiveModel {
            _updated_at: Set(timestamp()?), message_key: changed(self.message_key, Ok)?,
            ref_workspace_id: changed(self.ref_workspace_id, id)?, profile: changed(self.profile, Ok)?,
            ref_sender_session_id: changed(self.ref_sender_session_id, id)?,
            sender_incarnation: changed(self.sender_incarnation, |v| Ok(v.0))?, delivery_type: changed(self.delivery_type, Ok)?,
            ref_target_session_id: optional(self.ref_target_session_id, id)?, topic: optional(self.topic, Ok)?,
            message_kind: changed(self.message_kind, Ok)?, operation: changed(self.operation, Ok)?,
            payload_type: changed(self.payload_type, Ok)?, payload: changed(self.payload, |v| Ok(v.0))?,
            accepted_at: changed(self.accepted_at, |v| Ok(v.0))?, expires_at: changed(self.expires_at, |v| Ok(v.0))?,
            idempotency_key: optional(self.idempotency_key, Ok)?, request_key: optional(self.request_key, Ok)?,
            rpc_operation: optional(self.rpc_operation, Ok)?, rpc_status: optional(self.rpc_status, Ok)?,
            rpc_deadline_at: optional(self.rpc_deadline_at, |v| Ok(v.0))?, intake_incarnation: optional(self.intake_incarnation, |v| Ok(v.0))?,
            target_incarnation: optional(self.target_incarnation, |v| Ok(v.0))?,
            correlation_request_key: optional(self.correlation_request_key, Ok)?, parent_request_key: optional(self.parent_request_key, Ok)?,
            completed_at: optional(self.completed_at, |v| Ok(v.0))?, claim_state: optional(self.claim_state, Ok)?,
            result: json_column(self.result, self.result_json_null)?, error_code: optional(self.error_code, Ok)?,
            lease_resource_key: optional(self.lease_resource_key, Ok)?, lease_fencing_token: optional(self.lease_fencing_token, |v| Ok(v.0))?,
            ..Default::default()
        })
    }
}

#[derive(Clone, Debug, SimpleObject)]
pub struct Message {
    /// 메시지의 식별자.
    pub id: ID,
    /// 생성 시각의 Unix 밀리초.
    pub created_at: StringNumber<i64>,
    /// 마지막 수정 시각의 Unix 밀리초.
    pub updated_at: StringNumber<i64>,
    /// 메시지의 변경 버전.
    pub version: StringNumber<i64>,
    /// 메시지를 식별하는 키.
    pub message_key: String,
    /// 메시지가 속한 작업 공간의 식별자.
    pub ref_workspace_id: ID,
    /// 메시지의 프로필.
    pub profile: String,
    /// 발신 세션의 식별자.
    pub ref_sender_session_id: ID,
    /// 발신 세션의 세대 번호.
    pub sender_incarnation: StringNumber<i64>,
    /// 메시지 전달 방식.
    pub delivery_type: String,
    /// 대상 세션의 식별자.
    pub ref_target_session_id: Option<ID>,
    /// 메시지의 토픽.
    pub topic: Option<String>,
    /// 메시지의 종류.
    pub message_kind: String,
    /// 메시지에 지정된 작업.
    pub operation: String,
    /// 페이로드의 종류.
    pub payload_type: String,
    /// 메시지 페이로드를 담은 JSON.
    pub payload: Json<Value>,
    /// 메시지 접수 시각의 Unix 밀리초.
    pub accepted_at: StringNumber<i64>,
    /// 메시지 만료 시각의 Unix 밀리초.
    pub expires_at: StringNumber<i64>,
    /// 중복 요청을 식별하는 멱등성 키.
    pub idempotency_key: Option<String>,
    /// 요청을 식별하는 키.
    pub request_key: Option<String>,
    /// RPC 요청의 작업.
    pub rpc_operation: Option<String>,
    /// RPC 요청의 상태.
    pub rpc_status: Option<String>,
    /// RPC 요청 기한의 Unix 밀리초.
    pub rpc_deadline_at: Option<StringNumber<i64>>,
    /// 요청을 접수한 인스턴스의 세대 번호.
    pub intake_incarnation: Option<StringNumber<i64>>,
    /// 대상 세션의 세대 번호.
    pub target_incarnation: Option<StringNumber<i64>>,
    /// 연관 요청을 식별하는 키.
    pub correlation_request_key: Option<String>,
    /// 상위 요청을 식별하는 키.
    pub parent_request_key: Option<String>,
    /// 완료 시각의 Unix 밀리초.
    pub completed_at: Option<StringNumber<i64>>,
    /// 요청 점유 상태.
    pub claim_state: Option<String>,
    /// 저장된 결과 JSON.
    pub result: Option<Json<Value>>,
    /// Whether a result is stored, including a result whose JSON value is null.
    /// JSON null을 포함한 결과가 저장되어 있는지 여부.
    pub result_present: bool,
    /// 처리 오류 코드.
    pub error_code: Option<String>,
    /// 연결된 리스 리소스의 키.
    pub lease_resource_key: Option<String>,
    /// 연결된 리스의 펜싱 토큰.
    pub lease_fencing_token: Option<StringNumber<i64>>,
}

impl From<message::entity::Model> for Message {
    fn from(model: message::entity::Model) -> Self {
        Self {
            id: ID(model.id.to_string()),
            created_at: StringNumber(model._created_at),
            updated_at: StringNumber(model._updated_at),
            version: StringNumber(model._version),
            message_key: model.message_key,
            ref_workspace_id: ID(model.ref_workspace_id.to_string()),
            profile: model.profile,
            ref_sender_session_id: ID(model.ref_sender_session_id.to_string()),
            sender_incarnation: StringNumber(model.sender_incarnation),
            delivery_type: model.delivery_type,
            ref_target_session_id: model.ref_target_session_id.map(|id| ID(id.to_string())),
            topic: model.topic,
            message_kind: model.message_kind,
            operation: model.operation,
            payload_type: model.payload_type,
            payload: Json(model.payload),
            accepted_at: StringNumber(model.accepted_at),
            expires_at: StringNumber(model.expires_at),
            idempotency_key: model.idempotency_key,
            request_key: model.request_key,
            rpc_operation: model.rpc_operation,
            rpc_status: model.rpc_status,
            rpc_deadline_at: model.rpc_deadline_at.map(StringNumber),
            intake_incarnation: model.intake_incarnation.map(StringNumber),
            target_incarnation: model.target_incarnation.map(StringNumber),
            correlation_request_key: model.correlation_request_key,
            parent_request_key: model.parent_request_key,
            completed_at: model.completed_at.map(StringNumber),
            claim_state: model.claim_state,
            result_present: model.result.is_some(),
            result: model.result.map(Json),
            error_code: model.error_code,
            lease_resource_key: model.lease_resource_key,
            lease_fencing_token: model.lease_fencing_token.map(StringNumber),
        }
    }
}

crud_resolver! {
    Message, message::service::MessageService;
    MessageQuery { message, messages }
    MessageMutation {
        create_message(CreateMessageInput),
        update_message(UpdateMessageInput),
        delete_message,
    }
}
