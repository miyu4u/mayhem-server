use async_graphql::{InputObject, Result, SimpleObject, StringNumber, ID};
use crate::graphql::crud_resolver::crud_resolver;
use mayhem_common::subscription;
use sea_orm::Set;

use super::conversion::{changed, id, timestamp};

#[derive(InputObject)]
pub struct CreateSubscriptionInput {
    /// 구독을 식별하는 키.
    pub subscription_key: String,
    /// 구독이 속한 작업 공간의 식별자.
    pub ref_workspace_id: ID,
    /// 구독 세션의 식별자.
    pub ref_session_id: ID,
    /// 구독의 프로필.
    pub profile: String,
    /// 구독하는 토픽.
    pub topic: String,
    /// 구독 세션의 세대 번호.
    pub incarnation: StringNumber<i64>,
    /// 구독 모드.
    pub mode: String,
    /// 구독 커서가 가리키는 전달 식별자.
    pub cursor_delivery_id: Option<ID>,
    /// 구독 시작 시각의 Unix 밀리초.
    pub subscribed_at: StringNumber<i64>,
    /// 구독 활성 여부.
    pub active: Option<bool>,
}

impl CreateSubscriptionInput {
    pub fn into_model(self) -> Result<subscription::entity::ActiveModel> {
        let now = timestamp()?;
        Ok(subscription::entity::ActiveModel {
            _created_at: Set(now), _updated_at: Set(now), subscription_key: Set(self.subscription_key),
            ref_workspace_id: Set(id(self.ref_workspace_id)?), ref_session_id: Set(id(self.ref_session_id)?),
            profile: Set(self.profile), topic: Set(self.topic), incarnation: Set(self.incarnation.0),
            mode: Set(self.mode), cursor_delivery_id: changed(self.cursor_delivery_id, id)?,
            subscribed_at: Set(self.subscribed_at.0), active: changed(self.active, Ok)?, ..Default::default()
        })
    }
}

#[derive(InputObject)]
pub struct UpdateSubscriptionInput {
    /// 구독을 식별하는 키.
    pub subscription_key: Option<String>,
    /// 구독이 속한 작업 공간의 식별자.
    pub ref_workspace_id: Option<ID>,
    /// 구독 세션의 식별자.
    pub ref_session_id: Option<ID>,
    /// 구독의 프로필.
    pub profile: Option<String>,
    /// 구독하는 토픽.
    pub topic: Option<String>,
    /// 구독 세션의 세대 번호.
    pub incarnation: Option<StringNumber<i64>>,
    /// 구독 모드.
    pub mode: Option<String>,
    /// 구독 커서가 가리키는 전달 식별자.
    pub cursor_delivery_id: Option<ID>,
    /// 구독 시작 시각의 Unix 밀리초.
    pub subscribed_at: Option<StringNumber<i64>>,
    /// 구독 활성 여부.
    pub active: Option<bool>,
}

impl UpdateSubscriptionInput {
    pub fn into_model(self) -> Result<subscription::entity::ActiveModel> {
        Ok(subscription::entity::ActiveModel {
            _updated_at: Set(timestamp()?), subscription_key: changed(self.subscription_key, Ok)?,
            ref_workspace_id: changed(self.ref_workspace_id, id)?, ref_session_id: changed(self.ref_session_id, id)?,
            profile: changed(self.profile, Ok)?, topic: changed(self.topic, Ok)?,
            incarnation: changed(self.incarnation, |v| Ok(v.0))?, mode: changed(self.mode, Ok)?,
            cursor_delivery_id: changed(self.cursor_delivery_id, id)?, subscribed_at: changed(self.subscribed_at, |v| Ok(v.0))?,
            active: changed(self.active, Ok)?, ..Default::default()
        })
    }
}

#[derive(Clone, Debug, SimpleObject)]
pub struct Subscription {
    /// 구독의 식별자.
    pub id: ID,
    /// 생성 시각의 Unix 밀리초.
    pub created_at: StringNumber<i64>,
    /// 마지막 수정 시각의 Unix 밀리초.
    pub updated_at: StringNumber<i64>,
    /// 구독의 변경 버전.
    pub version: StringNumber<i64>,
    /// 구독을 식별하는 키.
    pub subscription_key: String,
    /// 구독이 속한 작업 공간의 식별자.
    pub ref_workspace_id: ID,
    /// 구독 세션의 식별자.
    pub ref_session_id: ID,
    /// 구독의 프로필.
    pub profile: String,
    /// 구독하는 토픽.
    pub topic: String,
    /// 구독 세션의 세대 번호.
    pub incarnation: StringNumber<i64>,
    /// 구독 모드.
    pub mode: String,
    /// 구독 커서가 가리키는 전달 식별자.
    pub cursor_delivery_id: ID,
    /// 구독 시작 시각의 Unix 밀리초.
    pub subscribed_at: StringNumber<i64>,
    /// 구독 활성 여부.
    pub active: bool,
}

impl From<subscription::entity::Model> for Subscription {
    fn from(model: subscription::entity::Model) -> Self {
        Self {
            id: ID(model.id.to_string()),
            created_at: StringNumber(model._created_at),
            updated_at: StringNumber(model._updated_at),
            version: StringNumber(model._version),
            subscription_key: model.subscription_key,
            ref_workspace_id: ID(model.ref_workspace_id.to_string()),
            ref_session_id: ID(model.ref_session_id.to_string()),
            profile: model.profile,
            topic: model.topic,
            incarnation: StringNumber(model.incarnation),
            mode: model.mode,
            cursor_delivery_id: ID(model.cursor_delivery_id.to_string()),
            subscribed_at: StringNumber(model.subscribed_at),
            active: model.active,
        }
    }
}

crud_resolver! {
    Subscription, subscription::service::SubscriptionService;
    SubscriptionQuery { subscription, subscriptions }
    SubscriptionMutation {
        create_subscription(CreateSubscriptionInput),
        update_subscription(UpdateSubscriptionInput),
        delete_subscription,
    }
}
