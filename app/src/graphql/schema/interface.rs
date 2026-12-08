use async_graphql::{Interface, StringNumber, ID};

use super::{Delivery, Message, Resource, Session, Subscription, Workspace};

/// 저장된 도메인 객체의 공통 식별 및 변경 정보.
#[derive(Interface)]
#[graphql(
    field(name = "id", ty = "&ID", desc = "객체의 식별자."),
    field(name = "created_at", ty = "&StringNumber<i64>", desc = "생성 시각의 Unix 밀리초."),
    field(name = "updated_at", ty = "&StringNumber<i64>", desc = "마지막 수정 시각의 Unix 밀리초."),
    field(name = "version", ty = "&StringNumber<i64>", desc = "객체의 변경 버전.")
)]
pub enum DomainObject {
    Workspace(Workspace),
    Session(Session),
    Message(Message),
    Delivery(Delivery),
    Subscription(Subscription),
    Resource(Resource),
}
