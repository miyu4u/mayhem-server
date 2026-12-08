use async_graphql::{SimpleObject, StringNumber};
use mayhem_broker::{
    session_query::{DiscoveredSession, INTRODUCTION_HISTORY_LIMIT, SessionPage},
    sessions::{IntroductionChange, SessionIntroduction},
};

#[derive(SimpleObject)]
pub(super) struct SharedSessionPage {
    /// 현재 페이지에 속하는 공개 세션.
    items: Vec<SharedSession>,
    /// 같은 권한 범위에 다음 페이지가 있는지 여부.
    has_more: bool,
    /// 다음 페이지를 요청할 때 사용할 커서.
    next_cursor: Option<String>,
}

#[derive(SimpleObject)]
pub(super) struct SharedSession {
    /// 세션의 공개 키.
    session_id: String,
    /// 세션이 선언한 소개. 아직 선언하지 않았으면 null이다.
    introduction: Option<String>,
    /// 소개의 마지막 변경 시각(Unix 밀리초).
    introduction_updated_at_ms: Option<StringNumber<i64>>,
    /// 가장 최근의 소개 변경부터 최대 3건.
    #[graphql(complexity = "1 + INTRODUCTION_HISTORY_LIMIT as usize * child_complexity")]
    introduction_history: Vec<SharedIntroductionChange>,
}

#[derive(SimpleObject)]
struct SharedIntroductionChange {
    /// 변경 전 소개.
    previous_introduction: String,
    /// 변경 후 소개.
    introduction: String,
    /// 소개가 변경된 시각(Unix 밀리초).
    changed_at_ms: StringNumber<i64>,
}

impl From<SessionPage> for SharedSessionPage {
    fn from(page: SessionPage) -> Self {
        Self {
            items: page.items.into_iter().map(SharedSession::from).collect(),
            has_more: page.has_more,
            next_cursor: page.next_cursor,
        }
    }
}

impl From<DiscoveredSession> for SharedSession {
    fn from(session: DiscoveredSession) -> Self {
        Self {
            session_id: session.session_id.into_string(),
            introduction: session.introduction,
            introduction_updated_at_ms: session.introduction_updated_at_ms.map(StringNumber),
            introduction_history: session
                .introduction_history
                .into_iter()
                .map(SharedIntroductionChange::from)
                .collect(),
        }
    }
}

impl From<SessionIntroduction> for SharedSession {
    fn from(session: SessionIntroduction) -> Self {
        DiscoveredSession {
            session_id: session.session_id,
            machine_name: None,
            cwd: None,
            introduction: Some(session.introduction),
            introduction_updated_at_ms: Some(session.introduction_updated_at_ms),
            introduction_history: session.introduction_history,
        }
        .into()
    }
}

impl From<IntroductionChange> for SharedIntroductionChange {
    fn from(change: IntroductionChange) -> Self {
        Self {
            previous_introduction: change.previous_introduction,
            introduction: change.introduction,
            changed_at_ms: StringNumber(change.changed_at_ms),
        }
    }
}
