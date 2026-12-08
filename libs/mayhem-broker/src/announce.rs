//! 인증된 세션 조회 범위에 대해 같은 시점의 목록과 이후 변경을 제공한다.

use std::future::Future;

use hmac::{Hmac, KeyInit, Mac};
use sha2::Sha256;

use crate::{
    Broker, BrokerError, SessionId, StoreError,
    caller::{CallerContext, Scope, SessionActor},
    session_query::{SESSION_PAGE_SIZE, SessionVisibility},
};

/// 스냅샷과 변경 이벤트가 공유하는 공개 세션 상태. 인증 주체와 재개 자격은 포함하지 않는다.
#[derive(Debug, PartialEq, Eq)]
pub struct AnnounceSession {
    pub scope: Scope,
    pub session_id: SessionId,
    pub incarnation: i64,
    pub host_kind: String,
    pub host_status: Option<String>,
    pub status: String,
    pub display_name: Option<String>,
    pub capabilities: serde_json::Value,
    pub introduction: Option<String>,
    pub introduction_updated_at_ms: Option<i64>,
    pub last_heartbeat_at_ms: i64,
    pub expires_at_ms: i64,
}

/// `session`이 있으면 해당 키의 상태를 교체하고, 없으면 목록에서 제거한다.
#[derive(Debug, PartialEq, Eq)]
pub struct AnnounceEvent {
    pub sequence: i64,
    pub scope: Scope,
    pub session_id: SessionId,
    pub incarnation: i64,
    pub kind: String,
    pub observed_at_ms: i64,
    pub session: Option<AnnounceSession>,
}

/// 한 기준 순번에서 읽은 목록 페이지. 마지막 페이지까지 읽은 후 변경 커서를 사용한다.
#[derive(Debug, PartialEq, Eq)]
pub struct AnnounceSnapshot {
    pub items: Vec<AnnounceSession>,
    pub next_cursor: Option<String>,
    pub has_more: bool,
    pub snapshot_sequence: i64,
    pub changes_cursor: String,
}

/// 변경을 이어 읽거나, 보존 범위를 벗어나면 새 스냅샷부터 다시 읽는다.
#[derive(Debug, PartialEq, Eq)]
pub enum AnnounceChanges {
    Page {
        events: Vec<AnnounceEvent>,
        next_cursor: String,
        has_more: bool,
    },
    Resync {
        snapshot: AnnounceSnapshot,
    },
}

/// 저장소는 바인딩이 있으면 같은 트랜잭션에서 소유권·세대·유효 시간을 먼저 확인한다.
pub struct AnnounceQuery<'a> {
    pub scope: &'a Scope,
    pub visibility: SessionVisibility<'a>,
    pub actor: Option<SessionActor<'a>>,
    pub limit: usize,
    pub now_ms: i64,
}

/// 내부 페이지 위치는 현재 scope의 기준 순번과 마지막 행의 삽입 순번으로 구성된다.
#[derive(Clone, Copy)]
pub struct SnapshotPosition {
    pub sequence: i64,
    pub after_id: i64,
}

/// 저장소에서 한 기준 순번으로 고정한 스냅샷 결과.
pub struct AnnounceRows {
    pub sequence: i64,
    pub items: Vec<AnnounceSession>,
    pub next_after_id: Option<i64>,
}

/// 변경 커서가 없거나 보존 하한보다 작으면 같은 트랜잭션에서 새 스냅샷을 얻는다.
pub enum ChangeRows {
    Page {
        events: Vec<AnnounceEvent>,
        through: i64,
        has_more: bool,
    },
    Resync(AnnounceRows),
}

/// 호출 권한을 매번 적용하고, 기준 순번과 행을 같은 트랜잭션에서 읽는 저장 포트.
pub trait AnnounceStore: Send + Sync {
    /// 데이터베이스별 서명 키. 프로세스 재시작으로 기존 커서를 무효화하지 않는다.
    fn announce_cursor_key(&self) -> impl Future<Output = Result<[u8; 32], StoreError>> + Send;

    /// 다른 기준 순번의 목록을 이어 읽으려 하면 `None`을 반환한다.
    fn read_announce_snapshot(
        &self,
        query: AnnounceQuery<'_>,
        position: Option<SnapshotPosition>,
    ) -> impl Future<Output = Result<Option<AnnounceRows>, StoreError>> + Send;

    /// 허용된 세션의 변경만 순번 순으로 읽는다. 잘못된 미래 순번은 `None`이다.
    fn read_announce_changes(
        &self,
        query: AnnounceQuery<'_>,
        after: Option<i64>,
    ) -> impl Future<Output = Result<Option<ChangeRows>, StoreError>> + Send;
}

// 서명에는 조회 조건과 스트림 종류, 위치 자체가 모두 들어간다. 커서를 검증해도
// 권한을 얻지는 않는다. 저장소는 서명과 별도로 현재 세션 바인딩과 행 조건을 확인한다.
struct Cursors(Hmac<Sha256>);

impl Cursors {
    fn new(key: &[u8; 32], caller: &CallerContext, visibility: &SessionVisibility<'_>) -> Self {
        fn field(mac: &mut Hmac<Sha256>, value: &str) {
            mac.update(&(value.len() as u64).to_be_bytes());
            mac.update(value.as_bytes());
        }
        let mut mac = Hmac::<Sha256>::new_from_slice(key).expect("32-byte HMAC key");
        mac.update(b"mayhem/announce/v1");
        field(&mut mac, caller.principal.as_str());
        field(&mut mac, caller.scope.workspace.as_str());
        field(&mut mac, &caller.scope.profile);
        if let Some(binding) = &caller.session {
            mac.update(&[1]);
            field(&mut mac, binding.session_id.as_str());
            mac.update(&binding.incarnation.get().to_be_bytes());
        } else {
            mac.update(&[0]);
        }
        match visibility {
            SessionVisibility::All => mac.update(&[0]),
            SessionVisibility::Only(ids) => {
                mac.update(&[1]);
                mac.update(&(ids.len() as u64).to_be_bytes());
                for id in ids {
                    field(&mut mac, id.as_str());
                }
            }
        }
        Self(mac)
    }

    fn sign(&self, stream: &'static [u8], position: &str) -> Hmac<Sha256> {
        let mut mac = self.0.clone();
        mac.update(stream);
        mac.update(position.as_bytes());
        mac
    }

    fn encode(&self, stream: &'static [u8], position: String) -> String {
        let tag = self.sign(stream, &position).finalize().into_bytes();
        format!("{position}.{}", hex::encode(tag))
    }

    fn decode<'a>(&self, stream: &'static [u8], cursor: &'a str) -> Result<&'a str, BrokerError> {
        // 두 i64의 십진수 표현, 구분자 두 개, SHA-256 서명 64자리.
        if cursor.len() > 104 {
            return Err(BrokerError::CursorExpired);
        }
        let (position, tag) = cursor.rsplit_once('.').ok_or(BrokerError::CursorExpired)?;
        let mut bytes = [0; 32];
        hex::decode_to_slice(tag, &mut bytes).map_err(|_| BrokerError::CursorExpired)?;
        self.sign(stream, position)
            .verify_slice(&bytes)
            .map_err(|_| BrokerError::CursorExpired)?;
        Ok(position)
    }

    fn snapshot(&self, rows: AnnounceRows) -> AnnounceSnapshot {
        AnnounceSnapshot {
            items: rows.items,
            next_cursor: rows
                .next_after_id
                .map(|after_id| self.encode(b"snapshot", format!("{}:{after_id}", rows.sequence))),
            has_more: rows.next_after_id.is_some(),
            snapshot_sequence: rows.sequence,
            changes_cursor: self.encode(b"changes", rows.sequence.to_string()),
        }
    }
}

impl<S: AnnounceStore> Broker<S> {
    async fn announce_query<'a>(
        &self,
        caller: &'a CallerContext,
        scope: &Scope,
        limit: Option<usize>,
        now_ms: i64,
    ) -> Result<(AnnounceQuery<'a>, Cursors), BrokerError> {
        caller.require_scope(scope)?;
        let visibility = SessionVisibility::for_caller(caller)?;
        let limit = limit.unwrap_or(SESSION_PAGE_SIZE);
        if !(1..=200).contains(&limit) {
            return Err(BrokerError::InvalidInput);
        }
        let actor = caller.session.as_ref().map(|binding| SessionActor {
            binding,
            scope: &caller.scope,
            principal: &caller.principal,
        });
        let cursors = Cursors::new(
            &self.store.announce_cursor_key().await?,
            caller,
            &visibility,
        );
        Ok((
            AnnounceQuery {
                scope: &caller.scope,
                visibility,
                actor,
                now_ms,
                limit,
            },
            cursors,
        ))
    }

    /// 스냅샷을 이어 읽는 동안 같은 범위가 바뀌면 처음부터 다시 읽어야 한다.
    pub async fn announce_snapshot(
        &self,
        caller: &CallerContext,
        scope: &Scope,
        cursor: Option<&str>,
        limit: Option<usize>,
        now_ms: i64,
    ) -> Result<AnnounceSnapshot, BrokerError> {
        let (query, cursors) = self.announce_query(caller, scope, limit, now_ms).await?;
        let position = cursor
            .map(|cursor| {
                let (sequence, id) = cursors
                    .decode(b"snapshot", cursor)?
                    .split_once(':')
                    .ok_or(BrokerError::CursorExpired)?;
                Ok::<_, BrokerError>(SnapshotPosition {
                    sequence: sequence.parse().map_err(|_| BrokerError::CursorExpired)?,
                    after_id: id.parse().map_err(|_| BrokerError::CursorExpired)?,
                })
            })
            .transpose()?;
        let rows = self
            .store
            .read_announce_snapshot(query, position)
            .await?
            .ok_or(BrokerError::CursorExpired)?;
        Ok(cursors.snapshot(rows))
    }

    /// 현재 권한으로 읽을 수 있는 변경만 전달한다. 새 목록이 필요하면 `Resync`를 반환한다.
    pub async fn announce_changes(
        &self,
        caller: &CallerContext,
        scope: &Scope,
        cursor: Option<&str>,
        limit: Option<usize>,
        now_ms: i64,
    ) -> Result<AnnounceChanges, BrokerError> {
        let (query, cursors) = self.announce_query(caller, scope, limit, now_ms).await?;
        let after = cursor
            .map(|cursor| {
                cursors
                    .decode(b"changes", cursor)?
                    .parse()
                    .map_err(|_| BrokerError::CursorExpired)
            })
            .transpose()?;
        match self
            .store
            .read_announce_changes(query, after)
            .await?
            .ok_or(BrokerError::CursorExpired)?
        {
            ChangeRows::Resync(rows) => Ok(AnnounceChanges::Resync {
                snapshot: cursors.snapshot(rows),
            }),
            ChangeRows::Page {
                events,
                through,
                has_more,
            } => Ok(AnnounceChanges::Page {
                events,
                next_cursor: cursors.encode(b"changes", through.to_string()),
                has_more,
            }),
        }
    }
}

#[cfg(test)]
#[path = "announce.spec.rs"]
mod spec;
