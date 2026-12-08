use std::{
    path::PathBuf,
    time::{SystemTime, UNIX_EPOCH},
};

use mayhem_broker::{
    Broker, PrincipalId, SessionId, WorkspaceKey,
    caller::{CallerContext, Grant, Scope},
    sessions::{RegisterSession, RegisteredSession, SessionMetadata},
};
use mayhem_core::storage::SeaOrmBrokerStore;
use mayhem_migrations::{Migrator, MigratorTrait};
use sea_orm::sqlx::{self, SqlitePool};
use uuid::Uuid;

mod admission;
mod observation;
mod roundtrip;
mod send_recovery;
mod uncertainty;

struct Participant {
    principal: PrincipalId,
    host: &'static str,
    registration: RegisteredSession,
}

impl Participant {
    async fn register(
        broker: &Broker<SeaOrmBrokerStore>,
        scope: &Scope,
        principal: &str,
        host: &'static str,
        capabilities: &[String],
    ) -> Self {
        let principal = PrincipalId::new(principal);
        let caller = registrar(&principal, scope);
        let registration = broker
            .register_session(
                &caller,
                scope,
                RegisterSession {
                    host_kind: host,
                    machine_name: None,
                    cwd: None,
                    metadata: SessionMetadata {
                        capabilities: Some(capabilities),
                        ..Default::default()
                    },
                    presence_ttl_ms: Some(300_000),
                    introduction: None,
                    resume_session_id: None,
                    resume_secret: None,
                },
                now_ms(),
            )
            .await
            .unwrap();
        Self {
            principal,
            host,
            registration,
        }
    }

    fn id(&self) -> &SessionId {
        &self.registration.session.binding.session_id
    }

    fn caller(&self, scope: &Scope, grants: Vec<Grant>) -> CallerContext {
        CallerContext {
            principal: self.principal.clone(),
            scope: scope.clone(),
            grants,
            session: Some(self.registration.session.binding.clone()),
        }
    }

    async fn resume(&mut self, broker: &Broker<SeaOrmBrokerStore>, scope: &Scope) {
        let previous = &self.registration.session.binding;
        let secret = self.registration.resume_secret.expose();
        let resumed = broker
            .register_session(
                &registrar(&self.principal, scope),
                scope,
                RegisterSession {
                    host_kind: self.host,
                    machine_name: None,
                    cwd: None,
                    metadata: SessionMetadata::default(),
                    presence_ttl_ms: Some(300_000),
                    introduction: None,
                    resume_session_id: Some(&previous.session_id),
                    resume_secret: Some(&secret),
                },
                now_ms(),
            )
            .await
            .unwrap();
        assert_eq!(resumed.session.binding.session_id, previous.session_id);
        assert_eq!(
            resumed.session.binding.incarnation.get(),
            previous.incarnation.get() + 1
        );
        self.registration = resumed;
    }
}

fn registrar(principal: &PrincipalId, scope: &Scope) -> CallerContext {
    CallerContext {
        principal: principal.clone(),
        scope: scope.clone(),
        grants: vec![Grant::RegisterSession],
        session: None,
    }
}

struct Dialogue {
    path: PathBuf,
    url: String,
    scope: Scope,
    sender: Participant,
    recipient: Participant,
    observer: SqlitePool,
}

impl Dialogue {
    async fn new() -> Self {
        let path = std::env::temp_dir().join(format!("mayhem-dialogue-{}.sqlite", Uuid::new_v4()));
        std::fs::File::create(&path).unwrap();
        let url = format!("sqlite://{}", path.display());
        let store = SeaOrmBrokerStore::connect(&url).await.unwrap();
        Migrator::up(store.database(), None).await.unwrap();
        let observer = SqlitePool::connect(&url).await.unwrap();
        let scope = Scope {
            workspace: WorkspaceKey::new("dialogue"),
            profile: "review".into(),
        };
        sqlx::query(
            "INSERT INTO workspace (_created_at, _updated_at, workspace_key) VALUES (1, 1, ?)",
        )
        .bind(scope.workspace.as_str())
        .execute(&observer)
        .await
        .unwrap();
        let broker = Broker::new(store);
        let sender = Participant::register(
            &broker,
            &scope,
            "author",
            "hermes",
            &["explicit_inbox".into(), "conversation.ask".into()],
        )
        .await;
        let recipient = Participant::register(
            &broker,
            &scope,
            "reviewer",
            "omp",
            &[
                "explicit_inbox".into(),
                "conversation.ask".into(),
                "messages.receipt.context_enqueued".into(),
            ],
        )
        .await;
        Self {
            path,
            url,
            scope,
            sender,
            recipient,
            observer,
        }
    }

    async fn broker(&self) -> Broker<SeaOrmBrokerStore> {
        Broker::new(SeaOrmBrokerStore::connect(&self.url).await.unwrap())
    }
}

impl Drop for Dialogue {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

fn now_ms() -> i64 {
    i64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap()
}
