use mayhem_broker::{
    Incarnation, PrincipalId, StoreError, Version,
    store::{BrokerStore, SessionHeartbeatWrite},
};
use mayhem_core::{session, storage::SeaOrmBrokerStore};
use sea_orm::{ColumnTrait, EntityTrait, QueryFilter};

use super::{Fixture, Identity};

async fn session_row(store: &SeaOrmBrokerStore) -> session::entity::Model {
    session::entity::Entity::find()
        .filter(session::entity::Column::SessionKey.eq("sender"))
        .one(store.database())
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn heartbeat_compare_and_set_races_replays_and_survives_reopen() {
    let (fixture, store) = Fixture::new().await;
    let identity = Identity::sender();
    let original = session_row(&store).await;
    assert_eq!(
        (
            original._version,
            original._created_at,
            original._updated_at,
            original.last_heartbeat_at,
            original.expires_at
        ),
        (1, 100, 101, 102, 103)
    );
    let expected = Version::new(1).unwrap();
    let first = SessionHeartbeatWrite {
        actor: identity.actor(),
        expected_version: Some(expected),
        heartbeat_at_ms: 102,
        expires_at_ms: 300,
        reconnect_until_ms: 86_400_300,
        metadata: Default::default(),
    };
    let second = SessionHeartbeatWrite {
        actor: identity.actor(),
        expected_version: Some(expected),
        heartbeat_at_ms: 102,
        expires_at_ms: 301,
        reconnect_until_ms: 86_400_301,
        metadata: Default::default(),
    };
    let (a, b) = tokio::join!(
        store.compare_and_set_session_heartbeat(first),
        store.compare_and_set_session_heartbeat(second)
    );
    let winner = match (a, b) {
        (Ok(version), Err(StoreError::VersionConflict)) => {
            assert_eq!(version.get(), 2);
            first
        }
        (Err(StoreError::VersionConflict), Ok(version)) => {
            assert_eq!(version.get(), 2);
            second
        }
        other => panic!("expected one winner and one version conflict: {other:?}"),
    };
    let won = session_row(&store).await;
    assert_eq!(
        (
            won._version,
            won._created_at,
            won.last_heartbeat_at,
            won.expires_at
        ),
        (2, 100, winner.heartbeat_at_ms, winner.expires_at_ms)
    );
    assert_eq!(won._updated_at, winner.heartbeat_at_ms);
    assert_ne!(won._updated_at, original._updated_at);
    let current = Version::new(2).unwrap();
    let replay = SessionHeartbeatWrite {
        expected_version: Some(current),
        ..winner
    };
    assert_eq!(
        store.compare_and_set_session_heartbeat(replay).await,
        Ok(current)
    );
    assert_eq!(session_row(&store).await, won);
    assert_eq!(
        store.compare_and_set_session_heartbeat(winner).await,
        Err(StoreError::VersionConflict)
    );
    let mut stale = Identity::sender();
    stale.binding.incarnation = Incarnation::new(2).unwrap();
    assert_eq!(
        store
            .compare_and_set_session_heartbeat(SessionHeartbeatWrite {
                actor: stale.actor(),
                ..replay
            })
            .await,
        Err(StoreError::StaleIncarnation)
    );
    let mut wrong = Identity::sender();
    wrong.principal = PrincipalId::new("other");
    assert_eq!(
        store
            .compare_and_set_session_heartbeat(SessionHeartbeatWrite {
                actor: wrong.actor(),
                ..replay
            })
            .await,
        Err(StoreError::NotFound)
    );
    assert_eq!(session_row(&store).await, won);
    store.database().get_sqlite_connection_pool().close().await;
    drop(store);
    let reopened = fixture.reopen().await;
    let durable = session_row(&reopened).await;
    assert_eq!(durable, won);
    println!(
        "heartbeat: expected=1 winner_version={} heartbeat={} expires={} updated={} replay_version=2 reopen_version={}",
        won._version, won.last_heartbeat_at, won.expires_at, won._updated_at, durable._version
    );
}
