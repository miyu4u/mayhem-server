use sea_orm::sqlx;
use serde_json::{Value, json};

use super::{DirectMcp, Fixture, Session};

// Query the process fixture independently of the MCP response, scoped to the bound session.
async fn history(fixture: &Fixture, session: &Session) -> Vec<(i64, String, String, i64)> {
    sqlx::query_as(
        "SELECT h.id, h.previous_introduction, h.introduction, h.changed_at \
         FROM session_introduction_history h JOIN sessions s ON s.id = h.ref_session_id \
         WHERE s.session_key = ? AND s.incarnation = ? ORDER BY h.id",
    )
    .bind(&session.id)
    .bind(session.incarnation)
    .fetch_all(fixture.database().get_sqlite_connection_pool())
    .await
    .expect("read scoped introduction history")
}

async fn current(fixture: &Fixture, session: &Session) -> (String, i64, i64, i64) {
    sqlx::query_as(
        "SELECT introduction, introduction_updated_at, _version, _updated_at FROM sessions \
         WHERE session_key = ? AND incarnation = ?",
    )
    .bind(&session.id)
    .bind(session.incarnation)
    .fetch_one(fixture.database().get_sqlite_connection_pool())
    .await
    .expect("read scoped current introduction")
}

pub(super) async fn verify(
    fixture: &Fixture,
    owner: &mut DirectMcp,
    owner_session: &Session,
    peer: &mut DirectMcp,
    peer_session: &Session,
    original_intro: &str,
) {
    let introductions: Vec<String> = (1..=11)
        .map(|index| format!("synthetic introduction {index:02}"))
        .collect();
    assert!(!introductions.iter().any(|value| value == original_intro));

    let mut response = Value::Null;
    for introduction in &introductions {
        response = owner
            .call(
                "mayhem_ops",
                "sessions.update_introduction",
                json!({"introduction": introduction}),
                owner_session.context(None),
            )
            .await
            .ok();
        assert!(
            response["session_id"].as_str() == Some(owner_session.id.as_str()),
            "update session mismatch"
        );
        assert!(
            response["introduction"].as_str() == Some(introduction.as_str()),
            "update introduction mismatch"
        );
    }

    let updated_at = response["introduction_updated_at_ms"]
        .as_i64()
        .expect("update timestamp");
    assert!(updated_at > 0, "timestamp must be Unix milliseconds");
    let latest = response["introduction_history"]
        .as_array()
        .expect("update history array");
    assert_eq!(latest.len(), 3, "update history length");
    for (offset, entry) in latest.iter().enumerate() {
        let index = 10 - offset;
        assert!(
            entry["previous_introduction"].as_str() == Some(introductions[index - 1].as_str()),
            "history previous introduction mismatch"
        );
        assert!(
            entry["introduction"].as_str() == Some(introductions[index].as_str()),
            "history introduction mismatch"
        );
        assert!(
            entry["changed_at_ms"].as_i64().is_some_and(|time| time > 0),
            "history timestamp must be Unix milliseconds"
        );
    }
    assert!(
        latest[0]["changed_at_ms"].as_i64() == Some(updated_at),
        "latest change timestamp mismatch"
    );

    let listing = peer
        .call("mayhem", "list", json!({}), peer_session.context(None))
        .await
        .ok();
    let items = listing["items"].as_array().expect("list items array");
    let visible: Vec<_> = items
        .iter()
        .filter(|item| item["session_id"].as_str() == Some(owner_session.id.as_str()))
        .collect();
    assert_eq!(visible.len(), 1, "owner must appear once in peer list");
    let visible = visible[0];
    assert!(
        visible["introduction"] == response["introduction"],
        "peer current introduction mismatch"
    );
    assert!(
        visible["introduction_updated_at_ms"] == response["introduction_updated_at_ms"],
        "peer current timestamp mismatch"
    );
    assert!(
        visible["introduction_history"] == response["introduction_history"],
        "peer history mismatch"
    );

    let stored = history(fixture, owner_session).await;
    assert_eq!(stored.len(), 10, "stored history retention");
    for (index, row) in stored.iter().enumerate() {
        assert!(
            row.1 == introductions[index] && row.2 == introductions[index + 1],
            "stored history chain mismatch"
        );
        assert!(row.3 > 0, "stored timestamp must be Unix milliseconds");
        if index > 0 {
            assert!(stored[index - 1].0 < row.0, "stored history id order");
        }
    }
    for (entry, row) in latest.iter().zip(stored.iter().rev()) {
        assert!(
            entry["previous_introduction"].as_str() == Some(row.1.as_str())
                && entry["introduction"].as_str() == Some(row.2.as_str())
                && entry["changed_at_ms"].as_i64() == Some(row.3),
            "wire and stored history mismatch"
        );
    }
    let before = current(fixture, owner_session).await;
    assert!(
        before.0 == introductions[10] && before.1 == updated_at,
        "stored current introduction or timestamp mismatch"
    );
    assert!(
        history(fixture, peer_session).await.is_empty(),
        "peer history must remain empty"
    );

    let retry = owner
        .call(
            "mayhem_ops",
            "sessions.update_introduction",
            json!({"introduction": format!("  {}  ", introductions[10])}),
            owner_session.context(None),
        )
        .await
        .ok();
    assert!(
        retry["session_id"] == response["session_id"]
            && retry["introduction"] == response["introduction"]
            && retry["introduction_updated_at_ms"] == response["introduction_updated_at_ms"]
            && retry["introduction_history"] == response["introduction_history"],
        "normalized retry changed the response"
    );
    assert!(
        history(fixture, owner_session).await == stored,
        "normalized retry changed stored history"
    );
    assert!(
        current(fixture, owner_session).await == before,
        "normalized retry changed session or version"
    );
    assert!(
        history(fixture, peer_session).await.is_empty(),
        "normalized retry changed peer history"
    );
    eprintln!(
        "introduction history: updates=11 retained=10 visible=3 peer_history=0 normalized_retry=no_change timestamps=unix_ms"
    );
}
