use sea_orm::{ColumnTrait, Schema};
use crate::{delivery, message, resource, session, subscription};

#[test]
fn nullable_columns_and_defaults_are_preserved() {
    assert!(message::entity::Column::RefTargetSessionId.def().is_null());
    assert!(message::entity::Column::RequestKey.def().is_null());
    assert!(!message::entity::Column::MessageKey.def().is_null());
    assert!(session::entity::Column::ResumeSecretDigest.def().is_null());
    assert!(resource::entity::Column::RefOwnerSessionId.def().is_null());
    assert!(delivery::entity::Column::Attempt.def().get_column_default().is_some());
    assert!(resource::entity::Column::FencingToken.def().get_column_default().is_some());
}

#[test]
fn application_identifiers_use_key_column_names() {
    use sea_orm::{DbBackend, sea_query::SqliteQueryBuilder};

    let schema = Schema::new(DbBackend::Sqlite);
    for (sql, names) in [
        (schema.create_table_from_entity(delivery::entity::Entity).to_string(SqliteQueryBuilder), &["delivery_key"][..]),
        (schema.create_table_from_entity(session::entity::Entity).to_string(SqliteQueryBuilder), &["session_key"][..]),
        (schema.create_table_from_entity(subscription::entity::Entity).to_string(SqliteQueryBuilder), &["subscription_key"][..]),
        (schema.create_table_from_entity(message::entity::Entity).to_string(SqliteQueryBuilder), &["message_key", "request_key", "correlation_request_key", "parent_request_key"][..]),
    ] {
        for name in names {
            assert!(sql.contains(&format!("\"{name}\"")), "{sql}");
        }
    }
}
