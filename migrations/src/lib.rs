pub use sea_orm_migration::prelude::*;

mod m20261121_000001_initial_schema;
mod m20261201_000002_session_introductions;
mod m20261201_000003_rpc_intake_source;
mod m20261201_000004_announce_stream;
mod m20261201_000005_topic_streams;
mod m20261201_000006_lease_clock;
mod m20261201_000007_resource_value_text;
mod m20261201_000008_inbox_retention;
mod m20261201_000009_rpc_cancel_intent;
mod m20261201_000010_pg_delivery_publication;
mod m20261202_000011_session_machine_name;
mod m20261202_000012_session_cwd;

pub struct Migrator;

#[async_trait::async_trait]
impl MigratorTrait for Migrator {
    fn migrations() -> Vec<Box<dyn MigrationTrait>> {
        vec![
            Box::new(m20261121_000001_initial_schema::Migration),
            Box::new(m20261201_000002_session_introductions::Migration),
            Box::new(m20261201_000003_rpc_intake_source::Migration),
            Box::new(m20261201_000004_announce_stream::Migration),
            Box::new(m20261201_000005_topic_streams::Migration),
            Box::new(m20261201_000006_lease_clock::Migration),
            Box::new(m20261201_000007_resource_value_text::Migration),
            Box::new(m20261201_000008_inbox_retention::Migration),
            Box::new(m20261201_000009_rpc_cancel_intent::Migration),
            Box::new(m20261201_000010_pg_delivery_publication::Migration),
            Box::new(m20261202_000011_session_machine_name::Migration),
            Box::new(m20261202_000012_session_cwd::Migration),
        ]
    }
}
