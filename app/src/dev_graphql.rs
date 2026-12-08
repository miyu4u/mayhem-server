use std::{io, net::SocketAddr, sync::Arc};

use async_graphql::{
    Request, Response,
    http::{GraphQLPlaygroundConfig, playground_source},
};
use axum::{Json, Router, extract::State, response::Html, routing::get};
use mayhem_core::{
    graphql::schema::{AppSchema, build_schema},
    health::{self, Lifecycle},
};
use mayhem_migrations::{Migrator, MigratorTrait};
use sea_orm::{ConnectOptions, Database};

use crate::startup;

pub async fn serve(address: SocketAddr) -> io::Result<()> {
    let mut options = ConnectOptions::new("sqlite::memory:");
    options.max_connections(1);
    let db = Database::connect(options)
        .await
        .map_err(|_| io::Error::other("could not open the development SQLite database"))?;
    Migrator::up(&db, None)
        .await
        .map_err(|_| io::Error::other("could not migrate the development SQLite database"))?;
    let app = Router::new()
        .route("/graphql", get(playground).post(graphql))
        .with_state(build_schema(db))
        .merge(health::router(Arc::new(Lifecycle::default())));
    let stop = startup::termination()?;
    let listener = startup::listen(address).await?;
    axum::serve(listener, app)
        .with_graceful_shutdown(stop)
        .await
}

async fn playground() -> Html<String> {
    Html(playground_source(GraphQLPlaygroundConfig::new("/graphql")))
}

async fn graphql(State(schema): State<AppSchema>, Json(request): Json<Request>) -> Json<Response> {
    Json(schema.execute(request).await)
}
