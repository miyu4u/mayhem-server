#[tokio::main]
async fn main() {
    sea_orm_migration::cli::run_cli(mayhem_migrations::Migrator).await;
}
