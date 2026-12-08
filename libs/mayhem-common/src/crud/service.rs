use sea_orm::{
    ActiveModelBehavior, ActiveModelTrait, DatabaseConnection, DbErr, EntityTrait, ExprTrait, IdenStatic, IntoActiveModel, Iterable,
    PrimaryKeyToColumn, PrimaryKeyTrait, QueryOrder, QuerySelect, QueryTrait, TransactionTrait, sea_query::Expr,
};

/// CRUD operations for entities with a single i64 primary key and a `_version` column.
///
/// Only `update_one_by_id` increments `_version`; direct SeaORM updates do not.
pub trait CRUDService<E>: Sync
where
    E: EntityTrait,
    E::PrimaryKey: PrimaryKeyTrait<ValueType = i64>,
    E::ActiveModel: Send,
    E::Model: IntoActiveModel<E::ActiveModel>,
{
    fn db(&self) -> &DatabaseConnection;

    fn create_one(
        &self,
        model: E::ActiveModel,
    ) -> impl Future<Output = Result<E::Model, DbErr>> + Send {
        async move { model.insert(self.db()).await }
    }

    fn find_one_by_id(&self, id: i64) -> impl Future<Output = Result<Option<E::Model>, DbErr>> + Send {
        async move { E::find_by_id(id).one(self.db()).await }
    }

    fn find_many(&self, limit: u64, offset: u64) -> impl Future<Output = Result<Vec<E::Model>, DbErr>> + Send {
        async move {
            let key = E::PrimaryKey::iter().next().ok_or_else(|| {
                DbErr::Custom("entity has no primary key".to_owned())
            })?;
            E::find().order_by_asc(key.into_column()).limit(limit).offset(offset).all(self.db()).await
        }
    }

    fn update_one_by_id(
        &self,
        id: i64,
        mut model: E::ActiveModel,
    ) -> impl Future<Output = Result<E::Model, DbErr>> + Send {
        async move {
            let key = E::PrimaryKey::iter().next().ok_or_else(|| {
                DbErr::Custom("entity has no primary key".to_owned())
            })?;
            let version = E::Column::iter()
                .find(|column| column.as_str() == "_version")
                .ok_or_else(|| DbErr::Custom("entity has no _version column".to_owned()))?;
            let transaction = self.db().begin().await?;
            model = model.before_save(&transaction, false).await?;
            model.take(version);
            model.set(key.into_column(), id.into());
            let mut update = E::update(model).validate()?;
            update.query().value(version, Expr::col(version).add(1));
            // Keep the write lock through SeaORM's fallback SELECT on backends
            // where UPDATE RETURNING is unavailable.
            let updated = update.exec(&transaction).await?;
            let updated = E::ActiveModel::after_save(updated, &transaction, false).await?;
            transaction.commit().await?;
            Ok(updated)
        }
    }

    fn delete_one_by_id(&self, id: i64) -> impl Future<Output = Result<sea_orm::DeleteResult, DbErr>> + Send {
        async move { E::delete_by_id(id).exec(self.db()).await }
    }
}
