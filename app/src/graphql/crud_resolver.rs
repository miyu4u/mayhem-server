//! Shared GraphQL CRUD operations for persisted models.

use async_graphql::{Error, ID, Result};
use sea_orm::DbErr;

pub(super) fn parse_id(id: ID) -> Result<i64> {
    let id = id
        .as_str()
        .parse::<i64>()
        .map_err(|_| Error::new("id must be a positive i64"))?;
    if id <= 0 {
        return Err(Error::new("id must be a positive i64"));
    }
    Ok(id)
}

pub(super) fn pagination(limit: i32, offset: i32) -> Result<(u64, u64)> {
    if !(1..=100).contains(&limit) {
        return Err(Error::new("limit must be between 1 and 100"));
    }
    if offset < 0 {
        return Err(Error::new("offset must be nonnegative"));
    }
    Ok((limit as u64, offset as u64))
}

pub(super) fn db_error(err: DbErr) -> Error {
    Error::new(err.to_string())
}

macro_rules! crud_resolver {
    (
        $output:ty, $service:ty;
        $query:ident { $one:ident, $many:ident }
        $mutation:ident {
            $create:ident($create_input:ty),
            $update:ident($update_input:ty),
            $delete:ident,
        }
    ) => {
        #[derive(Default)]
        pub(in crate::graphql) struct $query;

        #[::async_graphql::Object]
        impl $query {
            async fn $one(
                &self,
                ctx: &::async_graphql::Context<'_>,
                id: ::async_graphql::ID,
            ) -> ::async_graphql::Result<Option<$output>> {
                use ::mayhem_common::crud::service::CRUDService as _;

                let id = $crate::graphql::crud_resolver::parse_id(id)?;
                let service = ctx.data::<$service>()?;
                Ok(service
                    .find_one_by_id(id)
                    .await
                    .map_err($crate::graphql::crud_resolver::db_error)?
                    .map(Into::into))
            }

            async fn $many(
                &self,
                ctx: &::async_graphql::Context<'_>,
                #[graphql(default = 20)] limit: i32,
                #[graphql(default = 0)] offset: i32,
            ) -> ::async_graphql::Result<Vec<$output>> {
                use ::mayhem_common::crud::service::CRUDService as _;

                let (limit, offset) = $crate::graphql::crud_resolver::pagination(limit, offset)?;
                let service = ctx.data::<$service>()?;
                Ok(service
                    .find_many(limit, offset)
                    .await
                    .map_err($crate::graphql::crud_resolver::db_error)?
                    .into_iter()
                    .map(Into::into)
                    .collect())
            }
        }

        #[derive(Default)]
        pub(in crate::graphql) struct $mutation;

        #[::async_graphql::Object]
        impl $mutation {
            async fn $create(
                &self,
                ctx: &::async_graphql::Context<'_>,
                input: $create_input,
            ) -> ::async_graphql::Result<$output> {
                use ::mayhem_common::crud::service::CRUDService as _;

                let model = input.into_model()?;
                let service = ctx.data::<$service>()?;
                Ok(service
                    .create_one(model)
                    .await
                    .map_err($crate::graphql::crud_resolver::db_error)?
                    .into())
            }

            async fn $update(
                &self,
                ctx: &::async_graphql::Context<'_>,
                id: ::async_graphql::ID,
                input: $update_input,
            ) -> ::async_graphql::Result<$output> {
                use ::mayhem_common::crud::service::CRUDService as _;

                let model = input.into_model()?;
                let service = ctx.data::<$service>()?;
                let id = $crate::graphql::schema::conversion::id(id)?;
                Ok(service
                    .update_one_by_id(id, model)
                    .await
                    .map_err($crate::graphql::crud_resolver::db_error)?
                    .into())
            }

            async fn $delete(
                &self,
                ctx: &::async_graphql::Context<'_>,
                id: ::async_graphql::ID,
            ) -> ::async_graphql::Result<bool> {
                use ::mayhem_common::crud::service::CRUDService as _;

                let service = ctx.data::<$service>()?;
                let id = $crate::graphql::schema::conversion::id(id)?;
                let deleted = service
                    .delete_one_by_id(id)
                    .await
                    .map_err($crate::graphql::crud_resolver::db_error)?;
                Ok(deleted.rows_affected != 0)
            }
        }
    };
}

pub(super) use crud_resolver;
