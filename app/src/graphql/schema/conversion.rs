use std::time::{SystemTime, UNIX_EPOCH};

use async_graphql::{Json, MaybeUndefined, Result, ID};
use sea_orm::{ActiveValue, Set};
use serde_json::Value;

pub(super) fn timestamp() -> Result<i64> {
    let millis = SystemTime::now().duration_since(UNIX_EPOCH)
        .map_err(|err| async_graphql::Error::new(err.to_string()))?.as_millis();
    i64::try_from(millis).map_err(|_| async_graphql::Error::new("timestamp out of range"))
}

pub(crate) fn id(value: ID) -> Result<i64> {
    let parsed = value.as_str().parse::<i64>()
        .map_err(|_| async_graphql::Error::new("ID must be a positive 64-bit integer"))?;
    if parsed <= 0 {
        return Err(async_graphql::Error::new("ID must be a positive 64-bit integer"));
    }
    Ok(parsed)
}

pub(super) fn optional<T, U>(value: MaybeUndefined<T>, convert: impl FnOnce(T) -> Result<U>) -> Result<ActiveValue<Option<U>>>
where
    Option<U>: Into<sea_orm::Value>,
{
    match value {
        MaybeUndefined::Undefined => Ok(ActiveValue::NotSet),
        MaybeUndefined::Null => Ok(Set(None)),
        MaybeUndefined::Value(value) => Ok(Set(Some(convert(value)?))),
    }
}

pub(super) fn changed<T, U: Into<sea_orm::Value>>(value: Option<T>, convert: impl FnOnce(T) -> Result<U>) -> Result<ActiveValue<U>> {
    match value {
        Some(value) => Ok(Set(convert(value)?)),
        None => Ok(ActiveValue::NotSet),
    }
}

pub(super) fn json_column(value: MaybeUndefined<Json<Value>>, json_null: Option<bool>) -> Result<ActiveValue<Option<Value>>> {
    if json_null == Some(true) {
        if !matches!(value, MaybeUndefined::Undefined) {
            return Err(async_graphql::Error::new("JSON null flag cannot be combined with a value"));
        }
        return Ok(Set(Some(Value::Null)));
    }
    optional(value, |v| Ok(v.0))
}
