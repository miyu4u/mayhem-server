use async_graphql::{Error, ErrorExtensions};
use mayhem_broker::{BrokerError, StoreError};

pub(super) fn unavailable() -> Error {
    coded("Service unavailable", "UNAVAILABLE")
}

pub(super) fn public_error(error: BrokerError) -> Error {
    match error {
        BrokerError::InvalidInput
        | BrokerError::CursorExpired
        | BrokerError::Store(StoreError::InvalidInput) => coded("Invalid input", "BAD_USER_INPUT"),
        BrokerError::ScopeDenied
        | BrokerError::GrantDenied
        | BrokerError::SessionRequired
        | BrokerError::Store(StoreError::NotFound) => coded("Forbidden", "FORBIDDEN"),
        BrokerError::Store(
            StoreError::StaleIncarnation
            | StoreError::InactiveSession
            | StoreError::VersionConflict,
        ) => coded("Session conflict", "CONFLICT"),
        _ => unavailable(),
    }
}

fn coded(message: &'static str, code: &'static str) -> Error {
    Error::new(message).extend_with(|_, extensions| extensions.set("code", code))
}
