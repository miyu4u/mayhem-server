//! Bearer 인증과 MCP 발견·호출 권한.

mod credentials;
mod policy;

pub use credentials::{CredentialError, Credentials};
pub use policy::{AuthenticatedCaller, Resource, ResourceRelation};

#[cfg(test)]
#[path = "mod.spec.rs"]
mod spec;
