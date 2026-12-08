//! Entity columns use `id` for auto-incrementing primary keys, `ref_*_id` for
//! foreign keys, and `*_key` for identifiers assigned by the application.

pub mod crud;
pub mod delivery;
pub mod message;
pub mod resource;
pub mod session;
pub mod subscription;
pub mod workspace;

#[cfg(test)]
#[path = "lib.spec.rs"]
mod spec;