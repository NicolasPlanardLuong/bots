//! Async Rust client for the Revolut X (`revx`) REST API.

mod client;
mod error;
mod types;

pub use client::{Client, ClientConfig, sign_payload};
pub use error::{Error, ErrorKind};
pub use types::*;
