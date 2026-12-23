pub mod auth;
mod block_store;
pub mod bootstrap;
pub mod checksum;
pub mod config;
pub mod db;
pub mod engine;
pub mod limits;
pub mod model;
pub mod s3;
pub mod telegram;

mod packing;
mod request_error;
pub(crate) mod transfer;

/// Keep the display chain on one escaped log line, without a backtrace.
/// Transport adapters remove credentials and response bodies at the source.
pub(crate) fn diagnostic(error: &anyhow::Error) -> impl tracing::Value {
    tracing::field::debug(format!("{error:#}"))
}
