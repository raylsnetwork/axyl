// SPDX-License-Identifier: BUSL-1.1
//! Worker components to create and sync batches.

mod batch_fetcher;
mod network;
mod worker;
pub use network::{
    admission_classes, WorkerNetwork, WorkerNetworkHandle, WorkerRequest, WorkerResponse,
    MAX_SUBMIT_TXNS_ENTRIES,
};
pub mod quorum_waiter;

pub mod metrics;

pub use crate::{
    network::{
        error::WorkerNetworkError,
        handler::RequestHandler,
        message::{WorkerGossip, WorkerRPCError},
    },
    worker::{new_worker, Worker, CHANNEL_CAPACITY},
};

/// The number of shutdown receivers to create on startup. We need one per component loop.
pub const NUM_SHUTDOWN_RECEIVERS: u64 = 26;

#[cfg(any(test, feature = "test-utils"))]
pub mod test_utils;

/// Anchor for the dev-dependencies that only this crate's own test and bench
/// targets consume; without it, lib-test builds warn that they are unused.
#[cfg(test)]
mod clippy {
    use rayls_consensus_worker as _;
}
