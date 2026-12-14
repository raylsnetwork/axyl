use rayls_consensus_network::{error::NetworkError, Penalty};
use rayls_infrastructure_types::{BatchValidationError, BcsError};
use tokio::time::error::Elapsed;

/// Result alias for results that possibly return [`WorkerNetworkError`].
pub(crate) type WorkerNetworkResult<T> = Result<T, WorkerNetworkError>;

/// Core error variants when executing the output from consensus and extending the canonical block.
#[derive(Debug, thiserror::Error)]
pub enum WorkerNetworkError {
    /// Error decoding with bcs.
    #[error("Failed to decode gossip message: {0}")]
    Decode(#[from] BcsError),
    /// Batch validation error occured.
    #[error("Failed batch validation: {0}")]
    BatchValidation(#[from] BatchValidationError),
    /// The batch reporter is not in the current committee.
    #[error("Batch reported from outside committee.")]
    NonCommitteeBatch,
    /// Internal error occurred.
    #[error("Internal error: {0}")]
    Internal(String),
    /// A network request timed out.
    #[error("Network request timed out")]
    Timeout(#[from] Elapsed),
    /// Network error.
    #[error("Network error occured: {0}")]
    Network(#[from] NetworkError),
    /// The peer's request is invalid.
    #[error("{0}")]
    InvalidRequest(String),
    /// Invalid topic- something was published to the wrong topic.
    #[error("Gossip was published to the wrong topic")]
    InvalidTopic,
}

impl From<WorkerNetworkError> for Option<Penalty> {
    fn from(val: WorkerNetworkError) -> Self {
        //
        // explicitly match every error type to ensure penalties are updated with changes
        //
        match val {
            WorkerNetworkError::BatchValidation(batch_validation_error) => {
                match batch_validation_error {
                    // mild
                    BatchValidationError::CanonicalChain { .. } => Some(Penalty::Mild),
                    // medium
                    BatchValidationError::InvalidEpoch { .. }
                    | BatchValidationError::InvalidTx4844(_) => Some(Penalty::Medium),
                    // severe
                    BatchValidationError::RecoverTransaction(_, _) => Some(Penalty::Severe),
                    // fatal
                    BatchValidationError::EmptyBatch
                    | BatchValidationError::InvalidBaseFee { .. }
                    | BatchValidationError::InvalidWorkerId { .. }
                    | BatchValidationError::InvalidDigest
                    | BatchValidationError::GasOverflow
                    | BatchValidationError::CalculateMaxPossibleGas
                    | BatchValidationError::HeaderMaxGasExceedsGasLimit { .. }
                    | BatchValidationError::HeaderTransactionBytesExceedsMax(_)
                    | BatchValidationError::TooManyTransactions { .. } => Some(Penalty::Fatal),
                    // local failure, not the peer's fault
                    BatchValidationError::Internal(_) => None,
                }
            }
            WorkerNetworkError::InvalidRequest(_) => Some(Penalty::Mild),
            // may occur at epoch boundaries
            WorkerNetworkError::NonCommitteeBatch => Some(Penalty::Medium),
            // fatal
            WorkerNetworkError::InvalidTopic | WorkerNetworkError::Decode(_) => {
                Some(Penalty::Fatal)
            }
            // ignore
            WorkerNetworkError::Timeout(_)
            | WorkerNetworkError::Network(_)
            | WorkerNetworkError::Internal(_) => None,
        }
    }
}
