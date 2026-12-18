//! Messages sent between workers.

use rayls_consensus_network::{
    admission::{AdmissionClass, ClassValues},
    PeerExchangeMap, RLMessage,
};
use rayls_infrastructure_config::SyncConfig;
use rayls_infrastructure_types::{Batch, BlockHash, Bytes, SealedBatch};
use serde::{Deserialize, Serialize};

/// Worker messages on the gossip network.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum WorkerGossip {
    /// A new batch is available by digest.
    Batch(BlockHash),
    /// Transactions published so a committee member can include them in a batch.
    ///
    /// `Vec<Bytes>` is bcs-identical to `Vec<Vec<u8>>` (each element is a length-prefixed byte run
    /// either way), so this is not a wire-shape change: un-upgraded peers decode it unchanged.
    Txn(Vec<Bytes>),
}

/// The classes the worker network admits, with their values from `sync_config`.
///
/// Handed to the worker swarm when it is built. A new class adds its entry here, the
/// requests it covers in `WorkerRequest::admission_class`, and a busy answer on
/// `WorkerResponse`, after every variant older nodes know.
pub fn admission_classes(sync_config: &SyncConfig) -> Vec<(AdmissionClass, ClassValues)> {
    vec![(
        AdmissionClass::ReportedBatches,
        ClassValues {
            jobs_per_peer: sync_config.max_report_batch_jobs_per_peer,
            jobs_others: sync_config.max_report_batch_jobs_others,
        },
    )]
}

impl RLMessage for WorkerRequest {
    fn peer_exchange_msg(&self) -> Option<PeerExchangeMap> {
        match self {
            Self::PeerExchange { peers } => Some(peers.clone()),
            _ => None,
        }
    }

    fn admission_class(&self) -> Option<AdmissionClass> {
        match self {
            Self::ReportBatch { .. } => Some(AdmissionClass::ReportedBatches),
            _ => None,
        }
    }
}
impl RLMessage for WorkerResponse {
    fn peer_exchange_msg(&self) -> Option<PeerExchangeMap> {
        None
    }

    fn busy() -> Option<Self> {
        Some(Self::Busy)
    }
}

/// Requests from Worker.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum WorkerRequest {
    /// Send a new batch to a peer.
    ReportBatch {
        /// The sealed batch that this worker is reporting.
        sealed_batch: SealedBatch,
    },
    /// Request batches by digest from a peer.
    RequestBatches {
        /// The digests of the requested batches.
        batch_digests: Vec<BlockHash>,
        /// Maximum expected response size.
        max_response_size: usize,
    },
    /// Exchange peer information.
    ///
    /// This "request" is sent to peers when this node disconnects
    /// due to excess peers. The peer exchange is intended to support
    /// discovery.
    PeerExchange {
        /// The peer information being exchanged.
        peers: PeerExchangeMap,
    },
    /// Forward transactions directly to the committee member that owns their senders' slots.
    ///
    /// Appended last: bcs is positional, so this is wire-safe as long as un-upgraded peers never
    /// receive it. Senders gate it on the `SenderAffinityLoadBalancing` fork and otherwise publish
    /// on the txn gossip topic. `Bytes` is bcs-identical to `Vec<u8>` (both a length-prefixed byte
    /// run).
    SubmitTxns {
        /// The forwarded transactions as encoded bytes: sender-contiguous, nonce-ascending runs so
        /// each sender's chain pools in order from one message.
        transactions: Vec<Bytes>,
    },
}

impl From<PeerExchangeMap> for WorkerRequest {
    fn from(value: PeerExchangeMap) -> Self {
        Self::PeerExchange { peers: value }
    }
}

/// Response to worker requests.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum WorkerResponse {
    /// Status 200 response when a peer accepts a proposed batch.
    ReportBatch,
    /// Provided the requested batches.
    RequestBatches(Vec<Batch>),
    /// Exchange peer information.
    PeerExchange {
        /// The peer information being exchanged.
        peers: PeerExchangeMap,
    },
    /// RPC error while handling request.
    ///
    /// This is an application-layer error response.
    Error(WorkerRPCError),
    /// The ack for [`WorkerRequest::SubmitTxns`], listing the hashes the owner rejected as stale.
    ///
    /// Appended after `Error`: bcs encodes the variant index positionally, so inserting before
    /// `Error` would shift its index and break error decoding against un-upgraded peers on every
    /// RPC path. Everything not listed was accepted or already known, so the sender stops
    /// re-forwarding only the stale hashes.
    SubmitTxns {
        /// Hashes the owner rejected as nonce-too-low (already executed).
        stale: Vec<BlockHash>,
    },
    /// Too many jobs are running, so ask another peer and retry later.
    /// Appended, so the older variants keep their BCS indexes.
    Busy,
}

impl WorkerResponse {
    /// Returns `true` if the response is an application-layer error.
    pub fn is_err(&self) -> bool {
        matches!(self, WorkerResponse::Error(_) | WorkerResponse::Busy)
    }
}

impl From<WorkerRPCError> for WorkerResponse {
    fn from(value: WorkerRPCError) -> Self {
        Self::Error(value)
    }
}

/// Application-layer error returned while handling a worker request.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct WorkerRPCError(pub String);

impl From<PeerExchangeMap> for WorkerResponse {
    fn from(value: PeerExchangeMap) -> Self {
        Self::PeerExchange { peers: value }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rayls_infrastructure_types::{encode, try_decode};

    #[test]
    fn worker_response_error_keeps_bcs_index_3() {
        // Appending SubmitTxns AFTER Error must not shift Error's positional bcs discriminant: an
        // un-upgraded peer decodes Error (index 3) on every RPC error path, so a shift breaks error
        // decoding across versions.
        let err = WorkerResponse::Error(WorkerRPCError("boom".into()));
        assert_eq!(encode(&err)[0], 3, "Error must stay bcs variant index 3");
        assert_eq!(
            encode(&WorkerResponse::SubmitTxns { stale: vec![] })[0],
            4,
            "SubmitTxns is appended last, at index 4"
        );

        // Error round-trips as itself, not misread as SubmitTxns.
        let decoded: WorkerResponse = try_decode(&encode(&err)).unwrap();
        assert!(matches!(decoded, WorkerResponse::Error(WorkerRPCError(s)) if s == "boom"));
    }

    #[test]
    fn worker_response_busy_is_appended_last() {
        // BCS writes the variant index first; appending Busy leaves every older index unchanged.
        assert_eq!(encode(&WorkerResponse::Busy)[0], 5, "Busy is appended last, at index 5");
        assert_eq!(encode(&WorkerResponse::Error(WorkerRPCError("boom".into())))[0], 3);
        assert_eq!(encode(&WorkerResponse::SubmitTxns { stale: vec![] })[0], 4);
        assert_eq!(WorkerResponse::busy(), Some(WorkerResponse::Busy));
        assert!(WorkerResponse::Busy.is_err());
    }

    /// Only reported batches take a job permit: each one recovers every signer it carries.
    #[test]
    fn only_report_batch_takes_an_admission_permit() {
        let report = WorkerRequest::ReportBatch { sealed_batch: Batch::default().seal_slow() };
        assert_eq!(report.admission_class(), Some(AdmissionClass::ReportedBatches));
        assert_eq!(report.response_admission_class(), None, "the answer is tiny");

        let unbounded = [
            WorkerRequest::RequestBatches { batch_digests: vec![], max_response_size: 0 },
            WorkerRequest::PeerExchange { peers: PeerExchangeMap::default() },
            WorkerRequest::SubmitTxns { transactions: vec![] },
        ];
        for request in unbounded {
            assert_eq!(request.admission_class(), None, "{request:?} takes no job permit");
            assert_eq!(request.response_admission_class(), None);
        }
    }

    #[test]
    fn admission_classes_take_the_report_batch_limits() {
        let sync_config = SyncConfig::default();
        let classes = admission_classes(&sync_config);
        assert_eq!(classes.len(), 1);
        let (class, values) = &classes[0];
        assert_eq!(*class, AdmissionClass::ReportedBatches);
        assert_eq!(values.jobs_per_peer, sync_config.max_report_batch_jobs_per_peer);
        assert_eq!(values.jobs_others, sync_config.max_report_batch_jobs_others);
    }

    /// Pins `Vec<Bytes>` to the `Vec<Vec<u8>>` bytes an un-upgraded peer emits and expects.
    #[test]
    fn worker_gossip_txn_payload_is_bcs_identical_to_vec_vec_u8() {
        let vecs: Vec<Vec<u8>> = vec![vec![1, 2, 3], vec![], vec![4; 300]];
        let bytes: Vec<Bytes> = vecs.iter().cloned().map(Bytes::from).collect();
        assert_eq!(encode(&bytes), encode(&vecs));

        let gossip = WorkerGossip::Txn(bytes);
        let mut old_wire = vec![1u8]; // Txn is bcs variant index 1
        old_wire.extend(encode(&vecs));
        assert_eq!(encode(&gossip), old_wire);
        let decoded: WorkerGossip = try_decode(&old_wire).unwrap();
        assert_eq!(decoded, gossip);
    }

    #[test]
    fn worker_request_submit_txns_is_appended_last() {
        assert_eq!(encode(&WorkerRequest::SubmitTxns { transactions: vec![] })[0], 3);
    }
}
