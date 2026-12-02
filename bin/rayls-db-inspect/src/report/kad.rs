// SPDX-License-Identifier: BUSL-1.1
//! `kad-records`: the node records each node has persisted in its kad store, per node, with no
//! cross-node verdict.
//!
//! These are the rows a node preloads into its dial table at startup. Each is decoded and checked
//! the way the node checks it (BLS signature by the key the record is stored under, publisher
//! matching the record's network key), and every address the node cannot dial is flagged.

use crate::{node_db::NodeDb, view::hex};
use rayls_consensus_network::{
    kad::KadRecord,
    types::{is_dialable, NodeRecord},
    PeerId,
};
use rayls_infrastructure_storage::tables::{KadRecords, KadWorkerRecords};
use rayls_infrastructure_types::{try_decode, try_decode_key, BlockHash, BlsPublicKey};
use serde::Serialize;
use std::time::UNIX_EPOCH;

#[derive(Debug, Serialize)]
pub struct KadRecordsReport {
    pub nodes: Vec<KadNodeView>,
}

#[derive(Debug, Serialize)]
pub struct KadNodeView {
    pub node: String,
    pub path: String,
    /// Primary-network records first, then worker-network ones, each in table order.
    pub records: Vec<KadRecordView>,
}

/// Which swarm's kad store a row comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum KadNetwork {
    Primary,
    Worker,
}

impl KadNetwork {
    pub fn word(self) -> &'static str {
        match self {
            Self::Primary => "primary",
            Self::Worker => "worker",
        }
    }
}

/// One stored kad record, decoded as far as it goes.
#[derive(Debug, Serialize)]
pub struct KadRecordView {
    pub network: KadNetwork,
    /// The row's key in the table, as hex: identifies a row that does not decode.
    pub row_key: String,
    /// The record key: the publisher's BLS public key, as hex.
    pub bls_key: String,
    /// The network key's peer id, from the decoded node record.
    pub peer_id: Option<String>,
    /// Unix seconds the publisher stamped on its record (newer outranks older).
    pub timestamp: Option<u64>,
    pub addrs: Vec<String>,
    /// The addresses the node drops before dialing: an unspecified IP (`0.0.0.0`, `::`), which
    /// the transport refuses, or a bare `/p2p/<id>`, which names no transport.
    pub undialable_addrs: Vec<String>,
    /// At least one address survives that filter, so the node has something of the record's own
    /// to dial. Without it the node falls back to the peer's configured address, if it has one.
    pub dialable: bool,
    /// The BLS signature verifies under the key the record is stored under.
    pub signature_ok: bool,
    /// The peer libp2p recorded as publisher.
    pub publisher: Option<String>,
    /// The publisher is the peer the record's network key names, as the node requires.
    pub publisher_ok: bool,
    /// Unix seconds the record expires at, if it does.
    pub expires: Option<u64>,
    /// Why the row could not be decoded, when it could not.
    pub error: Option<String>,
}

impl KadRecordView {
    /// Whether the row passes the node's record checks (it decodes, the signature verifies under
    /// the stored key, the publisher matches the network key). The node also skips its own record
    /// and banned peers when loading, which this report cannot tell.
    pub fn valid(&self) -> bool {
        self.error.is_none() && self.signature_ok && self.publisher_ok
    }

    fn of(network: KadNetwork, key: &[u8], bytes: &[u8]) -> Self {
        let mut view = Self {
            network,
            row_key: try_decode_key::<BlockHash>(key).map_or_else(|_| hex(key), hex),
            bls_key: String::new(),
            peer_id: None,
            timestamp: None,
            addrs: Vec::new(),
            undialable_addrs: Vec::new(),
            dialable: false,
            signature_ok: false,
            publisher: None,
            publisher_ok: false,
            expires: None,
            error: None,
        };
        // the table's value is the encoded record bytes, stored as an encoded `Vec<u8>`
        let record =
            match try_decode::<Vec<u8>>(bytes).and_then(|inner| try_decode::<KadRecord>(&inner)) {
                Ok(record) => record,
                Err(e) => {
                    view.error = Some(format!("kad record: {e}"));
                    return view;
                }
            };
        view.bls_key = hex(record.key());
        view.publisher = record.publisher().map(|p| p.to_string());
        view.expires =
            record.expires().and_then(|t| t.duration_since(UNIX_EPOCH).ok()).map(|d| d.as_secs());

        let node_record = match try_decode::<NodeRecord>(record.value()) {
            Ok(node_record) => node_record,
            Err(e) => {
                view.error = Some(format!("node record: {e}"));
                return view;
            }
        };
        let peer_id: PeerId = node_record.info.pubkey.clone().into();
        view.peer_id = Some(peer_id.to_string());
        view.timestamp = Some(node_record.info.timestamp);
        // the rule the node's dial list applies (`PeerManager::dial_addrs`)
        let (dialable, undialable): (Vec<_>, Vec<_>) =
            node_record.info.multiaddrs.iter().partition(|a| is_dialable(a));
        view.addrs = node_record.info.multiaddrs.iter().map(|a| a.to_string()).collect();
        view.undialable_addrs = undialable.iter().map(|a| a.to_string()).collect();
        view.dialable = !dialable.is_empty();
        view.publisher_ok = record.publisher() == Some(peer_id);
        match BlsPublicKey::from_literal_bytes(record.key()) {
            Ok(key) => view.signature_ok = node_record.verify(&key).is_ok(),
            Err(e) => view.error = Some(format!("record key is not a BLS key: {e:?}")),
        }
        view
    }
}

pub fn kad_records(nodes: &[NodeDb]) -> eyre::Result<KadRecordsReport> {
    let mut views = Vec::with_capacity(nodes.len());
    for node in nodes {
        let primary = node.raw_rows::<KadRecords>()?;
        let worker = node.raw_rows::<KadWorkerRecords>()?;
        let records = primary
            .iter()
            .map(|(k, v)| KadRecordView::of(KadNetwork::Primary, k, v))
            .chain(worker.iter().map(|(k, v)| KadRecordView::of(KadNetwork::Worker, k, v)))
            .collect();
        views.push(KadNodeView {
            node: node.label.clone(),
            path: node.path.display().to_string(),
            records,
        });
    }
    Ok(KadRecordsReport { nodes: views })
}
