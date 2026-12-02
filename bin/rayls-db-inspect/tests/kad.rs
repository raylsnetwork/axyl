// SPDX-License-Identifier: BUSL-1.1
//! `kad-records`: stored node records are decoded and checked the way the node checks them, and
//! an unspecified address is flagged.

#![allow(unused_crate_dependencies)]

mod common;

use common::*;
use libp2p::kad::{Record, RecordKey};
use rayls_consensus_network::{kad::KadRecord, types::NodeRecord, Multiaddr, PeerId};
use rayls_db_inspect::{
    node_db::{NodeDb, OpenOptions},
    render::render,
    report::{
        kad::{kad_records, KadNetwork},
        Report,
    },
    view::hex,
};
use rayls_infrastructure_storage::tables::{KadRecords, KadWorkerRecords};
use rayls_infrastructure_types::{encode, BlockHash, Database as _, Signer as _};

/// A stored row the way `KadStore::put` writes it: the libp2p record in its persisted shadow form.
fn kad_row(key: &[u8], value: Vec<u8>, publisher: Option<PeerId>) -> Vec<u8> {
    let record = Record { key: RecordKey::new(&key), value, publisher, expires: None };
    encode(&KadRecord::from(record))
}

#[test]
fn lists_records_and_flags_unspecified_and_invalid() {
    let fx = Fixture::new();
    let authorities = fx.authorities();
    let (a, b) = (authorities[0], authorities[1]);
    let a_peer: PeerId = a.primary_network_public_key().into();
    let b_peer: PeerId = b.primary_network_public_key().into();
    let a_key = a.primary_public_key();
    let b_key = b.primary_public_key();

    // a published its listen address; b published a dialable one
    let unspecified: Multiaddr = "/ip4/0.0.0.0/udp/49101/quic-v1".parse().unwrap();
    let dialable: Multiaddr = "/ip4/10.0.0.2/udp/49101/quic-v1".parse().unwrap();
    let a_record = NodeRecord::build(a.primary_network_public_key(), unspecified, |data| {
        a.keypair().sign(data)
    });
    let b_record = NodeRecord::build(b.primary_network_public_key(), dialable.clone(), |data| {
        b.keypair().sign(data)
    });

    let node = SeededNode::new(|db| {
        let rows = [
            (1u8, kad_row(a_key.as_ref(), encode(&a_record), Some(a_peer))),
            // b's record stored under a's key: the signature does not verify
            (2, kad_row(a_key.as_ref(), encode(&b_record), Some(b_peer))),
            // a valid record relayed with the wrong publisher
            (3, kad_row(b_key.as_ref(), encode(&b_record), Some(a_peer))),
        ];
        for (i, row) in rows {
            db.insert::<KadRecords>(&BlockHash::repeat_byte(i), &row).unwrap();
        }
        let worker = kad_row(b_key.as_ref(), encode(&b_record), Some(b_peer));
        db.insert::<KadWorkerRecords>(&BlockHash::repeat_byte(9), &worker).unwrap();
        db.insert::<KadWorkerRecords>(&BlockHash::repeat_byte(10), &vec![0xff; 3]).unwrap();
    });

    let db = NodeDb::open(&node.datadir(), &OpenOptions::default()).unwrap();
    let report = kad_records(std::slice::from_ref(&db)).unwrap();
    let records = &report.nodes[0].records;
    assert_eq!(records.len(), 5);

    let unspecified_row = &records[0];
    assert_eq!(unspecified_row.network, KadNetwork::Primary);
    assert_eq!(unspecified_row.bls_key, hex(a_key.as_ref()));
    assert_eq!(unspecified_row.peer_id, Some(a_peer.to_string()));
    assert!(unspecified_row.unspecified);
    assert!(unspecified_row.valid(), "a 0.0.0.0 record is still a valid record");

    assert!(!records[1].signature_ok, "signed by b, stored under a's key");
    assert!(!records[1].valid());
    assert!(records[2].signature_ok);
    assert!(!records[2].publisher_ok, "relayed under the wrong publisher");

    let worker = &records[3];
    assert_eq!(worker.network, KadNetwork::Worker);
    assert!(worker.valid() && !worker.unspecified);
    assert_eq!(worker.addrs, vec![dialable.to_string()]);
    assert!(records[4].error.is_some(), "a row that does not decode is reported, not fatal");

    let text = render(&Report::KadRecords(report));
    assert!(text.contains("records=5 undialable=1 invalid=3"), "{text}");
    assert!(text.contains("UNDIALABLE"), "{text}");
    assert!(text.contains("NO (signature)") && text.contains("NO (publisher)"), "{text}");
}

#[test]
fn empty_kad_store_lists_nothing() {
    let node = SeededNode::new(|_| {});
    let db = NodeDb::open(&node.datadir(), &OpenOptions::default()).unwrap();
    let report = kad_records(std::slice::from_ref(&db)).unwrap();
    assert!(report.nodes[0].records.is_empty());
    assert!(render(&Report::KadRecords(report)).contains("  none"));
}
