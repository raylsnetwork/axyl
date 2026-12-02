// SPDX-License-Identifier: BUSL-1.1
//! `kad-records`: stored node records are decoded and checked the way the node checks them, and
//! an address the node would not dial is flagged by the node's own rule.

#![allow(unused_crate_dependencies)]

mod common;

use common::*;
use libp2p::kad::{Record, RecordKey};
use rayls_consensus_network::{
    kad::KadRecord,
    types::{NetworkInfo, NodeRecord},
    Multiaddr, PeerId,
};
use rayls_db_inspect::{
    node_db::{NodeDb, OpenOptions},
    render::render,
    report::{
        kad::{kad_records, KadNetwork},
        Report,
    },
    view::hex,
};
use rayls_infrastructure_storage::{
    mem_db::MemDatabase,
    tables::{KadRecords, KadWorkerRecords},
};
use rayls_infrastructure_types::{encode, now, BlockHash, Database as _, Signer as _};
use rayls_testing_test_utils::AuthorityFixture;

/// A stored row the way `KadStore::put` writes it: the libp2p record in its persisted shadow form.
fn kad_row(key: &[u8], value: Vec<u8>, publisher: Option<PeerId>) -> Vec<u8> {
    let record = Record { key: RecordKey::new(&key), value, publisher, expires: None };
    encode(&KadRecord::from(record))
}

/// A record signed by `who` carrying `addrs`, which `NodeRecord::build` (one address) can't make.
fn signed_record(who: &AuthorityFixture<MemDatabase>, addrs: Vec<Multiaddr>) -> NodeRecord {
    let info = NetworkInfo {
        pubkey: who.primary_network_public_key(),
        multiaddrs: addrs,
        timestamp: now(),
    };
    let signature = who.keypair().sign(&encode(&info));
    NodeRecord { info, signature }
}

#[test]
fn lists_records_and_flags_undialable_and_invalid() {
    let fx = Fixture::new();
    let authorities = fx.authorities();
    let (a, b, c, d) = (authorities[0], authorities[1], authorities[2], authorities[3]);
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

    // c: an unspecified address beside a good one, so the node still has something to dial
    let c_peer: PeerId = c.primary_network_public_key().into();
    let c_good: Multiaddr = "/ip4/10.0.0.3/udp/49101/quic-v1".parse().unwrap();
    let c_record =
        signed_record(c, vec!["/ip4/0.0.0.0/udp/49101/quic-v1".parse().unwrap(), c_good.clone()]);
    // d: only the bare identity an outbound-only node publishes, which names no transport
    let d_peer: PeerId = d.primary_network_public_key().into();
    let d_record =
        signed_record(d, vec![Multiaddr::empty().with(libp2p::multiaddr::Protocol::P2p(d_peer))]);

    let node = SeededNode::new(|db| {
        let rows = [
            (1u8, kad_row(a_key.as_ref(), encode(&a_record), Some(a_peer))),
            // b's record stored under a's key: the signature does not verify
            (2, kad_row(a_key.as_ref(), encode(&b_record), Some(b_peer))),
            // a valid record relayed with the wrong publisher
            (3, kad_row(b_key.as_ref(), encode(&b_record), Some(a_peer))),
            (4, kad_row(c.primary_public_key().as_ref(), encode(&c_record), Some(c_peer))),
            (5, kad_row(d.primary_public_key().as_ref(), encode(&d_record), Some(d_peer))),
            // a's 0.0.0.0-only record relayed under the wrong publisher: invalid, so never
            // loaded, and not counted as undialable
            (6, kad_row(a_key.as_ref(), encode(&a_record), Some(b_peer))),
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
    assert_eq!(records.len(), 8);

    let unspecified_only = &records[0];
    assert_eq!(unspecified_only.network, KadNetwork::Primary);
    assert_eq!(unspecified_only.bls_key, hex(a_key.as_ref()));
    assert_eq!(unspecified_only.peer_id, Some(a_peer.to_string()));
    assert!(!unspecified_only.dialable);
    assert_eq!(unspecified_only.undialable_addrs, unspecified_only.addrs);
    assert!(unspecified_only.valid(), "a 0.0.0.0 record is still a valid record");

    assert!(!records[1].signature_ok, "signed by b, stored under a's key");
    assert!(!records[1].valid());
    assert!(records[2].signature_ok);
    assert!(!records[2].publisher_ok, "relayed under the wrong publisher");

    let mixed = &records[3];
    assert!(mixed.valid() && mixed.dialable, "a good address beside 0.0.0.0 is still dialed");
    assert_eq!(mixed.undialable_addrs, vec!["/ip4/0.0.0.0/udp/49101/quic-v1".to_owned()]);

    let identity_only = &records[4];
    assert!(identity_only.valid() && !identity_only.dialable, "a bare /p2p names no transport");

    let relayed = &records[5];
    assert!(!relayed.valid() && !relayed.dialable, "invalid, with only 0.0.0.0");

    let worker = &records[6];
    assert_eq!(worker.network, KadNetwork::Worker);
    assert!(worker.valid() && worker.dialable && worker.undialable_addrs.is_empty());
    assert_eq!(worker.addrs, vec![dialable.to_string()]);

    let garbage = &records[7];
    assert!(garbage.error.is_some(), "a row that does not decode is reported, not fatal");
    assert_eq!(garbage.row_key, hex(BlockHash::repeat_byte(10)), "named by its table key");

    let text = render(&Report::KadRecords(report));
    println!("{text}");
    // undialable: a (0.0.0.0 only) and d (bare /p2p); c has a good address beside its 0.0.0.0,
    // and the relayed copy of a's record is invalid, so it counts as invalid only
    assert!(text.contains("records=8 undialable=2 invalid=4"), "{text}");
    assert!(text.contains("0.0.0.0/udp/49101/quic-v1 (undialable)"), "{text}");
    assert_eq!(text.matches("NOTHING DIALABLE").count(), 2, "{text}");
    assert!(text.contains("NO (signature)") && text.contains("NO (publisher)"), "{text}");
    assert!(text.contains("row 0x0a0a0a0a0a0a0a0a.."), "{text}");
}

#[test]
fn empty_kad_store_lists_nothing() {
    let node = SeededNode::new(|_| {});
    let db = NodeDb::open(&node.datadir(), &OpenOptions::default()).unwrap();
    let report = kad_records(std::slice::from_ref(&db)).unwrap();
    assert!(report.nodes[0].records.is_empty());
    assert!(render(&Report::KadRecords(report)).contains("  none"));
}
