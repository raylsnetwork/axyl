//! Unit tests for network types.rs

use super::{
    dnsaddr_entry_matches, CappedDebug, ConnectionPath, Endpoint, NodeRecord, Transport,
    LOGGED_VALUE_MAX_BYTES,
};
use crate::common::create_multiaddr;
use libp2p::{core::ConnectedPoint, Multiaddr, PeerId};
use rayls_infrastructure_config::KeyConfig;
use rayls_infrastructure_types::{BlsKeypair, BlsSigner};

/// A `_dnsaddr` TXT entry terminating at the anchored peer is accepted whether it is a relay
/// circuit (public view) or a direct address (the `MULTI_LISTEN` private view).
#[test]
fn dnsaddr_entry_matches_accepts_circuit_and_direct_to_expected_peer() {
    let relay = PeerId::random();
    let dst = PeerId::random();
    let circuit: Multiaddr =
        format!("/ip4/127.0.0.1/udp/50000/quic-v1/p2p/{relay}/p2p-circuit/p2p/{dst}")
            .parse()
            .expect("valid circuit multiaddr");
    let direct: Multiaddr = format!("/ip4/127.0.0.1/udp/40000/quic-v1/p2p/{dst}")
        .parse()
        .expect("valid direct multiaddr");
    assert!(dnsaddr_entry_matches(&circuit, &dst));
    assert!(dnsaddr_entry_matches(&direct, &dst));
}

/// A poisoned zone must not be able to point the entry at some other peer -- including at the
/// relay hop itself -- so anything terminating anywhere but the anchored peer is rejected.
#[test]
fn dnsaddr_entry_matches_rejects_wrong_destination() {
    let relay = PeerId::random();
    let dst = PeerId::random();
    let other = PeerId::random();
    let circuit: Multiaddr =
        format!("/ip4/127.0.0.1/udp/50000/quic-v1/p2p/{relay}/p2p-circuit/p2p/{dst}")
            .parse()
            .expect("valid circuit multiaddr");
    assert!(!dnsaddr_entry_matches(&circuit, &other), "terminates at a different peer");
    assert!(!dnsaddr_entry_matches(&circuit, &relay), "the hop is not the destination");
    let no_peer: Multiaddr =
        "/ip4/127.0.0.1/udp/50000/quic-v1".parse().expect("valid multiaddr without /p2p");
    assert!(!dnsaddr_entry_matches(&no_peer, &dst), "no destination at all");
}

#[test]
fn test_node_record() {
    let multiaddr = create_multiaddr(None);
    let bls_keypair = BlsKeypair::generate(&mut rand::rng());
    let pubkey = *bls_keypair.public();
    let key_config = KeyConfig::new_with_testing_key(bls_keypair);

    // build a valid node record
    let node_record =
        NodeRecord::build(key_config.primary_network_public_key(), multiaddr, |data| {
            key_config.request_signature_direct(data)
        });
    assert!(node_record.clone().verify(&pubkey).is_ok());

    // assert returned values match
    assert!(node_record.verify(&pubkey).is_ok());

    // assert incorrect pubkey fails
    let bad_keypair = BlsKeypair::generate(&mut rand::rng());
    assert!(node_record.verify(bad_keypair.public()).is_err());
}

/// Classification covers all four endpoint shapes: an outbound circuit and an inbound circuit are
/// `Circuit` (the inbound marker sits on the local address, its send-back address is a bare
/// `/p2p`), a direct leg to a known relay is `RelayDirect`, and a direct connection to anything
/// else is `DirectNonRelay`.
#[test]
fn test_connection_path_classification() {
    let relay = PeerId::random();
    let dst = PeerId::random();
    let src = PeerId::random();
    let relay_leg: Multiaddr =
        format!("/ip4/127.0.0.1/udp/4001/quic-v1/p2p/{relay}").parse().unwrap();
    let outbound_circuit: Multiaddr =
        format!("/ip4/127.0.0.1/udp/4001/quic-v1/p2p/{relay}/p2p-circuit/p2p/{dst}")
            .parse()
            .unwrap();

    // outbound circuit: the dial address carries the marker and names the relay
    let dialed = ConnectedPoint::Dialer {
        address: outbound_circuit,
        role_override: libp2p::core::Endpoint::Dialer,
        port_use: libp2p::core::transport::PortUse::Reuse,
    };
    assert_eq!(
        ConnectionPath::classify(&dialed, false),
        ConnectionPath::Circuit {
            relay: Some(relay),
            relay_endpoint: Some(Endpoint {
                addr: "127.0.0.1:4001".parse().unwrap(),
                transport: Transport::Quic,
            }),
        }
    );

    // inbound circuit: the marker is on the local (listen) address; send-back is a bare /p2p
    let inbound = ConnectedPoint::Listener {
        local_addr: format!("/ip4/127.0.0.1/udp/4001/quic-v1/p2p/{relay}/p2p-circuit")
            .parse()
            .unwrap(),
        send_back_addr: format!("/p2p/{src}").parse().unwrap(),
    };
    assert_eq!(
        ConnectionPath::classify(&inbound, false),
        ConnectionPath::Circuit {
            relay: Some(relay),
            relay_endpoint: Some(Endpoint {
                addr: "127.0.0.1:4001".parse().unwrap(),
                transport: Transport::Quic,
            }),
        }
    );

    // direct leg to a registered relay vs a direct connection to a non-relay peer
    let direct = ConnectedPoint::Dialer {
        address: relay_leg,
        role_override: libp2p::core::Endpoint::Dialer,
        port_use: libp2p::core::transport::PortUse::Reuse,
    };
    assert_eq!(
        ConnectionPath::classify(&direct, true),
        ConnectionPath::RelayDirect {
            endpoint: Some(Endpoint {
                addr: "127.0.0.1:4001".parse().unwrap(),
                transport: Transport::Quic
            }),
        }
    );
    assert_eq!(
        ConnectionPath::classify(&direct, false),
        ConnectionPath::DirectNonRelay {
            endpoint: Some(Endpoint {
                addr: "127.0.0.1:4001".parse().unwrap(),
                transport: Transport::Quic
            }),
        }
    );
}

/// A value whose `Debug` form fits the cap is logged unchanged.
#[test]
fn capped_debug_keeps_a_short_value() {
    let value = vec![1u8, 2, 3];
    assert_eq!(format!("{:?}", CappedDebug(&value)), format!("{value:?}"));
}

/// A longer value is cut at the cap, on a character boundary, and marked as cut.
#[test]
fn capped_debug_cuts_a_long_value() {
    // 'é' is two bytes, so the cap falls inside a character
    let value = "é".repeat(LOGGED_VALUE_MAX_BYTES);
    let logged = format!("{:?}", CappedDebug(&value));
    let kept = logged.strip_suffix("...").expect("a cut value ends with ...");
    assert!(kept.len() <= LOGGED_VALUE_MAX_BYTES);
    assert!(kept.len() > LOGGED_VALUE_MAX_BYTES - 2);
    assert!(format!("{value:?}").starts_with(kept));
}
