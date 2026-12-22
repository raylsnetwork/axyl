//! Unit tests for the `NetworkBehaviour` connection hooks.

use super::*;
use crate::{
    common::create_multiaddr, peers::ConnectionLimitExceeded, types::NetworkInfo, Penalty,
};
use assert_matches::assert_matches;
use rand::{rngs::StdRng, SeedableRng as _};
use rayls_infrastructure_config::PeerConfig;
use rayls_infrastructure_types::{now, BlsKeypair, NetworkKeypair, NetworkPublicKey};
use std::collections::HashSet;
use tokio::sync::oneshot;

/// Build a `PeerManager` with the default operator config.
fn peer_manager() -> PeerManager {
    PeerManager::new(&PeerConfig::default(), PeerId::random())
}

/// An inbound connection endpoint from `addr`.
fn inbound(addr: &Multiaddr) -> ConnectedPoint {
    ConnectedPoint::Listener { local_addr: create_multiaddr(None), send_back_addr: addr.clone() }
}

/// A connection the manager refuses to track must not reach the application as connected, or the
/// application routes requests to a peer that has no state in `AllPeers`.
#[tokio::test]
async fn refused_registration_is_not_announced_as_connected() {
    let mut manager = peer_manager();
    let addr = create_multiaddr(None);
    let peer_id = PeerId::random();

    // establish, ban, and disconnect so the peer is genuinely banned
    manager.on_connection_established(peer_id, &inbound(&addr), 0);
    manager.process_penalty(peer_id, Penalty::Fatal);
    manager.register_disconnected(&peer_id);
    while manager.poll_events().is_some() {}

    // the ban landed mid-handshake, so the admission gate passed but registration refuses
    manager.on_connection_established(peer_id, &inbound(&addr), 0);

    let mut events = Vec::new();
    while let Some(event) = manager.poll_events() {
        events.push(event);
    }
    assert!(
        !events.iter().any(|e| matches!(e, PeerEvent::PeerConnected(id, _) if *id == peer_id)),
        "announced a peer the manager refused to track: {events:?}"
    );
}

/// Open `count` connections from `peer_id`, as the swarm reports them.
fn open_connections(manager: &mut PeerManager, peer_id: PeerId, count: usize) {
    let addr = create_multiaddr(None);
    for established in 0..count {
        manager.on_connection_established(peer_id, &inbound(&addr), established);
    }
}

/// Ask the manager to admit one more inbound connection from `peer_id`.
fn admit_inbound(manager: &mut PeerManager, peer_id: PeerId) -> Result<(), ConnectionDenied> {
    let addr = create_multiaddr(None);
    manager
        .handle_established_inbound_connection(
            ConnectionId::new_unchecked(0),
            peer_id,
            &addr,
            &addr,
        )
        .map(|_| ())
}

/// A peer that already holds its share of connections is refused another, with a cause the swarm
/// loop can count, and a closed connection makes room again.
#[tokio::test]
async fn inbound_connection_over_the_peer_share_is_refused() {
    let mut manager = peer_manager();
    let share = PeerConfig::default().max_connections_per_peer.get();
    let peer_id = PeerId::random();

    open_connections(&mut manager, peer_id, share - 1);
    admit_inbound(&mut manager, peer_id).expect("room for one more");

    open_connections(&mut manager, peer_id, share);
    let denied = admit_inbound(&mut manager, peer_id).expect_err("the share is full");
    let exceeded = denied.downcast_ref::<ConnectionLimitExceeded>().expect("refused for its share");
    assert_eq!(*exceeded, ConnectionLimitExceeded { important: false, limit: share });

    // A closed connection makes room, and the last one leaves nothing behind.
    let addr = create_multiaddr(None);
    manager.on_connection_closed(peer_id, &inbound(&addr), share - 1);
    admit_inbound(&mut manager, peer_id).expect("a closed connection frees a place");
    manager.on_connection_closed(peer_id, &inbound(&addr), 0);
    assert!(manager.check_connection_limit(&peer_id).is_ok());
}

/// A trusted peer gets the larger share, so the committee is not refused for a reconnect race.
#[tokio::test]
async fn trusted_peer_gets_the_important_share() {
    let mut manager = peer_manager();
    let config = PeerConfig::default();
    let (share, important_share) =
        (config.max_connections_per_peer.get(), config.max_connections_per_important_peer.get());
    assert!(important_share > share, "the important share must be the larger one");
    let bls = *BlsKeypair::generate(&mut StdRng::from_os_rng()).public();
    let pubkey: NetworkPublicKey = NetworkKeypair::generate_ed25519().public().clone().into();
    let trusted: PeerId = pubkey.clone().into();
    let info = NetworkInfo { pubkey, multiaddrs: vec![create_multiaddr(None)], timestamp: now() };
    manager.add_trusted_peer_and_dial(bls, info, oneshot::channel().0);

    open_connections(&mut manager, trusted, share);
    admit_inbound(&mut manager, trusted).expect("a trusted peer is not held to the other share");

    open_connections(&mut manager, trusted, important_share);
    let denied = admit_inbound(&mut manager, trusted).expect_err("the important share is full");
    let exceeded = denied.downcast_ref::<ConnectionLimitExceeded>().expect("refused for its share");
    assert_eq!(*exceeded, ConnectionLimitExceeded { important: true, limit: important_share });
}

/// A relay, or an id named as a circuit hop, gets the other share. A relay never dials this node,
/// and any peer can get an unbound id named as a hop, so being one earns no larger share.
#[tokio::test]
async fn relay_and_hop_candidate_get_the_other_share() {
    let mut manager = peer_manager();
    let share = PeerConfig::default().max_connections_per_peer.get();
    let relay = PeerId::random();
    manager.relay_circuit_established(relay);
    let hop = PeerId::random();
    let circuit: Multiaddr =
        format!("/ip4/10.0.0.1/udp/4001/quic-v1/p2p/{hop}/p2p-circuit/p2p/{}", PeerId::random())
            .parse()
            .expect("circuit address");
    manager.note_relay_hops_from_addrs(&[circuit]);
    assert!(manager.is_relay_hop_candidate(&relay) && manager.is_relay_hop_candidate(&hop));

    for peer in [relay, hop] {
        open_connections(&mut manager, peer, share);
        let denied = admit_inbound(&mut manager, peer).expect_err("held to the other share");
        let exceeded = denied.downcast_ref::<ConnectionLimitExceeded>().expect("refused");
        assert_eq!(*exceeded, ConnectionLimitExceeded { important: false, limit: share });
    }
}

/// A dial that reached the network and got no answer.
fn unreachable(addr: &Multiaddr) -> DialError {
    let timed_out = std::io::Error::new(std::io::ErrorKind::TimedOut, "handshake timed out");
    DialError::Transport(vec![(
        addr.clone(),
        libp2p::core::transport::TransportError::Other(timed_out),
    )])
}

/// A dial whose remote proved to be another peer.
fn wrong_peer(addr: &Multiaddr) -> DialError {
    DialError::WrongPeerId { obtained: PeerId::random(), address: addr.clone() }
}

/// Ask the manager to admit an outbound dial kademlia started for `peer_id`.
fn kad_dial(
    manager: &mut PeerManager,
    peer_id: PeerId,
) -> Result<Vec<Multiaddr>, ConnectionDenied> {
    manager.handle_pending_outbound_connection(
        ConnectionId::new_unchecked(0),
        Some(peer_id),
        &[],
        Endpoint::Dialer,
    )
}

/// Drain the events and return the routing removals of `peer_id`: `Some(address)` removes one
/// address, `None` the whole peer.
fn routing_removals(manager: &mut PeerManager, peer_id: PeerId) -> Vec<Option<Multiaddr>> {
    let mut removals = Vec::new();
    while let Some(event) = manager.poll_events() {
        if let PeerEvent::RemoveFromRouting { peer_id: id, address } = event {
            if id == peer_id {
                removals.push(address);
            }
        }
    }
    removals
}

/// A circuit address to `destination` through `relay`.
fn circuit(relay: PeerId, destination: PeerId) -> Multiaddr {
    format!("/ip4/203.0.113.7/udp/4001/quic-v1/p2p/{relay}/p2p-circuit/p2p/{destination}")
        .parse()
        .expect("circuit multiaddr")
}

/// A failed dial refuses further dials to the peer, from kad and from the manager, and the
/// refusal is not counted as another failure of the peer.
#[tokio::test]
async fn failed_dial_backs_off_further_dials() {
    let mut manager = peer_manager();
    let peer_id = PeerId::random();
    let addr = create_multiaddr(None);
    manager.on_dial_failure(Some(peer_id), &unreachable(&addr));
    assert!(manager.dial_backed_off(&peer_id, Instant::now()));

    let denied = kad_dial(&mut manager, peer_id).expect_err("kad dial refused during back-off");
    assert!(denied.downcast_ref::<DialBackoffActive>().is_some(), "refused for the back-off");

    let (reply, outcome) = oneshot::channel();
    manager.dial_peer(peer_id, vec![addr.clone()], Some(reply));
    assert!(manager.next_dial_request().is_none(), "no dial queued during back-off");
    assert_matches!(outcome.await, Ok(Err(crate::error::NetworkError::Dial(_))));

    // the refusal reaches the manager as a dial failure: it must not count, so the peer is
    // removed at the threshold of real failures, not before
    manager.on_dial_failure(Some(peer_id), &DialError::Denied { cause: denied });
    for _ in 1..crate::peers::dial_backoff::ROUTING_REMOVAL_FAILURES - 1 {
        manager.on_dial_failure(Some(peer_id), &unreachable(&addr));
    }
    assert!(routing_removals(&mut manager, peer_id).is_empty(), "a refusal was counted");
    manager.on_dial_failure(Some(peer_id), &unreachable(&addr));
    assert_eq!(routing_removals(&mut manager, peer_id), vec![None]);
}

/// A peer whose dials keep failing is removed from the routing table from the threshold on.
#[tokio::test]
async fn unreachable_peer_is_removed_from_routing_at_the_threshold() {
    let mut manager = peer_manager();
    let peer_id = PeerId::random();
    let addr = create_multiaddr(None);

    let threshold = crate::peers::dial_backoff::ROUTING_REMOVAL_FAILURES;
    for failure in 1..=threshold + 2 {
        manager.on_dial_failure(Some(peer_id), &unreachable(&addr));
        let expected = if failure >= threshold { vec![None] } else { vec![] };
        assert_eq!(routing_removals(&mut manager, peer_id), expected, "failure {failure}");
    }
}

/// A dial that reached another peer removes the address it was made to, and nothing else: the
/// handshake proves only that this address does not lead to the peer.
#[tokio::test]
async fn wrong_peer_id_removes_the_address_from_routing() {
    let mut manager = peer_manager();
    let peer_id = PeerId::random();
    let addr = create_multiaddr(None);
    manager.on_dial_failure(Some(peer_id), &wrong_peer(&addr));
    assert_eq!(routing_removals(&mut manager, peer_id), vec![Some(addr)]);
    assert!(!manager.dial_backed_off(&peer_id, Instant::now()), "nothing counted against it");
    assert_eq!(manager.dial_backoff_len(), 0);
}

/// Wrong peer ids never add up to the whole-peer removal: any node can name its own address for a
/// peer in its answers and win the race, so only dials that found nobody count.
#[tokio::test]
async fn wrong_peer_ids_do_not_count_toward_removal() {
    let mut manager = peer_manager();
    let peer_id = PeerId::random();
    let addr = create_multiaddr(None);
    let threshold = crate::peers::dial_backoff::ROUTING_REMOVAL_FAILURES;

    for _ in 1..threshold {
        manager.on_dial_failure(Some(peer_id), &unreachable(&addr));
    }
    for _ in 0..threshold * 2 {
        manager.on_dial_failure(Some(peer_id), &wrong_peer(&create_multiaddr(None)));
    }
    let removals = routing_removals(&mut manager, peer_id);
    assert!(removals.iter().all(Option::is_some), "only addresses were removed: {removals:?}");

    manager.on_dial_failure(Some(peer_id), &unreachable(&addr));
    assert_eq!(routing_removals(&mut manager, peer_id), vec![None], "removed at the threshold");
}

/// A connection in either direction proves the peer reachable and ends its back-off.
#[tokio::test]
async fn connection_clears_dial_backoff() {
    let mut manager = peer_manager();
    let peer_id = PeerId::random();
    let addr = create_multiaddr(None);
    manager.on_dial_failure(Some(peer_id), &unreachable(&addr));
    assert!(manager.dial_backed_off(&peer_id, Instant::now()));

    manager.on_connection_established(peer_id, &inbound(&addr), 0);
    assert!(!manager.dial_backed_off(&peer_id, Instant::now()));
    assert_eq!(manager.dial_backoff_len(), 0);
}

/// A failed extra dial to a peer that is connected says nothing about reaching it.
#[tokio::test]
async fn failed_dial_to_connected_peer_is_not_counted() {
    let mut manager = peer_manager();
    let peer_id = PeerId::random();
    let addr = create_multiaddr(None);
    manager.on_connection_established(peer_id, &inbound(&addr), 0);

    manager.on_dial_failure(Some(peer_id), &unreachable(&addr));
    assert!(!manager.dial_backed_off(&peer_id, Instant::now()));
    assert_eq!(manager.dial_backoff_len(), 0);
}

/// Trusted peers are dialed whatever their failures: never backed off or removed from routing.
#[tokio::test]
async fn trusted_peer_is_exempt_from_dial_backoff() {
    let mut manager = peer_manager();
    let bls = *BlsKeypair::generate(&mut StdRng::from_os_rng()).public();
    let pubkey: NetworkPublicKey = NetworkKeypair::generate_ed25519().public().clone().into();
    let trusted: PeerId = pubkey.clone().into();
    let addr = create_multiaddr(None);
    let info = NetworkInfo { pubkey, multiaddrs: vec![addr.clone()], timestamp: now() };
    manager.add_trusted_peer_and_dial(bls, info, oneshot::channel().0);
    while manager.next_dial_request().is_some() {}

    for _ in 0..crate::peers::dial_backoff::ROUTING_REMOVAL_FAILURES + 1 {
        manager.on_dial_failure(Some(trusted), &unreachable(&addr));
    }
    manager.on_dial_failure(Some(trusted), &wrong_peer(&addr));

    assert!(routing_removals(&mut manager, trusted).is_empty());
    assert!(!manager.dial_backed_off(&trusted, Instant::now()));
    assert_eq!(manager.dial_backoff_len(), 0);
    assert!(kad_dial(&mut manager, trusted).is_ok());
}

/// A relay from this node's own configuration is exempt; a relay learned from a circuit is not.
#[tokio::test]
async fn only_configured_relays_are_exempt_from_dial_backoff() {
    let mut manager = peer_manager();
    let addr = create_multiaddr(None);

    let configured = PeerId::random();
    manager.register_relays_from_addrs(&[circuit(configured, PeerId::random())]);
    manager.on_dial_failure(Some(configured), &unreachable(&addr));
    assert!(!manager.dial_backed_off(&configured, Instant::now()), "configured relay is exempt");
    assert!(kad_dial(&mut manager, configured).is_ok());

    let learned = PeerId::random();
    manager.relay_circuit_established(learned);
    assert!(manager.is_relay(&learned), "precondition: the relay is registered by its circuit");
    manager.on_dial_failure(Some(learned), &unreachable(&addr));
    assert!(manager.dial_backed_off(&learned, Instant::now()), "learned relay is backed off");
}

/// A circuit dial cancelled because its relay is backed off is not a failure of the destination:
/// the relay client reports this node's refusal of the relay as a transport error of the circuit.
#[tokio::test]
async fn circuit_through_backed_off_relay_is_not_counted() {
    let mut manager = peer_manager();
    let (relay, destination) = (PeerId::random(), PeerId::random());
    manager.on_dial_failure(Some(relay), &unreachable(&create_multiaddr(None)));
    assert!(manager.dial_backed_off(&relay, Instant::now()), "precondition: relay backed off");

    let cancelled = std::io::Error::other("response from behaviour canceled");
    let error = DialError::Transport(vec![(
        circuit(relay, destination),
        libp2p::core::transport::TransportError::Other(cancelled),
    )]);
    manager.on_dial_failure(Some(destination), &error);
    assert!(!manager.dial_backed_off(&destination, Instant::now()));
    assert_eq!(manager.dial_backoff_len(), 1, "only the relay is tracked");
}

/// A relay on a circuit address that an exempt peer holds is exempt for as long as that peer is,
/// and backed off once it is not: the exemption is read from the current state, never stored.
#[tokio::test]
async fn relay_of_exempt_peer_is_exempt_while_the_peer_is() {
    let mut manager = peer_manager();
    let bls = *BlsKeypair::generate(&mut StdRng::from_os_rng()).public();
    let pubkey: NetworkPublicKey = NetworkKeypair::generate_ed25519().public().clone().into();
    let validator: PeerId = pubkey.clone().into();
    let relay = PeerId::random();
    let info =
        NetworkInfo { pubkey, multiaddrs: vec![circuit(relay, validator)], timestamp: now() };
    manager.add_known_peer(bls, info);
    manager.set_registered_validators(HashSet::from([bls]));

    let addr = create_multiaddr(None);
    manager.on_dial_failure(Some(relay), &unreachable(&addr));
    assert!(!manager.dial_backed_off(&relay, Instant::now()), "relay of a registered validator");
    assert_eq!(manager.dial_backoff_len(), 0, "an exempt relay is not tracked");

    // the validator exits the registry: its relay is an ordinary peer from now on
    manager.set_registered_validators(HashSet::new());
    manager.on_dial_failure(Some(relay), &unreachable(&addr));
    assert!(manager.dial_backed_off(&relay, Instant::now()), "relay of a retracted validator");
}
