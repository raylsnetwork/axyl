//! Unit tests for the `NetworkBehaviour` connection hooks.

use super::*;
use crate::{common::create_multiaddr, peers::ConnectionLimitExceeded, Penalty};
use rayls_infrastructure_config::PeerConfig;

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

/// A relay gets the larger share, so the relayed topology is not refused for a reconnect race.
#[tokio::test]
async fn relay_gets_the_important_share() {
    let mut manager = peer_manager();
    let config = PeerConfig::default();
    let (share, important_share) =
        (config.max_connections_per_peer.get(), config.max_connections_per_important_peer.get());
    assert!(important_share > share, "the important share must be the larger one");
    let relay = PeerId::random();
    manager.relay_circuit_established(relay);

    open_connections(&mut manager, relay, share);
    admit_inbound(&mut manager, relay).expect("a relay is not held to the other share");

    open_connections(&mut manager, relay, important_share);
    let denied = admit_inbound(&mut manager, relay).expect_err("the important share is full");
    let exceeded = denied.downcast_ref::<ConnectionLimitExceeded>().expect("refused for its share");
    assert_eq!(*exceeded, ConnectionLimitExceeded { important: true, limit: important_share });
}
