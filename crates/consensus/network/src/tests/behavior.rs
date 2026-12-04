//! Unit tests for the `NetworkBehaviour` connection hooks.

use super::*;
use crate::{
    common::create_multiaddr, peers::ConnectionLimitExceeded, types::NetworkInfo, Penalty,
};
use rand::{rngs::StdRng, SeedableRng as _};
use rayls_infrastructure_config::PeerConfig;
use rayls_infrastructure_types::{now, BlsKeypair, NetworkKeypair, NetworkPublicKey};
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
