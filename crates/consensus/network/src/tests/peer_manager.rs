//! Unit tests for peer manager

use super::*;
use crate::common::{create_multiaddr, random_ip_addr};
use assert_matches::assert_matches;
use libp2p::swarm::{ConnectionId, NetworkBehaviour as _};
use rand::{rngs::StdRng, SeedableRng as _};
use rayls_infrastructure_config::{KeyConfig, NetworkConfig, ScoreConfig};
use rayls_infrastructure_storage::mem_db::MemDatabase;
use rayls_infrastructure_types::{now, BlsKeypair, NetworkKeypair, NetworkPublicKey};
use rayls_testing_test_utils::CommitteeFixture;
use std::{
    collections::{HashMap, HashSet},
    net::{Ipv4Addr, Ipv6Addr},
    time::Duration,
};
use tokio::time::{sleep, timeout};

fn create_test_peer_manager(network_config: Option<NetworkConfig>) -> PeerManager {
    let network_config = network_config.unwrap_or_default();
    let all_nodes =
        CommitteeFixture::builder(MemDatabase::default).with_network_config(network_config).build();
    let mut authorities = all_nodes.authorities();
    let authority_1 = authorities.next().expect("first authority");
    let config = authority_1.consensus_config();
    PeerManager::new(config.network_config().peer_config(), PeerId::random())
}

/// Helper function to extract events of a certain type
fn extract_events<'a>(
    events: &'a [PeerEvent],
    event_type: fn(&'a PeerEvent) -> bool,
) -> Vec<&'a PeerEvent> {
    events.iter().filter(|e| event_type(e)).collect()
}

/// Helper to get all events from the peer manager
fn collect_all_events(peer_manager: &mut PeerManager) -> Vec<PeerEvent> {
    let mut events = Vec::new();
    while let Some(event) = peer_manager.poll_events() {
        events.push(event);
    }
    events
}

/// Register a peer connection and return its PeerId
fn register_peer(peer_manager: &mut PeerManager, multiaddr: Option<Multiaddr>) -> PeerId {
    let peer_id = PeerId::random();
    let multiaddr = multiaddr.unwrap_or_else(|| create_multiaddr(None));
    let connection = ConnectionType::IncomingConnection { multiaddr };
    assert!(peer_manager.register_peer_connection(&peer_id, connection));
    peer_id
}

#[tokio::test]
async fn test_register_disconnected_basic() {
    let mut peer_manager = create_test_peer_manager(None);
    let peer_id = PeerId::random();
    let multiaddr = create_multiaddr(None);

    // register connection
    let connection = ConnectionType::IncomingConnection { multiaddr };
    assert!(peer_manager.register_peer_connection(&peer_id, connection));

    // register disconnection
    peer_manager.register_disconnected(&peer_id);

    // assert peer is no longer connected
    assert!(!peer_manager.is_connected(&peer_id));

    // assert no events from disconnect without ban
    assert!(peer_manager.poll_events().is_none());
}

#[tokio::test]
async fn test_register_disconnected_with_banned_peer() {
    let mut peer_manager = create_test_peer_manager(None);
    let peer_id = PeerId::random();
    let multiaddr = create_multiaddr(None);

    // register connection
    let connection = ConnectionType::IncomingConnection { multiaddr };
    assert!(peer_manager.register_peer_connection(&peer_id, connection));

    // Apply a severe penalty to trigger ban
    peer_manager.process_penalty(peer_id, Penalty::Fatal);

    // clear events from reported penalty
    let mut disconnect_events = Vec::new();
    while let Some(event) = peer_manager.poll_events() {
        disconnect_events.push(event);
    }

    // assert peer is set for disconnect
    let disconnect_event =
        extract_events(&disconnect_events, |e| matches!(e, PeerEvent::DisconnectPeer(_))).len();
    assert!(disconnect_event == 1, "Expect one disconnect event");
    assert_matches!(
        disconnect_events.first().unwrap(),
        PeerEvent::DisconnectPeer(id) if *id == peer_id
    );

    // register disconnection
    peer_manager.register_disconnected(&peer_id);

    // There should be no additional ban events since the peer is already banned
    let mut banned_events = Vec::new();
    while let Some(event) = peer_manager.poll_events() {
        banned_events.push(event);
    }

    let banned_event = extract_events(&banned_events, |e| matches!(e, PeerEvent::Banned(_))).len();
    assert!(banned_event == 1, "Expect one banned event");
    assert_matches!(
        banned_events.first().unwrap(),
        PeerEvent::Banned(id) if *id == peer_id
    );

    // assert peer is still banned after disconnection
    assert!(peer_manager.peer_banned(&peer_id), "Peer should remain banned after disconnection");
}

#[tokio::test]
async fn test_add_trusted_peer() {
    let config = ScoreConfig::default();
    let mut peer_manager = create_test_peer_manager(None);
    let keys = KeyConfig::new_with_testing_key(BlsKeypair::generate(&mut StdRng::from_os_rng()));
    let peer_bls = keys.primary_public_key();
    let peer_netkey = keys.primary_network_public_key();
    let peer_id: PeerId = peer_netkey.clone().into();
    let multiaddr = create_multiaddr(None);

    // Create a oneshot channel to simulate the reply channel
    let (sender, _receiver) = oneshot::channel();

    // Add trusted peer
    peer_manager.add_trusted_peer_and_dial(
        peer_bls,
        NetworkInfo { pubkey: peer_netkey, multiaddrs: vec![multiaddr.clone()], timestamp: now() },
        sender,
    );

    let score = peer_manager.peer_score(&peer_id).unwrap();
    assert_eq!(score, config.max_score);

    // Verify a dial request was created
    let dial_request = peer_manager.next_dial_request().unwrap();
    assert_eq!(dial_request.peer_id, peer_id);
    assert_eq!(dial_request.multiaddrs, vec![multiaddr]);

    // assert penalty doesn't affect trusted peer
    peer_manager.process_penalty(peer_id, Penalty::Fatal);
    assert!(!peer_manager.peer_banned(&peer_id));
    let score = peer_manager.peer_score(&peer_id).unwrap();
    assert_eq!(score, config.max_score);
}

#[tokio::test]
async fn test_dial_peer_success() {
    let mut peer_manager = create_test_peer_manager(None);
    let peer_id = PeerId::random();
    let multiaddr = create_multiaddr(None);

    // Create a oneshot channel to simulate the reply channel
    let (sender, receiver) = oneshot::channel();

    // Dial peer
    peer_manager.dial_peer(peer_id, vec![multiaddr.clone()], Some(sender));

    // Verify a dial request was created
    let dial_request = peer_manager.next_dial_request();
    assert!(dial_request.is_some());
    let request = dial_request.unwrap();
    assert_eq!(request.peer_id, peer_id);
    assert_eq!(request.multiaddrs, vec![multiaddr.clone()]);

    // Register the dial attempt
    peer_manager.register_dial_attempt(peer_id, request.reply);

    // update connection status to trigger dial result
    assert!(peer_manager
        .register_peer_connection(&peer_id, ConnectionType::IncomingConnection { multiaddr }));

    let result = timeout(Duration::from_millis(500), receiver).await.unwrap().unwrap();
    assert!(result.is_ok());
}

#[tokio::test]
async fn test_dial_peer_already_dialing_error() {
    let mut peer_manager = create_test_peer_manager(None);
    let peer_id = PeerId::random();
    let multiaddr = create_multiaddr(None);

    // Create a oneshot channel to simulate the reply channel
    let (sender, _receiver) = oneshot::channel();

    // Dial peer for the first time
    peer_manager.dial_peer(peer_id, vec![multiaddr.clone()], Some(sender));

    // Verify a dial request was created
    let dial_request = peer_manager.next_dial_request().unwrap();

    // Register the dial attempt
    peer_manager.register_dial_attempt(peer_id, dial_request.reply);

    // Create another oneshot channel
    let (sender2, receiver2) = oneshot::channel();

    // Try to dial the same peer again
    peer_manager.dial_peer(peer_id, vec![multiaddr.clone()], Some(sender2));

    // Verify no new dial request was created (since we already dialing)
    assert!(peer_manager.next_dial_request().is_none());

    // Verify the error from the oneshot channel
    let result = timeout(Duration::from_millis(500), receiver2).await.unwrap().unwrap();
    assert!(result.is_err());
}

#[tokio::test]
async fn test_dial_peer_already_connected() {
    let mut peer_manager = create_test_peer_manager(None);
    let peer_id = PeerId::random();
    let multiaddr = create_multiaddr(None);

    // Register a connected peer
    let connection = ConnectionType::IncomingConnection { multiaddr: multiaddr.clone() };
    assert!(peer_manager.register_peer_connection(&peer_id, connection));
    assert!(peer_manager.is_connected(&peer_id));

    // Create a oneshot channel
    let (sender, receiver) = oneshot::channel();

    // Try to dial the already connected peer
    peer_manager.dial_peer(peer_id, vec![multiaddr.clone()], Some(sender));

    // Verify no dial request was created
    assert!(peer_manager.next_dial_request().is_none());

    // Verify the error from the oneshot channel
    let result = timeout(Duration::from_millis(500), receiver).await;
    let channel_result = result.unwrap().unwrap();
    assert!(channel_result.is_err()); // Dial should have failed with an error
}

#[tokio::test]
async fn test_process_penalty_mild() {
    let mut peer_manager = create_test_peer_manager(None);
    let peer_id = register_peer(&mut peer_manager, None);

    // Apply multiple mild penalties
    for _ in 0..5 {
        peer_manager.process_penalty(peer_id, Penalty::Mild);
    }

    let config = ScoreConfig::default();
    let score_after_penalty = peer_manager.peer_score(&peer_id).unwrap();
    assert!(score_after_penalty < config.default_score);

    let events = collect_all_events(&mut peer_manager);
    assert!(events.is_empty());

    // Verify peer is not banned after mild penalties
    assert!(!peer_manager.peer_banned(&peer_id));
}

#[tokio::test]
async fn test_process_penalty_medium() {
    let mut peer_manager = create_test_peer_manager(None);
    let peer_id = register_peer(&mut peer_manager, None);

    // Apply medium penalties
    for _ in 0..3 {
        peer_manager.process_penalty(peer_id, Penalty::Medium);
    }

    // Apply one more medium penalty which should trigger disconnection
    peer_manager.process_penalty(peer_id, Penalty::Medium);

    // Get events
    let events = collect_all_events(&mut peer_manager);

    // There should be a disconnect event
    let disconnect_events = extract_events(&events, |e| matches!(e, PeerEvent::DisconnectPeer(_)));
    assert!(
        matches!(
            disconnect_events.first().unwrap(), PeerEvent::DisconnectPeer(id) if *id == peer_id
        ),
        "Expected disconnect event after medium penalties"
    );

    let config = ScoreConfig::default();
    let score_after_penalty = peer_manager.peer_score(&peer_id).unwrap();
    assert!(score_after_penalty <= config.min_score_before_disconnect);
}

#[tokio::test]
async fn test_process_penalty_severe() {
    let mut peer_manager = create_test_peer_manager(None);
    let peer_id = register_peer(&mut peer_manager, None);

    // Apply severe penalties
    peer_manager.process_penalty(peer_id, Penalty::Severe);

    // Clear events
    collect_all_events(&mut peer_manager);

    // Apply one more severe penalty which should trigger disconnection
    peer_manager.process_penalty(peer_id, Penalty::Severe);

    // Get events
    let events = collect_all_events(&mut peer_manager);

    // There should be a disconnect event
    let disconnect_events = extract_events(&events, |e| matches!(e, PeerEvent::DisconnectPeer(_)));
    assert!(
        matches!(
            disconnect_events.first().unwrap(), PeerEvent::DisconnectPeer(id) if *id == peer_id
        ),
        "Expected disconnect event after severe penalties"
    );

    let config = ScoreConfig::default();
    let score_after_penalty = peer_manager.peer_score(&peer_id).unwrap();
    assert!(score_after_penalty <= config.min_score_before_disconnect);
}

#[tokio::test]
async fn test_process_penalty_fatal() {
    let mut peer_manager = create_test_peer_manager(None);
    let peer_id = register_peer(&mut peer_manager, None);

    // Apply a fatal penalty
    peer_manager.process_penalty(peer_id, Penalty::Fatal);

    // Get events
    let events = collect_all_events(&mut peer_manager);

    // There should be a disconnect event
    let disconnect_events = extract_events(&events, |e| matches!(e, PeerEvent::DisconnectPeer(_)));
    assert!(
        matches!(
            disconnect_events.first().unwrap(), PeerEvent::DisconnectPeer(id) if *id == peer_id
        ),
        "Expected disconnect event after fatal penalty"
    );

    let config = ScoreConfig::default();
    let score_after_penalty = peer_manager.peer_score(&peer_id).unwrap();
    assert!(score_after_penalty <= config.min_score_before_disconnect);

    // Register disconnection
    peer_manager.register_disconnected(&peer_id);

    // Get events
    let events = collect_all_events(&mut peer_manager);

    // There should be a banned event
    let banned_events = extract_events(&events, |e| matches!(e, PeerEvent::Banned(_)));
    assert!(
        matches!(
            banned_events.first().unwrap(), PeerEvent::Banned(id) if *id == peer_id
        ),
        "Expected banned event after fatal penalty"
    );

    // Verify peer is banned
    assert!(peer_manager.peer_banned(&peer_id));
    let banned_score = peer_manager.peer_score(&peer_id).unwrap();
    assert!(banned_score <= config.min_score_before_ban);
}

#[tokio::test]
async fn test_heartbeat_maintenance() {
    // custom network config with short heartbeat interval for peer manager
    let mut network_config = NetworkConfig::default();
    network_config.peer_config_mut().score_config.score_halflife = 0.5;
    let default_score = network_config.peer_config().score_config.default_score;

    let mut peer_manager = create_test_peer_manager(Some(network_config));
    let peer_id = register_peer(&mut peer_manager, None);

    // Apply a mild penalty
    peer_manager.process_penalty(peer_id, Penalty::Mild);
    let score_after_penalty = peer_manager.peer_score(&peer_id).unwrap();
    assert!(score_after_penalty < default_score);

    // Clear events
    collect_all_events(&mut peer_manager);

    // halflife set to 0.5
    sleep(Duration::from_secs(1)).await;

    // trigger heartbeat for update
    peer_manager.heartbeat();

    // Verify the peer score increases after heartbeats (penalties decay)
    let score_after_heartbeat = peer_manager.peer_score(&peer_id).unwrap();
    assert!(score_after_heartbeat > score_after_penalty, "Score should increase after heartbeats");
}

#[tokio::test]
async fn test_temporarily_banned_peer() {
    let mut network_config = NetworkConfig::default();
    // make the temp ban very short
    let temp_ban_duration = Duration::from_millis(10);
    network_config.peer_config_mut().excess_peers_reconnection_timeout = temp_ban_duration;

    let mut peer_manager = create_test_peer_manager(Some(network_config));
    let peer_id = register_peer(&mut peer_manager, None);

    // Disconnect the peer with PX (this should temp ban the peer)
    peer_manager.disconnect_peer(peer_id, true);

    // Get events
    let events = collect_all_events(&mut peer_manager);

    // Verify there's a disconnect with PX event
    let disconnect_px_events =
        extract_events(&events, |e| matches!(e, PeerEvent::DisconnectPeerX(_, _)));
    assert!(
        matches!(
            disconnect_px_events.first().unwrap(), PeerEvent::DisconnectPeerX(id, _) if *id == peer_id
        ),
        "Expected disconnect event with peer exchange"
    );

    // Verify peer is temporarily banned
    assert!(peer_manager.peer_banned(&peer_id), "Peer should be temporarily banned");

    // sleep for temp ban duration
    let _ = sleep(temp_ban_duration * 2).await;

    // Run heartbeat to clear temporary bans
    peer_manager.heartbeat();

    // Get events
    let events = collect_all_events(&mut peer_manager);

    // Verify there's an unbanned event
    let unbanned_events = extract_events(&events, |e| matches!(e, PeerEvent::Unbanned(_)));
    assert!(
        matches!(
            unbanned_events.first().unwrap(), PeerEvent::Unbanned(id) if *id == peer_id
        ),
        "Expected peer is unbanned"
    );

    // Verify peer is no longer banned
    assert!(!peer_manager.peer_banned(&peer_id), "Peer should not be banned after heartbeat");
}

#[tokio::test]
async fn test_process_peer_exchange() {
    let mut peer_manager = create_test_peer_manager(None);

    // Create peer exchange data
    let multiaddr1 = create_multiaddr(None);
    let multiaddr2 = create_multiaddr(None);

    let mut exchange_map = HashMap::new();
    let multiaddrs1 = HashSet::from([multiaddr1]);
    let multiaddrs2 = HashSet::from([multiaddr2]);
    let mut rng = StdRng::from_seed([0; 32]);
    let bls1 = *BlsKeypair::generate(&mut rng).public();
    let bls2 = *BlsKeypair::generate(&mut rng).public();
    let net1: NetworkPublicKey = NetworkKeypair::generate_ed25519().public().clone().into();
    let net2: NetworkPublicKey = NetworkKeypair::generate_ed25519().public().clone().into();
    let peer_id1 = net1.clone().into();
    let peer_id2 = net2.clone().into();
    exchange_map.insert(bls1, (net1, multiaddrs1));
    exchange_map.insert(bls2, (net2, multiaddrs2));

    let exchange = PeerExchangeMap::from(exchange_map);

    // Process the peer exchange
    peer_manager.process_peer_exchange(exchange);

    // verify peers were added to discovery
    assert!(peer_manager.discovery_peers.contains_key(&peer_id1));
    assert!(peer_manager.discovery_peers.contains_key(&peer_id2));

    // discovery heartbeat to initiate dial requests
    peer_manager.discovery_heartbeat();

    // verify dial requests were created for both peers
    let _ = peer_manager.next_dial_request().expect("peer 1 exchange");
    let _ = peer_manager.next_dial_request().expect("peer 2 exchange");

    // verify no more dial requests
    assert!(peer_manager.next_dial_request().is_none());
}

#[tokio::test]
async fn test_prune_connected_peers() {
    let mut peer_manager = create_test_peer_manager(None);

    // Register many peers
    let max_peers = peer_manager.config.max_peers();
    let mut peer_ids = Vec::new();
    for _ in 0..(max_peers * 2) {
        let peer_id = register_peer(&mut peer_manager, None);
        peer_ids.push(peer_id);
    }

    // Force pruning via heartbeat
    peer_manager.heartbeat();

    // Get events
    let events = collect_all_events(&mut peer_manager);

    // Verify there are disconnect events (from pruning)
    let disconnect_events = extract_events(&events, |e| {
        matches!(e, PeerEvent::DisconnectPeerX(_, _)) || matches!(e, PeerEvent::DisconnectPeer(_))
    });

    assert!(!disconnect_events.is_empty(), "Expected disconnect events from pruning");
}

#[tokio::test]
async fn test_is_peer_connected_or_disconnecting() {
    let mut peer_manager = create_test_peer_manager(None);
    let peer_id = register_peer(&mut peer_manager, None);

    // Verify peer is considered connected
    assert!(peer_manager.is_peer_connected_or_disconnecting(&peer_id));

    // Disconnect the peer (but don't register disconnection yet)
    peer_manager.disconnect_peer(peer_id, false);

    // Peer should still be considered as connected or disconnecting
    assert!(peer_manager.is_peer_connected_or_disconnecting(&peer_id));

    // Register disconnection
    peer_manager.register_disconnected(&peer_id);

    // Peer should no longer be considered connected or disconnecting
    assert!(!peer_manager.is_peer_connected_or_disconnecting(&peer_id));
}

#[tokio::test]
async fn test_is_validator() {
    let all_nodes = CommitteeFixture::builder(MemDatabase::default).build();
    let mut authorities = all_nodes.authorities();
    let authority_1 = authorities.next().expect("first authority");
    let config = authority_1.consensus_config();
    let mut peer_manager =
        PeerManager::new(config.network_config().peer_config(), PeerId::random());
    let validator = *authority_1.authority().protocol_key();
    let random_peer_id = PeerId::random();

    let info = NetworkInfo {
        pubkey: config.key_config().primary_network_public_key(),
        multiaddrs: vec![config.primary_address()],
        timestamp: now(),
    };
    peer_manager.add_known_peer(validator, info);

    // update epoch with random multiaddr
    let committee = config.committee_pub_keys();
    peer_manager.new_epoch(committee.clone(), committee);

    // Verify random peer is not a validator
    assert!(!peer_manager.is_peer_validator(&random_peer_id));

    // Verify the committee member this node had already resolved IS a validator. Without this the
    // test passes even if `new_epoch` recognizes nobody at all.
    let resolved: PeerId = config.key_config().primary_network_public_key().into();
    assert!(peer_manager.is_peer_validator(&resolved));
}

/// A committee member this node resolves after the epoch boundary must be absolved from that
/// moment, not from the next boundary. Committee membership is decided by stake; whether local
/// discovery has caught up is this node's problem, not the validator's.
///
/// The node genuinely cannot exempt a peer before it resolves the key-to-peer mapping, so the
/// invariant starts at resolution.
#[tokio::test]
async fn test_committee_member_resolved_mid_epoch_is_absolved_immediately() {
    let all_nodes = CommitteeFixture::builder(MemDatabase::default).build();
    let mut authorities = all_nodes.authorities();
    let authority_1 = authorities.next().expect("first authority");
    let authority_2 = authorities.next().expect("second authority");
    let config = authority_1.consensus_config();
    let mut peer_manager =
        PeerManager::new(config.network_config().peer_config(), PeerId::random());

    // this node resolved itself but not authority_2, the ordinary state on a fresh start or a
    // restart before discovery has caught up
    peer_manager.add_known_peer(
        *authority_1.authority().protocol_key(),
        NetworkInfo {
            pubkey: config.key_config().primary_network_public_key(),
            multiaddrs: vec![config.primary_address()],
            timestamp: now(),
        },
    );
    peer_manager.new_epoch(config.committee_pub_keys(), config.committee_pub_keys());

    // authority_2 connects before its record arrives, so it is tracked as an ordinary peer
    let config_2 = authority_2.consensus_config();
    let unresolved: PeerId = config_2.key_config().primary_network_public_key().into();
    assert!(peer_manager.register_peer_connection(
        &unresolved,
        ConnectionType::IncomingConnection { multiaddr: create_multiaddr(None) }
    ));

    // discovery completes and the record resolves mid-epoch
    peer_manager.add_known_peer(
        *authority_2.authority().protocol_key(),
        NetworkInfo {
            pubkey: config_2.key_config().primary_network_public_key(),
            multiaddrs: vec![config_2.primary_address()],
            timestamp: now(),
        },
    );

    // INVARIANT: resolution grants the exemption, so penalties from this point are absolved.
    // PRE-FIX: `new_epoch` rebuilds `current_committee_keys` only from members it could already
    // resolve, so `upsert_peer` sees an unknown key and leaves the peer untrusted for the epoch.
    assert!(
        peer_manager.is_peer_validator(&unresolved),
        "a committee member resolved mid-epoch was not recognized as a validator"
    );
    peer_manager.process_penalty(unresolved, Penalty::Fatal);
    assert!(!peer_manager.peer_banned(&unresolved), "a committee member was banned by a penalty");
}

/// A ban charged against a committee member before its record resolved is released when discovery
/// trusts it. A lingering charge can evict an innocent peer under the cap or push a shared IP over
/// the block threshold.
#[tokio::test]
async fn resolving_a_banned_committee_member_releases_its_ban() {
    let all_nodes = CommitteeFixture::builder(MemDatabase::default).build();
    let mut authorities = all_nodes.authorities();
    let authority_1 = authorities.next().expect("first authority");
    let authority_2 = authorities.next().expect("second authority");
    let config = authority_1.consensus_config();
    let mut peer_manager =
        PeerManager::new(config.network_config().peer_config(), PeerId::random());

    // this node resolves itself, then installs a committee whose second member it cannot yet
    // resolve
    peer_manager.add_known_peer(
        *authority_1.authority().protocol_key(),
        NetworkInfo {
            pubkey: config.key_config().primary_network_public_key(),
            multiaddrs: vec![config.primary_address()],
            timestamp: now(),
        },
    );
    peer_manager.new_epoch(config.committee_pub_keys(), config.committee_pub_keys());

    // authority_2 connects and is banned while still an ordinary, unresolved peer
    let config_2 = authority_2.consensus_config();
    let unresolved: PeerId = config_2.key_config().primary_network_public_key().into();
    assert!(peer_manager.register_peer_connection(
        &unresolved,
        ConnectionType::IncomingConnection { multiaddr: create_multiaddr(None) }
    ));
    peer_manager.process_penalty(unresolved, Penalty::Fatal);
    peer_manager.register_disconnected(&unresolved);
    assert!(peer_manager.peer_banned(&unresolved), "precondition: banned before resolution");
    let _ = collect_all_events(&mut peer_manager);

    // discovery resolves the record mid-epoch and trusts the member
    peer_manager.add_known_peer(
        *authority_2.authority().protocol_key(),
        NetworkInfo {
            pubkey: config_2.key_config().primary_network_public_key(),
            multiaddrs: vec![config_2.primary_address()],
            timestamp: now(),
        },
    );

    // INVARIANT: resolution releases the ban, surfacing an unban that repairs the gossipsub
    // blacklist and the kad routing entry.
    // PRE-FIX: `upsert_peer` only trusts the resolved member; the `Banned` status and IP charge
    // survive discovery.
    let events = collect_all_events(&mut peer_manager);
    assert!(
        events.iter().any(|e| matches!(e, PeerEvent::Unbanned(p) if *p == unresolved)),
        "resolving a banned committee member must release its ban"
    );
}

/// The admission check and the registration check must use the same ban predicate. If the swarm
/// admits a connection that `register_peer_connection` then refuses, the node holds an open
/// connection it does not track.
///
/// This is the path that emits `error ... "connected with banned peer"` in production.
#[tokio::test]
async fn test_admitted_connection_is_registered_under_the_same_ban_predicate() {
    let all_nodes = CommitteeFixture::builder(MemDatabase::default).build();
    let mut authorities = all_nodes.authorities();
    let authority_1 = authorities.next().expect("first authority");
    let config = authority_1.consensus_config();
    let mut peer_manager =
        PeerManager::new(config.network_config().peer_config(), PeerId::random());

    let blocklisted = create_multiaddr(Some(IpAddr::V4(Ipv4Addr::new(203, 0, 113, 200))));
    let clean = create_multiaddr(Some(IpAddr::V4(Ipv4Addr::new(203, 0, 113, 201))));

    // the validator is connected, so its record exists and `upsert_peer` will take the
    // `update_net` branch rather than filing addresses under `listening_addrs`
    let validator: PeerId = config.key_config().primary_network_public_key().into();
    assert!(peer_manager.register_peer_connection(
        &validator,
        ConnectionType::IncomingConnection { multiaddr: clean.clone() }
    ));

    // the validator advertises a second address in its record, and joins the committee
    peer_manager.add_known_peer(
        *authority_1.authority().protocol_key(),
        NetworkInfo {
            pubkey: config.key_config().primary_network_public_key(),
            multiaddrs: vec![blocklisted.clone()],
            timestamp: now(),
        },
    );
    peer_manager.new_epoch(config.committee_pub_keys(), config.committee_pub_keys());
    assert!(peer_manager.is_peer_validator(&validator), "precondition: validator is in committee");

    // two unrelated peers are banned at the advertised address, blocklisting it
    for _ in 0..2 {
        let other = PeerId::random();
        assert!(peer_manager.register_peer_connection(
            &other,
            ConnectionType::IncomingConnection { multiaddr: blocklisted.clone() }
        ));
        peer_manager.process_penalty(other, Penalty::Fatal);
        peer_manager.register_disconnected(&other);
    }

    // the validator reconnects from its clean address. `sanitize_ip_addr` passes (that address is
    // not blocklisted) and `PeerManager::peer_banned` exempts it as a committee member, so the
    // swarm admits the connection.
    assert!(
        !peer_manager.peer_banned(&validator),
        "precondition: the swarm admits this connection"
    );

    // INVARIANT: a connection the admission checks accepted is registered.
    // PRE-FIX: `register_peer_connection` gates on `AllPeers::peer_banned`, which has no committee
    // exemption, so it refuses and logs `error "connected with banned peer"` - while
    // `on_connection_established` discards the `false` and still emits `PeerEvent::PeerConnected`.
    assert!(
        peer_manager.register_peer_connection(
            &validator,
            ConnectionType::IncomingConnection { multiaddr: clean }
        ),
        "the swarm admitted this connection but the peer manager refused to register it"
    );
}

/// "Does not speak gossipsub" (the `GossipsubNotSupported` path) confers NO privilege: from a bare
/// peer id a relay is indistinguishable from a hostile or misconfigured peer, so noting one must
/// waive only the gossip penalty -- it must NOT make the peer relay infrastructure. A `Fatal`
/// penalty (some other misbehavior) must still ban it. This is the inverse of the earlier
/// behavior, which let any non-gossip peer opt out of the ban system.
#[tokio::test]
async fn test_non_gossip_peer_not_exempt_from_ban() {
    let mut peer_manager = create_test_peer_manager(None);
    let peer = register_peer(&mut peer_manager, None); // random peer id -> not a validator

    // the GossipsubNotSupported handler may waive the gossip penalty for a non-validator
    assert!(
        peer_manager.should_skip_gossip_penalty(&peer),
        "a non-validator peer's gossip penalty may be waived"
    );
    // waiving must NOT promote it to protected relay infrastructure
    assert!(!peer_manager.is_relay(&peer), "a non-gossip peer must not become a relay");

    // a fatal penalty must still take effect: the peer is disconnected and banned (the ban path
    // surfaces as a `DisconnectPeer` event, as in `test_process_penalty_fatal`)
    peer_manager.process_penalty(peer, Penalty::Fatal);
    let events = collect_all_events(&mut peer_manager);
    let disconnects = extract_events(&events, |e| matches!(e, PeerEvent::DisconnectPeer(_)));
    assert!(
        matches!(disconnects.first(), Some(PeerEvent::DisconnectPeer(id)) if *id == peer),
        "a non-gossip peer must still be disconnected by a consensus-layer fatal penalty"
    );
    assert!(peer_manager.peer_banned(&peer), "non-gossip peer must be banned");
}

/// Relay registration is granted by construction, from the hop of a `/p2p-circuit` we use
/// (`register_relays_from_addrs` for the relays in our own configuration,
/// `relay_circuit_established` for every relay a circuit is actually up through). Registration
/// makes the hop `is_relay` (prune-exempt, kept out of kad) but confers NO penalty exemption:
/// scoring is behaviour-based, and no penalty fires for merely being a relay, so a `Fatal` on a
/// registered hop must still disconnect and ban it. Guards against re-adding a blanket relay
/// carve-out that would let a planted peer id become immune.
#[tokio::test]
async fn test_registered_relay_hop_is_still_banned_by_fatal() {
    let mut peer_manager = create_test_peer_manager(None);
    let relay = register_peer(&mut peer_manager, None);
    let dst = PeerId::random();
    let circuit: Multiaddr =
        format!("/ip4/127.0.0.1/udp/50000/quic-v1/p2p/{relay}/p2p-circuit/p2p/{dst}")
            .parse()
            .expect("valid circuit multiaddr");

    peer_manager.register_relays_from_addrs(std::slice::from_ref(&circuit));
    assert!(peer_manager.is_relay(&relay), "the circuit's hop must be registered as a relay");
    assert!(!peer_manager.is_relay(&dst), "the circuit's destination is a peer, not a relay");

    // a fatal penalty on the hop is NOT waived: disconnect + ban like any other peer
    peer_manager.process_penalty(relay, Penalty::Fatal);
    let events = collect_all_events(&mut peer_manager);
    let disconnects = extract_events(&events, |e| matches!(e, PeerEvent::DisconnectPeer(_)));
    assert!(
        matches!(disconnects.first(), Some(PeerEvent::DisconnectPeer(id)) if *id == relay),
        "a registered relay must be disconnected by a Fatal penalty"
    );
    assert!(
        peer_manager.peer_banned(&relay),
        "a registered relay must be banned by a Fatal penalty"
    );
    // registration itself is untouched: the hop stays prune-exempt while banned
    assert!(peer_manager.is_relay(&relay));
}

/// A circuit address inside a peer's record is that peer's claim about how it is reached. It
/// must not register the named hop as a relay: a validator could otherwise name every honest
/// validator as "its relay" in one valid record and have every node skip them for fetches, keep
/// them out of kad and never prune them.
#[tokio::test]
async fn test_record_circuit_address_does_not_register_relay() {
    let mut peer_manager = create_test_peer_manager(None);
    let named_as_relay = PeerId::random();
    let author_netkey = libp2p::identity::Keypair::generate_ed25519().public();
    let author_id = PeerId::from_public_key(&author_netkey);
    let circuit: Multiaddr = format!(
        "/ip4/127.0.0.1/udp/50000/quic-v1/p2p/{named_as_relay}/p2p-circuit/p2p/{author_id}"
    )
    .parse()
    .expect("valid circuit multiaddr");
    let info =
        NetworkInfo { pubkey: author_netkey.into(), multiaddrs: vec![circuit], timestamp: now() };

    peer_manager.add_known_peer(*BlsKeypair::generate(&mut rand::rng()).public(), info);

    assert!(!peer_manager.is_relay(&named_as_relay), "a record must not register a relay");
    assert!(
        !peer_manager.is_relay_hop_candidate(&named_as_relay),
        "a record must not even make the hop a candidate"
    );
}

/// Dialing through a circuit makes the hop a candidate, so the direct leg to it is classified
/// and kept out of kad, but grants nothing until a circuit is actually established through it.
/// The registration then lasts as long as the leg to the relay is connected, through any number
/// of circuits opening and closing, and a configured relay outlives even the leg.
#[tokio::test]
async fn test_relay_registered_on_established_circuit_and_dropped_with_the_leg() {
    let mut peer_manager = create_test_peer_manager(None);
    let relay = PeerId::random();
    let dst = PeerId::random();
    let circuit: Multiaddr =
        format!("/ip4/127.0.0.1/udp/50000/quic-v1/p2p/{relay}/p2p-circuit/p2p/{dst}")
            .parse()
            .expect("valid circuit multiaddr");

    let sizes = |pm: &PeerManager| pm.relay_set_sizes();
    assert_eq!(
        sizes(&peer_manager),
        RelaySetSizes { registered: 0, configured: 0, pending: 0, circuits: 0 }
    );

    // dialing through the hop: candidate, not relay
    peer_manager.dial_peer(dst, vec![circuit], None);
    assert!(peer_manager.is_relay_hop_candidate(&relay));
    assert!(!peer_manager.is_relay(&relay), "a dial must not register the hop as a relay");
    assert_eq!(
        sizes(&peer_manager),
        RelaySetSizes { registered: 0, configured: 0, pending: 1, circuits: 0 }
    );

    // a circuit comes up through it (twice): relay
    peer_manager.relay_circuit_established(relay);
    peer_manager.relay_circuit_established(relay);
    assert!(peer_manager.is_relay(&relay));
    assert_eq!(
        sizes(&peer_manager),
        RelaySetSizes { registered: 1, configured: 0, pending: 0, circuits: 2 }
    );

    // circuits close, the leg stays: still a relay. Between circuits the leg must not become an
    // ordinary peer, or request fan-out picks it, penalises it for every failed stream, and the
    // reputation disconnect temp-bans the very hop the next circuit dial needs.
    peer_manager.relay_circuit_closed(relay);
    peer_manager.relay_circuit_closed(relay);
    peer_manager.relay_circuit_closed(relay); // no circuits left: a no-op, not an underflow
    assert!(peer_manager.is_relay(&relay), "registered while the leg to it is up");
    assert!(peer_manager.is_relay_hop_candidate(&relay));
    assert_eq!(
        sizes(&peer_manager),
        RelaySetSizes { registered: 1, configured: 0, pending: 0, circuits: 0 }
    );

    // the leg itself goes: unregistered
    peer_manager.relay_disconnected(relay);
    assert!(!peer_manager.is_relay(&relay), "its last connection closed");
    assert!(!peer_manager.is_relay_hop_candidate(&relay));
    assert_eq!(
        sizes(&peer_manager),
        RelaySetSizes { registered: 0, configured: 0, pending: 0, circuits: 0 }
    );

    // a configured relay keeps its registration across circuits and across its leg
    let configured = PeerId::random();
    let own_circuit: Multiaddr =
        format!("/ip4/127.0.0.1/udp/50001/quic-v1/p2p/{configured}/p2p-circuit")
            .parse()
            .expect("valid circuit multiaddr");
    peer_manager.register_relays_from_addrs(std::slice::from_ref(&own_circuit));
    peer_manager.relay_circuit_established(configured);
    peer_manager.relay_circuit_closed(configured);
    peer_manager.relay_disconnected(configured);
    assert!(peer_manager.is_relay(&configured), "configured relays are not dropped");
    assert_eq!(
        sizes(&peer_manager),
        RelaySetSizes { registered: 1, configured: 1, pending: 0, circuits: 0 }
    );
}

/// A hop noted at dial time that never produces a circuit is forgotten on the heartbeat, so a
/// failed dial or a bogus circuit address cannot keep a peer id classified as a relay leg.
#[tokio::test]
async fn test_pending_relay_hop_expires_without_a_circuit() {
    let mut peer_manager = create_test_peer_manager(None);
    let relay = PeerId::random();
    let dst = PeerId::random();
    let circuit: Multiaddr =
        format!("/ip4/127.0.0.1/udp/50000/quic-v1/p2p/{relay}/p2p-circuit/p2p/{dst}")
            .parse()
            .expect("valid circuit multiaddr");
    let noted_at = now();
    peer_manager.dial_peer(dst, vec![circuit.clone()], None);
    assert!(peer_manager.is_relay_hop_candidate(&relay));

    // still within the window
    peer_manager.expire_pending_relay_hops(noted_at + 30);
    assert!(peer_manager.is_relay_hop_candidate(&relay));

    // a redial through the same hop does not restart the clock: the committee redial retries a
    // missing member every heartbeat, and a renewed timestamp would keep the hop a candidate for
    // as long as the member stays missing
    peer_manager.dial_peer(dst, vec![circuit], None);
    peer_manager.expire_pending_relay_hops(noted_at + 120);
    assert!(!peer_manager.is_relay_hop_candidate(&relay), "TTL runs from the first dial");
    assert!(!peer_manager.is_relay(&relay));
}

/// A circuit address naming a peer that already has a BLS binding does not make that peer a
/// candidate. A relay never pushes a node record, so a bound peer is a validator or observer,
/// and treating it as a hop would skip it for request fan-out and the kad add on the word of
/// whoever wrote the address.
#[tokio::test]
async fn test_bound_peer_is_never_a_relay_hop_candidate() {
    let mut peer_manager = create_test_peer_manager(None);
    let bls = *BlsKeypair::generate(&mut rand::rng()).public();
    let netkey: NetworkPublicKey = NetworkKeypair::generate_ed25519().public().into();
    let validator_id: PeerId = netkey.clone().into();
    peer_manager.add_known_peer(
        bls,
        NetworkInfo { pubkey: netkey, multiaddrs: vec![create_multiaddr(None)], timestamp: now() },
    );

    let dst = PeerId::random();
    let circuit: Multiaddr =
        format!("/ip4/127.0.0.1/udp/50000/quic-v1/p2p/{validator_id}/p2p-circuit/p2p/{dst}")
            .parse()
            .expect("valid circuit multiaddr");
    peer_manager.dial_peer(dst, vec![circuit], None);

    assert!(!peer_manager.is_relay_hop_candidate(&validator_id));
    assert!(!peer_manager.is_relay(&validator_id));
}

/// A record learned through a third party gives dial addresses but no peer-id binding, and no
/// target for a penalty: any BLS key can name any network key, so the only proof that a peer id
/// belongs to a BLS key is the peer delivering its own record over its own connection
/// (`add_known_peer`). Binding on a third-party claim let one record under an attacker's BLS key
/// re-map a validator's peer id and get the validator's requests rejected as not from their author.
#[tokio::test]
async fn test_third_party_record_gives_addresses_but_no_binding() {
    let mut peer_manager = create_test_peer_manager(None);
    let bls = *BlsKeypair::generate(&mut rand::rng()).public();
    let netkey: NetworkPublicKey = NetworkKeypair::generate_ed25519().public().into();
    let peer_id: PeerId = netkey.clone().into();
    let info =
        NetworkInfo { pubkey: netkey, multiaddrs: vec![create_multiaddr(None)], timestamp: now() };

    // third-party: dialable, not bound, not penalisable through the BLS key
    peer_manager.add_known_peer_addrs(bls, info.clone());
    assert_eq!(peer_manager.auth_to_peer(bls).map(|(id, _)| id), Some(peer_id), "dial hint kept");
    assert_eq!(peer_manager.peer_to_bls(&peer_id), None, "no binding from a third-party record");
    assert_eq!(peer_manager.bound_auth_to_peer(bls), None, "no penalty target either");

    // the peer's own record over its own connection: bound both ways
    peer_manager.add_known_peer(bls, info);
    assert_eq!(peer_manager.peer_to_bls(&peer_id), Some(bls));
    assert_eq!(peer_manager.bound_auth_to_peer(bls), Some(peer_id));
}

/// The re-mapping attack against the peer manager directly: a record under the attacker's BLS key
/// naming the victim's network key. As a third-party claim it must neither bind the victim's peer
/// id to the attacker's key nor disturb the binding the victim's own record established. And it
/// must not let the attacker dodge penalties: a penalty for the attacker's key lands on the
/// connection the attacker bound itself from, not on the victim its record names, and not nowhere.
#[tokio::test]
async fn test_third_party_record_cannot_remap_a_bound_peer() {
    let mut peer_manager = create_test_peer_manager(None);
    let victim_bls = *BlsKeypair::generate(&mut rand::rng()).public();
    let victim_netkey: NetworkPublicKey = NetworkKeypair::generate_ed25519().public().into();
    let victim_id: PeerId = victim_netkey.clone().into();
    let attacker_bls = *BlsKeypair::generate(&mut rand::rng()).public();
    let attacker_netkey: NetworkPublicKey = NetworkKeypair::generate_ed25519().public().into();
    let attacker_id: PeerId = attacker_netkey.clone().into();

    // both connected as themselves and pushed their own records
    peer_manager.add_known_peer(
        victim_bls,
        NetworkInfo {
            pubkey: victim_netkey.clone(),
            multiaddrs: vec![create_multiaddr(None)],
            timestamp: now(),
        },
    );
    peer_manager.add_known_peer(
        attacker_bls,
        NetworkInfo {
            pubkey: attacker_netkey,
            multiaddrs: vec![create_multiaddr(None)],
            timestamp: now(),
        },
    );
    assert_eq!(peer_manager.peer_to_bls(&victim_id), Some(victim_bls));
    assert_eq!(peer_manager.bound_auth_to_peer(attacker_bls), Some(attacker_id));

    // the attacker's newer record, learned through a third party, names the victim's network key
    peer_manager.add_known_peer_addrs(
        attacker_bls,
        NetworkInfo {
            pubkey: victim_netkey,
            multiaddrs: vec![create_multiaddr(None)],
            timestamp: now() + 1,
        },
    );
    assert_eq!(peer_manager.peer_to_bls(&victim_id), Some(victim_bls), "binding untouched");
    assert_eq!(
        peer_manager.bound_auth_to_peer(attacker_bls),
        Some(attacker_id),
        "a penalty for the attacker's key must land on the attacker's own connection"
    );
    // the dial entry follows the claim, which costs whoever dials it a failed handshake
    assert_eq!(peer_manager.auth_to_peer(attacker_bls).map(|(id, _)| id), Some(victim_id));
    // the victim's peer entry is untouched too: not relabelled with the attacker's key
    assert_eq!(
        peer_manager.peers.get_peer(&victim_id).and_then(|p| p.bls_public_key()),
        Some(victim_bls),
        "a third-party record must not relabel a tracked peer's entry"
    );
}

/// A fresh BLS key and the record info naming a fresh network key, with that key's peer id.
fn record_info(timestamp: u64) -> (BlsPublicKey, NetworkInfo, PeerId) {
    let bls = *BlsKeypair::generate(&mut rand::rng()).public();
    let netkey: NetworkPublicKey = NetworkKeypair::generate_ed25519().public().into();
    let peer_id: PeerId = netkey.clone().into();
    (
        bls,
        NetworkInfo { pubkey: netkey, multiaddrs: vec![create_multiaddr(None)], timestamp },
        peer_id,
    )
}

/// A registered validator's record learned through a third party attributes that validator's
/// gossip, so a node with no direct link to the validator still accepts what honest peers relay
/// from it. It is attribution only: no binding, and so no request attribution and no penalty
/// target. The order of the record and the registered set must not matter.
#[tokio::test]
async fn test_registered_record_attributes_gossip_without_a_connection() {
    let mut peer_manager = create_test_peer_manager(None);
    let (bls, info, peer_id) = record_info(now());

    // record first, then the key becomes registered
    peer_manager.add_known_peer_addrs(bls, info);
    assert_eq!(peer_manager.gossip_publisher_bls(&peer_id), None, "not registered yet");
    peer_manager.set_registered_validators(HashSet::from([bls]));
    assert_eq!(peer_manager.gossip_publisher_bls(&peer_id), Some(bls));
    assert_eq!(peer_manager.peer_to_bls(&peer_id), None, "no binding from a third-party record");
    assert_eq!(peer_manager.bound_auth_to_peer(bls), None, "no penalty target either");

    // registered first, then the record arrives
    let (other_bls, other_info, other_id) = record_info(now());
    peer_manager.set_registered_validators(HashSet::from([bls, other_bls]));
    peer_manager.add_known_peer_addrs(other_bls, other_info);
    assert_eq!(peer_manager.gossip_publisher_bls(&other_id), Some(other_bls));
}

/// The re-mapping attacker is an observer: its key is not registered, so its record naming a
/// validator's network key attributes nothing.
#[tokio::test]
async fn test_unregistered_record_never_attributes_gossip() {
    let mut peer_manager = create_test_peer_manager(None);
    let (victim_bls, victim_info, victim_id) = record_info(now());
    let (attacker_bls, mut forged, attacker_id) = record_info(now());
    peer_manager.set_registered_validators(HashSet::from([victim_bls]));

    // the attacker's record, its own and one naming the victim's network key
    peer_manager.add_known_peer_addrs(attacker_bls, forged.clone());
    assert_eq!(peer_manager.gossip_publisher_bls(&attacker_id), None);
    forged.pubkey = victim_info.pubkey.clone();
    forged.timestamp += 1;
    peer_manager.add_known_peer_addrs(attacker_bls, forged);
    assert_eq!(peer_manager.gossip_publisher_bls(&victim_id), None);

    // nor can its claim contest the victim's own record: only registered keys' claims count
    peer_manager.add_known_peer_addrs(victim_bls, victim_info);
    assert_eq!(peer_manager.gossip_publisher_bls(&victim_id), Some(victim_bls));
}

/// A registered key naming another validator's network key: once both records are known, the
/// contested peer id is attributed to neither, and a direct binding always wins over a record.
#[tokio::test]
async fn test_contested_peer_id_is_attributed_to_neither_and_direct_binding_wins() {
    let mut peer_manager = create_test_peer_manager(None);
    let (victim_bls, victim_info, victim_id) = record_info(now());
    let (liar_bls, mut liar_info, _) = record_info(now());
    liar_info.pubkey = victim_info.pubkey.clone();
    peer_manager.set_registered_validators(HashSet::from([victim_bls, liar_bls]));

    // until the victim's record is known, the liar's claim attributes the victim's peer id to
    // the liar; a direct binding or the victim's record ends that (below)
    peer_manager.add_known_peer_addrs(liar_bls, liar_info);
    assert_eq!(peer_manager.gossip_publisher_bls(&victim_id), Some(liar_bls));

    // the victim's record arrives: contested, attributed to neither
    peer_manager.add_known_peer_addrs(victim_bls, victim_info.clone());
    assert_eq!(peer_manager.gossip_publisher_bls(&victim_id), None);

    // the victim connects and pushes its own record: the direct binding decides
    peer_manager.add_known_peer(victim_bls, victim_info);
    assert_eq!(peer_manager.gossip_publisher_bls(&victim_id), Some(victim_bls));
}

/// A direct binding wins over a registered record even when the bound key is not registered: an
/// observer connected as itself keeps its own peer id, whatever a registered key's record claims,
/// and its gossip then fails the publisher list as before.
#[tokio::test]
async fn test_unregistered_direct_binding_wins_over_a_registered_record() {
    let mut peer_manager = create_test_peer_manager(None);
    let (observer_bls, observer_info, observer_id) = record_info(now());
    let (liar_bls, mut liar_info, _) = record_info(now());
    liar_info.pubkey = observer_info.pubkey.clone();
    peer_manager.set_registered_validators(HashSet::from([liar_bls]));

    peer_manager.add_known_peer(observer_bls, observer_info);
    peer_manager.add_known_peer_addrs(liar_bls, liar_info);
    assert_eq!(peer_manager.gossip_publisher_bls(&observer_id), Some(observer_bls));
}

/// The attribution follows the registered set and the newest record: a key that leaves the set
/// is dropped, and a record naming a new network key moves the attribution to the new peer id.
#[tokio::test]
async fn test_record_attribution_follows_registered_set_and_newest_record() {
    let mut peer_manager = create_test_peer_manager(None);
    let (bls, info, old_id) = record_info(now());
    peer_manager.set_registered_validators(HashSet::from([bls]));
    peer_manager.add_known_peer_addrs(bls, info);
    assert_eq!(peer_manager.gossip_publisher_bls(&old_id), Some(bls));

    // a newer record under the same key names a new network key
    let (_, rotated, new_id) = record_info(now() + 1);
    peer_manager.add_known_peer_addrs(bls, rotated);
    assert_eq!(peer_manager.gossip_publisher_bls(&old_id), None);
    assert_eq!(peer_manager.gossip_publisher_bls(&new_id), Some(bls));

    // the key leaves the registered set
    peer_manager.set_registered_validators(HashSet::new());
    assert_eq!(peer_manager.gossip_publisher_bls(&new_id), None);
}

/// Evicting the attacker's dial entry must not take the victim's binding with it. The old
/// eviction followed the evicted entry's network key to find the binding to drop, and a forged
/// entry pointed that at the victim, so a full `known_peers` table silently unbound the victim on
/// the next cleanup. Bindings are now removed by the evicted BLS key.
#[tokio::test]
async fn test_evicting_a_forged_dial_entry_keeps_the_victims_binding() {
    let mut peer_manager = create_test_peer_manager(None);
    let victim_bls = *BlsKeypair::generate(&mut rand::rng()).public();
    let victim_netkey: NetworkPublicKey = NetworkKeypair::generate_ed25519().public().into();
    let victim_id: PeerId = victim_netkey.clone().into();
    let attacker_bls = *BlsKeypair::generate(&mut rand::rng()).public();

    peer_manager.add_known_peer(
        victim_bls,
        NetworkInfo {
            pubkey: victim_netkey.clone(),
            multiaddrs: vec![create_multiaddr(None)],
            timestamp: now(),
        },
    );
    peer_manager.add_known_peer_addrs(
        attacker_bls,
        NetworkInfo {
            pubkey: victim_netkey,
            multiaddrs: vec![create_multiaddr(None)],
            timestamp: now(),
        },
    );
    // make the attacker's entry the oldest so the cleanup evicts it first
    peer_manager.known_peers_time_added.insert(attacker_bls, 0);
    assert_eq!(peer_manager.peer_to_bls(&victim_id), Some(victim_bls));

    // overflow the dial table so a cleanup pass runs and evicts exactly one entry
    for _ in 0..MAX_KNOWN_PEERS {
        let bls = *BlsKeypair::generate(&mut rand::rng()).public();
        let netkey: NetworkPublicKey = NetworkKeypair::generate_ed25519().public().into();
        peer_manager.add_known_peer_addrs(
            bls,
            NetworkInfo {
                pubkey: netkey,
                multiaddrs: vec![create_multiaddr(None)],
                timestamp: now(),
            },
        );
    }

    assert!(peer_manager.auth_to_peer(attacker_bls).is_none(), "the forged entry was evicted");
    assert_eq!(
        peer_manager.peer_to_bls(&victim_id),
        Some(victim_bls),
        "evicting the forged entry must not drop the victim's binding"
    );
}

/// The validator exemption from eviction is decided by the BLS key an entry is stored under, not
/// by the network key it names. A forged entry under the attacker's key naming a committee
/// member's network key used to inherit the member's exemption, and since any BLS key can store
/// a record, an attacker could pin as many unevictable entries as it liked and defeat the cap.
#[tokio::test]
async fn test_forged_entry_naming_a_validator_is_not_exempt_from_eviction() {
    let mut peer_manager = create_test_peer_manager(None);
    let victim_bls = *BlsKeypair::generate(&mut rand::rng()).public();
    let victim_netkey: NetworkPublicKey = NetworkKeypair::generate_ed25519().public().into();
    let victim_id: PeerId = victim_netkey.clone().into();
    let attacker_bls = *BlsKeypair::generate(&mut rand::rng()).public();

    peer_manager.add_known_peer(
        victim_bls,
        NetworkInfo {
            pubkey: victim_netkey.clone(),
            multiaddrs: vec![create_multiaddr(None)],
            timestamp: now(),
        },
    );
    peer_manager.new_epoch(HashSet::from([victim_bls]), HashSet::from([victim_bls]));
    assert!(peer_manager.is_peer_validator(&victim_id));

    peer_manager.add_known_peer_addrs(
        attacker_bls,
        NetworkInfo {
            pubkey: victim_netkey,
            multiaddrs: vec![create_multiaddr(None)],
            timestamp: now(),
        },
    );
    // the forged entry is the oldest, so it is the first candidate for eviction
    peer_manager.known_peers_time_added.insert(attacker_bls, 0);

    for _ in 0..MAX_KNOWN_PEERS {
        let bls = *BlsKeypair::generate(&mut rand::rng()).public();
        let netkey: NetworkPublicKey = NetworkKeypair::generate_ed25519().public().into();
        peer_manager.add_known_peer_addrs(
            bls,
            NetworkInfo {
                pubkey: netkey,
                multiaddrs: vec![create_multiaddr(None)],
                timestamp: now(),
            },
        );
    }

    assert!(
        peer_manager.auth_to_peer(attacker_bls).is_none(),
        "naming a validator's network key must not exempt the forged entry from eviction"
    );
    assert!(peer_manager.auth_to_peer(victim_bls).is_some(), "the validator's own entry stays");
    assert_eq!(peer_manager.peer_to_bls(&victim_id), Some(victim_bls));
}

/// A peer that binds its BLS key again from a new network key leaves exactly one binding. The
/// binding table is keyed by peer id, so a plain insert kept the old peer id attributed to the
/// key: `bound_auth_to_peer` then answered either peer id, and a leaked old network key stayed
/// attributed to its former owner until restart.
#[tokio::test]
async fn test_rebinding_from_a_new_network_key_drops_the_old_binding() {
    let mut peer_manager = create_test_peer_manager(None);
    let bls = *BlsKeypair::generate(&mut rand::rng()).public();
    let old_netkey: NetworkPublicKey = NetworkKeypair::generate_ed25519().public().into();
    let old_id: PeerId = old_netkey.clone().into();
    let new_netkey: NetworkPublicKey = NetworkKeypair::generate_ed25519().public().into();
    let new_id: PeerId = new_netkey.clone().into();

    peer_manager.add_known_peer(
        bls,
        NetworkInfo {
            pubkey: old_netkey,
            multiaddrs: vec![create_multiaddr(None)],
            timestamp: now(),
        },
    );
    assert_eq!(peer_manager.bound_auth_to_peer(bls), Some(old_id));

    peer_manager.add_known_peer(
        bls,
        NetworkInfo {
            pubkey: new_netkey,
            multiaddrs: vec![create_multiaddr(None)],
            timestamp: now() + 1,
        },
    );
    assert_eq!(peer_manager.peer_to_bls(&old_id), None, "the old peer id is no longer attributed");
    assert_eq!(peer_manager.peer_to_bls(&new_id), Some(bls));
    assert_eq!(peer_manager.bound_auth_to_peer(bls), Some(new_id));
}

/// `should_skip_gossip_penalty` must refuse a committee validator: a validator that fails gossipsub
/// negotiation is a real protocol/version fault to surface, not a peer to quietly reclassify.
#[tokio::test]
async fn test_should_skip_gossip_penalty_refuses_validator() {
    let all_nodes = CommitteeFixture::builder(MemDatabase::default).build();
    let mut authorities = all_nodes.authorities();
    let authority_1 = authorities.next().expect("first authority");
    let config = authority_1.consensus_config();
    let mut peer_manager =
        PeerManager::new(config.network_config().peer_config(), PeerId::random());

    let validator_bls = *authority_1.authority().protocol_key();
    let netkey = config.key_config().primary_network_public_key();
    let validator_peer_id: PeerId = netkey.clone().into();
    let info = NetworkInfo {
        pubkey: netkey,
        multiaddrs: vec![config.primary_address()],
        timestamp: now(),
    };
    peer_manager.add_known_peer(validator_bls, info);
    peer_manager.new_epoch(config.committee_pub_keys(), config.committee_pub_keys());

    // sanity: the derived peer id is recognized as a committee validator
    assert!(peer_manager.is_peer_validator(&validator_peer_id));

    // the guard: a validator's gossip penalty is never waived, and it never becomes a relay
    assert!(!peer_manager.should_skip_gossip_penalty(&validator_peer_id));
    assert!(!peer_manager.is_relay(&validator_peer_id));
}

#[tokio::test]
async fn test_register_outgoing_connection() {
    let mut peer_manager = create_test_peer_manager(None);
    let peer_id = PeerId::random();
    let multiaddr = create_multiaddr(None);

    // Create a oneshot channel
    let (sender, receiver) = oneshot::channel();

    // Register dial attempt
    peer_manager.register_dial_attempt(peer_id, Some(sender));

    // Register outgoing connection
    let connection = ConnectionType::OutgoingConnection { multiaddr: multiaddr.clone() };
    assert!(peer_manager.register_peer_connection(&peer_id, connection));

    // Verify dial success was sent
    let result = timeout(Duration::from_millis(500), receiver).await.unwrap().unwrap();
    assert!(result.is_ok());

    // Verify peer is connected
    assert!(peer_manager.is_connected(&peer_id));
}

#[tokio::test]
async fn test_peer_limit_reached() {
    let mut peer_manager = create_test_peer_manager(None);

    // Create many connected peers to reach the limit
    let mut peer_ids = Vec::new();
    for _ in 0..50 {
        let peer_id = register_peer(&mut peer_manager, None);
        peer_ids.push(peer_id);
    }

    // Create endpoint for inbound connection
    let multiaddr = create_multiaddr(None);
    let endpoint = ConnectedPoint::Listener {
        local_addr: multiaddr.clone(),
        send_back_addr: multiaddr.clone(),
    };

    // Check if peer limit is reached
    assert!(peer_manager.peer_limit_reached(&endpoint), "Peer limit should be reached");
}

#[tokio::test]
async fn test_peers_for_exchange() {
    let mut peer_manager = create_test_peer_manager(None);

    // Register some peers
    for i in 0..5 {
        let network_key: NetworkPublicKey = NetworkKeypair::generate_ed25519().public().into();
        let peer_id: PeerId = network_key.clone().into();
        let addr = create_multiaddr(None);

        let multiaddr = addr.clone();
        let connection = ConnectionType::IncomingConnection { multiaddr };
        assert!(peer_manager.register_peer_connection(&peer_id, connection));
        let mut rng = StdRng::from_seed([i; 32]);
        let bls = *BlsKeypair::generate(&mut rng).public();
        peer_manager.add_known_peer(
            bls,
            NetworkInfo { pubkey: network_key, multiaddrs: vec![addr], timestamp: now() },
        );
    }

    // Get peers for exchange
    let exchange = peer_manager.peers_for_exchange();

    // Verify we have peers in the exchange
    assert!(!exchange.0.is_empty(), "Should have peers for exchange");

    // Each peer should have their multiaddr in the exchange
    for (_, (_, addrs)) in exchange.into_iter() {
        assert!(!addrs.is_empty(), "Each peer should have at least one multiaddr");
    }
}

#[tokio::test]
async fn test_banned_peer_dial_fails_and_ip_ban() {
    let mut peer_manager = create_test_peer_manager(None);
    let ip = random_ip_addr();
    let multiaddr = create_multiaddr(Some(ip));
    let peer_id = register_peer(&mut peer_manager, Some(multiaddr.clone()));

    // Initially IP is not banned
    assert!(!peer_manager.is_ip_banned(&ip));

    // Apply fatal penalty
    peer_manager.process_penalty(peer_id, Penalty::Fatal);

    // Clear events
    collect_all_events(&mut peer_manager);

    // Register disconnection to finalize the first ban for ip
    peer_manager.register_disconnected(&peer_id);
    assert!(!peer_manager.is_ip_banned(&ip));

    // Clear events
    let events = collect_all_events(&mut peer_manager);

    // there should be a banned event
    let banned_events = extract_events(&events, |e| matches!(e, PeerEvent::Banned(_)));
    assert!(
        matches!(
            banned_events.first().unwrap(), PeerEvent::Banned(id) if *id == peer_id
        ),
        "Expected banned event after fatal penalty"
    );

    // assert behavior stops connection
    let connection_id = ConnectionId::new_unchecked(0);
    let local = create_multiaddr(None);

    // handle banned peer id trying to reconnect
    let reconnect_attempt = peer_manager.handle_established_inbound_connection(
        connection_id,
        peer_id,
        &local,
        &multiaddr,
    );

    // assert inbound connection fails
    assert!(reconnect_attempt.is_err());

    // register different malicious peer id from same ip
    let peer_id = PeerId::random();
    let connection = ConnectionType::IncomingConnection { multiaddr: multiaddr.clone() };
    assert!(peer_manager.register_peer_connection(&peer_id, connection));

    // apply fatal penalty
    peer_manager.process_penalty(peer_id, Penalty::Fatal);

    // Register disconnection to finalize the first ban for ip
    peer_manager.register_disconnected(&peer_id);

    // verify IP is now banned after second peer banned from ip
    assert!(peer_manager.is_ip_banned(&ip));

    // assert pending dial attempt fails
    let dial_attempt =
        peer_manager.handle_pending_inbound_connection(connection_id, &local, &multiaddr);
    assert!(dial_attempt.is_err());
}

#[test]
fn test_extract_ip_from_multiaddr() {
    // test ipv4
    let ipv4 = IpAddr::V4(Ipv4Addr::new(192, 168, 1, 1));
    let addr = Multiaddr::empty().with(ipv4.into()).with(Protocol::Tcp(8080));
    assert_eq!(PeerManager::extract_ip_from_multiaddr(&addr), Some(ipv4));

    // test ipv6
    let ipv6 = IpAddr::V6(Ipv6Addr::new(0x2001, 0xdb8, 0, 0, 0, 0, 0, 1));
    let addr = Multiaddr::empty().with(ipv6.into()).with(Protocol::Tcp(8080));
    assert_eq!(PeerManager::extract_ip_from_multiaddr(&addr), Some(ipv6));

    // test no ip (e.g., only tcp)
    let addr = Multiaddr::empty().with(Protocol::Tcp(8080));
    assert_eq!(PeerManager::extract_ip_from_multiaddr(&addr), None);

    // test unsupported protocol
    let addr = Multiaddr::empty().with(Protocol::Dns("example.com".into()));
    assert_eq!(PeerManager::extract_ip_from_multiaddr(&addr), None);
}

#[tokio::test]
async fn test_has_valid_unbanned_ips_with_valid_ips() {
    let peer_manager = create_test_peer_manager(None);
    let addr = create_multiaddr(None);
    assert!(peer_manager.has_valid_unbanned_ips(&[addr]));
}

#[tokio::test]
async fn test_has_valid_unbanned_ips_with_no_valid_ips() {
    let peer_manager = create_test_peer_manager(None);
    let addr = Multiaddr::empty().with(Protocol::Tcp(8080)); // No IP

    assert!(!peer_manager.has_valid_unbanned_ips(&[addr]));
}

#[tokio::test]
async fn test_has_valid_unbanned_ips_with_banned_ip() {
    let mut peer_manager = create_test_peer_manager(None);
    let addr = create_multiaddr(None);
    let peer_id = PeerId::random();

    // connect and ban the peer to ban the ip
    let connection = ConnectionType::IncomingConnection { multiaddr: addr.clone() };
    peer_manager.register_peer_connection(&peer_id, connection);
    peer_manager.process_penalty(peer_id, Penalty::Fatal);
    peer_manager.register_disconnected(&peer_id);

    // create another peer with same ip (need 2 peers from same ip for ip ban)
    let peer_id2 = PeerId::random();
    let connection2 = ConnectionType::IncomingConnection { multiaddr: addr.clone() };
    peer_manager.register_peer_connection(&peer_id2, connection2);
    peer_manager.process_penalty(peer_id2, Penalty::Fatal);
    peer_manager.register_disconnected(&peer_id2);

    // IP should be banned
    assert!(!peer_manager.has_valid_unbanned_ips(&[addr]));
}

#[tokio::test]
async fn test_has_valid_unbanned_ips_early_return_on_banned() {
    let mut peer_manager = create_test_peer_manager(None);
    let banned_ip = random_ip_addr();
    let valid_ip = random_ip_addr();

    // ban the first ip
    let peer_id = PeerId::random();
    let addr1 = create_multiaddr(Some(banned_ip));
    let connection = ConnectionType::IncomingConnection { multiaddr: addr1.clone() };
    peer_manager.register_peer_connection(&peer_id, connection);
    peer_manager.process_penalty(peer_id, Penalty::Fatal);
    peer_manager.register_disconnected(&peer_id);

    let peer_id2 = PeerId::random();
    let connection2 = ConnectionType::IncomingConnection { multiaddr: addr1.clone() };
    peer_manager.register_peer_connection(&peer_id2, connection2);
    peer_manager.process_penalty(peer_id2, Penalty::Fatal);
    peer_manager.register_disconnected(&peer_id2);

    // create multiaddrs with banned ip first, valid ip second
    let addr2 = create_multiaddr(Some(valid_ip));

    // should return false on first banned ip (early return)
    assert!(!peer_manager.has_valid_unbanned_ips(&[addr1, addr2]));
}

#[tokio::test]
async fn test_process_peers_for_discovery_filters_duplicates() {
    let mut peer_manager = create_test_peer_manager(None);
    let peer_id = PeerId::random();
    let addr = create_multiaddr(None);
    let peer_info = PeerInfo { peer_id, addrs: vec![addr.clone()] };

    // add same peer twice
    peer_manager.process_peers_for_discovery(vec![peer_info.clone()]);
    peer_manager.process_peers_for_discovery(vec![peer_info.clone()]);

    // should only have one entry
    assert_eq!(peer_manager.discovery_peers.len(), 1);
    assert_eq!(peer_manager.discovery_peers.remove(&peer_id), Some(vec![addr]));
}

#[tokio::test]
async fn test_process_peers_for_discovery_filters_no_valid_ip() {
    let mut peer_manager = create_test_peer_manager(None);
    let peer_id = PeerId::random();
    let invalid_addr = Multiaddr::empty().with(Protocol::Tcp(8080)); // No IP
    let peer_info = PeerInfo { peer_id, addrs: vec![invalid_addr] };

    peer_manager.process_peers_for_discovery(vec![peer_info]);

    // should not be added
    assert_eq!(peer_manager.discovery_peers.len(), 0);
}

#[tokio::test]
async fn test_process_peers_for_discovery_filters_banned_ip() {
    let mut peer_manager = create_test_peer_manager(None);
    let addr = create_multiaddr(None);

    // ban the ip first (need 2 peers from same ip)
    let banned_peer1 = PeerId::random();
    let connection1 = ConnectionType::IncomingConnection { multiaddr: addr.clone() };
    peer_manager.register_peer_connection(&banned_peer1, connection1);
    peer_manager.process_penalty(banned_peer1, Penalty::Fatal);
    peer_manager.register_disconnected(&banned_peer1);

    let banned_peer2 = PeerId::random();
    let connection2 = ConnectionType::IncomingConnection { multiaddr: addr.clone() };
    peer_manager.register_peer_connection(&banned_peer2, connection2);
    peer_manager.process_penalty(banned_peer2, Penalty::Fatal);
    peer_manager.register_disconnected(&banned_peer2);

    // try to add a new peer with banned ip
    let new_peer = PeerId::random();
    let peer_info = PeerInfo { peer_id: new_peer, addrs: vec![addr] };

    peer_manager.process_peers_for_discovery(vec![peer_info]);

    // should not be added
    assert_eq!(peer_manager.discovery_peers.len(), 0);
}

#[tokio::test]
async fn test_process_peers_for_discovery_filters_connected_peers() {
    let mut peer_manager = create_test_peer_manager(None);
    let peer_id = PeerId::random();
    let addr = create_multiaddr(None);

    // connect the peer first
    let connection = ConnectionType::IncomingConnection { multiaddr: addr.clone() };
    peer_manager.register_peer_connection(&peer_id, connection);

    // try to add to discovery
    let peer_info = PeerInfo { peer_id, addrs: vec![addr] };

    peer_manager.process_peers_for_discovery(vec![peer_info]);

    // should not be added (can't dial connected peers)
    assert_eq!(peer_manager.discovery_peers.len(), 0);
}

#[tokio::test]
async fn test_process_peers_for_discovery_filters_dialing_peers() {
    let mut peer_manager = create_test_peer_manager(None);
    let peer_id = PeerId::random();
    let addr = create_multiaddr(Some(random_ip_addr()));

    // register dial attempt
    peer_manager.register_dial_attempt(peer_id, None);

    // try to add to discovery
    let peer_info = PeerInfo { peer_id, addrs: vec![addr] };

    peer_manager.process_peers_for_discovery(vec![peer_info]);

    // should not be added (already dialing)
    assert_eq!(peer_manager.discovery_peers.len(), 0);
}

#[tokio::test]
async fn test_process_peers_for_discovery_accepts_valid_peers() {
    let mut peer_manager = create_test_peer_manager(None);

    // Create multiple valid peers
    let peer1 = PeerInfo {
        peer_id: PeerId::random(),
        addrs: vec![create_multiaddr(Some(random_ip_addr()))],
    };
    let peer2 = PeerInfo {
        peer_id: PeerId::random(),
        addrs: vec![create_multiaddr(Some(random_ip_addr()))],
    };
    let peer3 = PeerInfo {
        peer_id: PeerId::random(),
        addrs: vec![create_multiaddr(Some(random_ip_addr()))],
    };

    peer_manager.process_peers_for_discovery(vec![peer1, peer2, peer3]);

    // all should be added
    assert_eq!(peer_manager.discovery_peers.len(), 3);
}

#[tokio::test]
async fn test_process_peers_for_discovery_mixed_valid_invalid() {
    let mut peer_manager = create_test_peer_manager(None);

    let valid_peer = PeerInfo {
        peer_id: PeerId::random(),
        addrs: vec![create_multiaddr(Some(random_ip_addr()))],
    };

    let invalid_peer_no_ip = PeerInfo {
        peer_id: PeerId::random(),
        addrs: vec![Multiaddr::empty().with(Protocol::Tcp(8080))],
    };

    let connected_peer_id = PeerId::random();
    let addr = create_multiaddr(Some(random_ip_addr()));
    peer_manager.register_peer_connection(
        &connected_peer_id,
        ConnectionType::IncomingConnection { multiaddr: addr.clone() },
    );
    let connected_peer = PeerInfo { peer_id: connected_peer_id, addrs: vec![addr] };

    peer_manager.process_peers_for_discovery(vec![valid_peer, invalid_peer_no_ip, connected_peer]);

    // only the valid peer should be added
    assert_eq!(peer_manager.discovery_peers.len(), 1);
}

#[tokio::test]
async fn test_discovery_heartbeat_filters_ineligible_peers() {
    let mut peer_manager = create_test_peer_manager(None);

    // add a valid peer to discovery
    let valid_peer = PeerId::random();
    let valid_addr = create_multiaddr(None);
    peer_manager.discovery_peers.insert(valid_peer, vec![valid_addr.clone()]);

    // add a peer with no valid ip
    let invalid_peer = PeerId::random();
    let invalid_addr = Multiaddr::empty().with(Protocol::Tcp(8080));
    peer_manager.discovery_peers.insert(invalid_peer, vec![invalid_addr]);

    // add a connected peer (ineligible)
    let connected_peer = PeerId::random();
    let connected_addr = create_multiaddr(None);
    peer_manager.register_peer_connection(
        &connected_peer,
        ConnectionType::IncomingConnection { multiaddr: connected_addr.clone() },
    );
    peer_manager.discovery_peers.insert(connected_peer, vec![connected_addr]);

    // run heartbeat
    peer_manager.discovery_heartbeat();

    // assert valid peer is dialing
    let valid_peer_dial_request =
        peer_manager.dial_requests.pop_front().expect("valid peer dial request");

    assert_matches!(
        valid_peer_dial_request,
        DialRequest { peer_id, multiaddrs, .. }
        if peer_id == valid_peer && multiaddrs == vec![valid_addr]
    );
    // assert all discoveries are empty
    assert!(!peer_manager.discovery_peers.contains_key(&valid_peer));
    assert!(!peer_manager.discovery_peers.contains_key(&invalid_peer));
    assert!(!peer_manager.discovery_peers.contains_key(&connected_peer));
    // assert discovery event emitted
    let event = peer_manager.events.pop_front().expect("discovery event");
    assert_matches!(event, PeerEvent::Discovery);
}

#[tokio::test]
async fn test_discovery_heartbeat_respects_target_peers() {
    let mut peer_manager = create_test_peer_manager(None);

    // connect enough peers to meet target
    let target = peer_manager.config.target_num_peers;
    for _ in 0..target {
        let peer_id = PeerId::random();
        let addr = create_multiaddr(None);
        peer_manager.register_peer_connection(
            &peer_id,
            ConnectionType::IncomingConnection { multiaddr: addr },
        );
    }

    // add max discovery peers
    let target = peer_manager.config.max_discovery_peers();
    for _ in 0..target {
        let discovery_peer = PeerId::random();
        peer_manager.discovery_peers.insert(discovery_peer, vec![create_multiaddr(None)]);
    }

    let initial_discovery_count = peer_manager.discovery_peers.len();

    // run heartbeat
    peer_manager.discovery_heartbeat();

    // should not dial any peers (target reached)
    assert_eq!(peer_manager.dial_requests.len(), 0);
    // do not emit discovery event
    assert_eq!(peer_manager.events.len(), 0);
    // discovery peers should still be in the pool
    assert_eq!(peer_manager.discovery_peers.len(), initial_discovery_count);
}

#[tokio::test]
async fn test_discovery_heartbeat_prunes_excess_peers() {
    let mut peer_manager = create_test_peer_manager(None);
    let max_discovery = peer_manager.config.max_discovery_peers();

    // Add more than max discovery peers
    let excess_count = max_discovery + 10;
    for _ in 0..excess_count {
        let peer_id = PeerId::random();
        peer_manager.discovery_peers.insert(peer_id, vec![create_multiaddr(None)]);
    }

    // too many before heartbeat
    assert!(peer_manager.discovery_peers.len() > max_discovery);

    // run heartbeat
    peer_manager.discovery_heartbeat();

    // should prune down to max (or slightly less if some were dialed)
    assert!(peer_manager.discovery_peers.len() <= max_discovery);
}

#[tokio::test]
async fn test_discovery_heartbeat_removes_banned_ip_peers() {
    let mut peer_manager = create_test_peer_manager(None);
    let addr = create_multiaddr(None);

    // Ban the IP by banning 2 peers from that IP
    let banned_peer1 = PeerId::random();
    peer_manager.register_peer_connection(
        &banned_peer1,
        ConnectionType::IncomingConnection { multiaddr: addr.clone() },
    );
    peer_manager.process_penalty(banned_peer1, Penalty::Fatal);
    peer_manager.register_disconnected(&banned_peer1);

    let banned_peer2 = PeerId::random();
    peer_manager.register_peer_connection(
        &banned_peer2,
        ConnectionType::IncomingConnection { multiaddr: addr.clone() },
    );
    peer_manager.process_penalty(banned_peer2, Penalty::Fatal);
    peer_manager.register_disconnected(&banned_peer2);

    // add a discovery peer with the banned ip
    let discovery_peer = PeerId::random();
    peer_manager.discovery_peers.insert(discovery_peer, vec![addr]);

    // run heartbeat
    peer_manager.discovery_heartbeat();

    // discovery peer with banned ip should be removed
    assert!(!peer_manager.discovery_peers.contains_key(&discovery_peer));
}

/// A connection this node refuses to track must be closed, not announced upward. Announcing it
/// leaves the application routing consensus traffic to a peer the manager does not manage.
#[tokio::test]
async fn test_refused_registration_disconnects_instead_of_announcing_the_peer() {
    let mut peer_manager = create_test_peer_manager(None);
    let peer_id = register_peer(&mut peer_manager, None);

    peer_manager.process_penalty(peer_id, Penalty::Fatal);
    peer_manager.register_disconnected(&peer_id);
    collect_all_events(&mut peer_manager);
    assert!(peer_manager.peer_banned(&peer_id), "precondition: the peer is banned");

    // the ban landed between the admission hook and this callback, which is the only way a banned
    // peer reaches registration now that both gates share one predicate
    let registered = peer_manager.register_peer_connection(
        &peer_id,
        ConnectionType::IncomingConnection { multiaddr: create_multiaddr(None) },
    );
    assert!(!registered, "precondition: registration refuses a banned peer");

    let events = collect_all_events(&mut peer_manager);
    assert!(
        !events.iter().any(|e| matches!(e, PeerEvent::PeerConnected(id, _) if *id == peer_id)),
        "announced a peer it refused to track"
    );
    assert!(
        events.iter().any(|e| matches!(e, PeerEvent::DisconnectPeer(id) if *id == peer_id)),
        "refused registration left the connection open"
    );
}

/// Heartbeat must re-dial a committee member that is neither connected nor dialing: outside this
/// path, committee dials happen only at the epoch boundary or when the node is fully isolated
/// (discovery seeding), so a member whose relay or host recovers mid-epoch would otherwise stay
/// partitioned until the next epoch.
#[tokio::test]
async fn test_heartbeat_redials_missing_committee_member() {
    let all_nodes = CommitteeFixture::builder(MemDatabase::default)
        .with_network_config(NetworkConfig::default())
        .build();
    let mut authorities = all_nodes.authorities();
    let config = authorities.next().expect("first authority").consensus_config();

    let mut rng = StdRng::seed_from_u64(33);

    // this node's own identity, itself a committee member (observers must not pester committee)
    let self_bls = *BlsKeypair::generate(&mut rng).public();
    let self_netkey: NetworkPublicKey = NetworkKeypair::generate_ed25519().public().into();
    let self_peer_id: PeerId = self_netkey.clone().into();
    let mut peer_manager = PeerManager::new(config.network_config().peer_config(), self_peer_id);
    peer_manager.add_known_peer(
        self_bls,
        NetworkInfo {
            pubkey: self_netkey,
            multiaddrs: vec![create_multiaddr(None)],
            timestamp: now(),
        },
    );

    // a fellow committee member, known but not connected
    let member_bls = *BlsKeypair::generate(&mut rng).public();
    let member_netkey: NetworkPublicKey = NetworkKeypair::generate_ed25519().public().into();
    peer_manager.add_known_peer(
        member_bls,
        NetworkInfo {
            pubkey: member_netkey,
            multiaddrs: vec![create_multiaddr(None)],
            timestamp: now(),
        },
    );

    peer_manager
        .new_epoch(HashSet::from([self_bls, member_bls]), HashSet::from([self_bls, member_bls]));

    // an unrelated peer is connected, so the node is not isolated (discovery seeding stays off)
    register_peer(&mut peer_manager, None);
    // drain anything setup may have queued
    while peer_manager.next_dial_request().is_some() {}

    peer_manager.heartbeat();

    // the redial must route through the DialBls flow, which resolves `/dnsaddr` members to
    // concrete circuits off-loop - dialing raw known_peers addresses installs the wrong
    // relay-client handler for `/dnsaddr`-advertised members
    let redials: Vec<_> = collect_all_events(&mut peer_manager)
        .iter()
        .filter_map(|e| match e {
            PeerEvent::RedialCommittee(bls) => Some(*bls),
            _ => None,
        })
        .collect();
    assert_eq!(redials, vec![member_bls], "one redial for the missing member, none for self");
    assert!(
        peer_manager.next_dial_request().is_none(),
        "no raw dial may bypass the resolving dial path"
    );
}

/// One `known_peers` entry per peer id for unregistered keys. A peer re-binding under a fresh
/// key over the same connection replaces its previous entry rather than adding to it; otherwise
/// one connection could mint keys until the table is full and honest entries are evicted. A
/// registered key's entry is a validator's dial target in its own right and stays.
#[tokio::test]
async fn test_rebinding_under_a_new_unregistered_key_replaces_the_previous_entry() {
    let mut peer_manager = create_test_peer_manager(None);
    let netkey: NetworkPublicKey = NetworkKeypair::generate_ed25519().public().into();
    let peer_id: PeerId = netkey.clone().into();
    let info = || NetworkInfo {
        pubkey: netkey.clone(),
        multiaddrs: vec![create_multiaddr(None)],
        timestamp: now(),
    };
    let key_1 = *BlsKeypair::generate(&mut rand::rng()).public();
    let key_2 = *BlsKeypair::generate(&mut rand::rng()).public();
    let key_3 = *BlsKeypair::generate(&mut rand::rng()).public();

    peer_manager.add_known_peer(key_1, info());
    peer_manager.add_known_peer(key_2, info());
    assert!(peer_manager.auth_to_peer(key_1).is_none(), "the unregistered previous key is gone");
    assert!(peer_manager.auth_to_peer(key_2).is_some());
    assert_eq!(peer_manager.peer_to_bls(&peer_id), Some(key_2));

    // a registered key keeps its entry when the same peer id re-binds under another key
    peer_manager.set_registered_validators(HashSet::from([key_2]));
    peer_manager.add_known_peer(key_3, info());
    assert!(peer_manager.auth_to_peer(key_2).is_some(), "a registered key's entry stays");
    assert!(peer_manager.auth_to_peer(key_3).is_some());
    assert_eq!(peer_manager.peer_to_bls(&peer_id), Some(key_3));
}

/// A registered validator that is not (yet) in the committee is exempt from `known_peers`
/// eviction, like a committee member: a staked candidate discovered before its seat must not
/// be aged out by observer churn before the boundary it is needed at. An unregistered entry of
/// the same age is evicted.
#[tokio::test]
async fn test_registered_candidate_is_exempt_from_known_peers_eviction() {
    let mut peer_manager = create_test_peer_manager(None);
    let info = |netkey: NetworkPublicKey| NetworkInfo {
        pubkey: netkey,
        multiaddrs: vec![create_multiaddr(None)],
        timestamp: now(),
    };
    let candidate_bls = *BlsKeypair::generate(&mut rand::rng()).public();
    let candidate_netkey: NetworkPublicKey = NetworkKeypair::generate_ed25519().public().into();
    let observer_bls = *BlsKeypair::generate(&mut rand::rng()).public();
    let observer_netkey: NetworkPublicKey = NetworkKeypair::generate_ed25519().public().into();

    peer_manager.add_known_peer(candidate_bls, info(candidate_netkey));
    peer_manager.add_known_peer(observer_bls, info(observer_netkey));
    peer_manager.set_registered_validators(HashSet::from([candidate_bls]));
    assert!(!peer_manager.peers.is_committee_key(&candidate_bls), "registered but not seated");
    // both are the oldest entries, so both are first in line for eviction
    peer_manager.known_peers_time_added.insert(candidate_bls, 0);
    peer_manager.known_peers_time_added.insert(observer_bls, 0);

    for _ in 0..MAX_KNOWN_PEERS {
        let bls = *BlsKeypair::generate(&mut rand::rng()).public();
        let netkey: NetworkPublicKey = NetworkKeypair::generate_ed25519().public().into();
        peer_manager.add_known_peer_addrs(bls, info(netkey));
    }

    assert!(peer_manager.auth_to_peer(candidate_bls).is_some(), "registered: never evicted");
    assert!(peer_manager.auth_to_peer(observer_bls).is_none(), "unregistered: evicted");
}

/// Eviction skips entries whose bound peer is connected right now. Peer ids are free, so one host
/// reconnecting under fresh identities can push the table over the cap in minutes; by age alone
/// the longest-connected honest observer would be evicted first and lose its binding while
/// still connected. The churn must only ever evict its own disconnected entries.
#[tokio::test]
async fn test_connected_observer_survives_known_peers_churn() {
    let mut peer_manager = create_test_peer_manager(None);
    let info = |netkey: NetworkPublicKey| NetworkInfo {
        pubkey: netkey,
        multiaddrs: vec![create_multiaddr(None)],
        timestamp: now(),
    };

    // an honest observer, bound from its own record and connected
    let observer_bls = *BlsKeypair::generate(&mut rand::rng()).public();
    let observer_netkey: NetworkPublicKey = NetworkKeypair::generate_ed25519().public().into();
    let observer_id: PeerId = observer_netkey.clone().into();
    let connection = ConnectionType::IncomingConnection { multiaddr: create_multiaddr(None) };
    assert!(peer_manager.register_peer_connection(&observer_id, connection));
    peer_manager.add_known_peer(observer_bls, info(observer_netkey));
    // the oldest entry in the table, so first in line by age
    peer_manager.known_peers_time_added.insert(observer_bls, 0);
    assert!(peer_manager.is_connected(&observer_id));
    assert_eq!(peer_manager.peer_to_bls(&observer_id), Some(observer_bls));

    // a host churning through fresh identities: each connects, binds its own record, leaves
    for _ in 0..(MAX_KNOWN_PEERS + 10) {
        let bls = *BlsKeypair::generate(&mut rand::rng()).public();
        let netkey: NetworkPublicKey = NetworkKeypair::generate_ed25519().public().into();
        peer_manager.add_known_peer(bls, info(netkey));
    }

    assert!(peer_manager.known_peers.len() <= MAX_KNOWN_PEERS + 1, "the cap held");
    assert!(peer_manager.auth_to_peer(observer_bls).is_some(), "the live observer kept its entry");
    assert_eq!(
        peer_manager.peer_to_bls(&observer_id),
        Some(observer_bls),
        "a connected peer must not lose its binding to someone else's churn"
    );
}

/// A fresh BLS key and network key for the configured-address tests.
fn configured_test_keys(seed: u8) -> (BlsPublicKey, NetworkPublicKey) {
    let bls = *BlsKeypair::generate(&mut StdRng::from_seed([seed; 32])).public();
    let net: NetworkPublicKey = NetworkKeypair::generate_ed25519().public().clone().into();
    (bls, net)
}

/// A signed record from the peer itself (timestamp T) outranks the committee.yaml entry
/// (timestamp 0) in `known_peers`, but the configured address is still dialed: the record's
/// addresses first, then the configured one. An unspecified address in the record (a listen
/// address published by mistake) is dropped, so it never shadows the configured one. The order
/// the two arrive in does not matter.
#[tokio::test]
async fn test_configured_addr_dialed_alongside_record() {
    let configured: Multiaddr = "/ip4/184.32.201.190/udp/49101/quic-v1".parse().unwrap();
    let unspecified: Multiaddr = "/ip4/0.0.0.0/udp/49101/quic-v1".parse().unwrap();
    let unspecified6: Multiaddr = "/ip6/::/udp/49101/quic-v1".parse().unwrap();
    let learned: Multiaddr = "/ip4/10.0.0.7/udp/49101/quic-v1".parse().unwrap();

    for record_first in [true, false] {
        let mut peer_manager = create_test_peer_manager(None);
        let (bls, net) = configured_test_keys(7);
        let peer_id: PeerId = net.clone().into();
        let config =
            NetworkInfo { pubkey: net.clone(), multiaddrs: vec![configured.clone()], timestamp: 0 };
        let record = NetworkInfo {
            pubkey: net.clone(),
            multiaddrs: vec![unspecified.clone(), learned.clone(), unspecified6.clone()],
            timestamp: now(),
        };

        if record_first {
            // restart: the store preload lands first, then committee.yaml
            peer_manager.add_known_peer_addrs(bls, record.clone());
            peer_manager.add_configured_peer(bls, config);
        } else {
            peer_manager.add_configured_peer(bls, config);
            peer_manager.add_known_peer_addrs(bls, record.clone());
        }

        assert_eq!(
            peer_manager.known_peer_timestamp(&bls),
            Some(record.timestamp),
            "the record stays the newest entry (record_first: {record_first})"
        );
        assert_eq!(
            peer_manager.auth_to_peer(bls),
            Some((peer_id, vec![learned.clone(), configured.clone()])),
            "record addresses then configured, unspecified dropped (record_first: {record_first})"
        );
    }
}

/// A record carrying only `0.0.0.0` leaves the configured address as the sole dial target:
/// the isolated-observer case, where the stored record outranked committee.yaml and every dial
/// went to an address the transport refuses locally.
#[tokio::test]
async fn test_unspecified_only_record_falls_back_to_configured() {
    let mut peer_manager = create_test_peer_manager(None);
    let (bls, net) = configured_test_keys(8);
    let peer_id: PeerId = net.clone().into();
    let configured: Multiaddr = "/ip4/184.32.201.190/udp/49101/quic-v1".parse().unwrap();

    peer_manager.add_known_peer_addrs(
        bls,
        NetworkInfo {
            pubkey: net.clone(),
            multiaddrs: vec!["/ip4/0.0.0.0/udp/49101/quic-v1".parse().unwrap()],
            timestamp: now(),
        },
    );
    assert_eq!(
        peer_manager.auth_to_peer(bls),
        Some((peer_id, vec![])),
        "without configuration there is nothing dialable"
    );

    peer_manager.add_configured_peer(
        bls,
        NetworkInfo { pubkey: net, multiaddrs: vec![configured.clone()], timestamp: 0 },
    );
    assert_eq!(peer_manager.auth_to_peer(bls), Some((peer_id, vec![configured])));
}

/// A newer record naming another network key is a rotation: the configured address belongs to
/// the old identity and is not merged into the new one's dial list (the handshake would fail).
#[tokio::test]
async fn test_configured_addr_not_merged_after_key_rotation() {
    let mut peer_manager = create_test_peer_manager(None);
    let (bls, old_net) = configured_test_keys(9);
    let new_net: NetworkPublicKey = NetworkKeypair::generate_ed25519().public().clone().into();
    let new_peer_id: PeerId = new_net.clone().into();
    let rotated: Multiaddr = "/ip4/10.0.0.9/udp/49101/quic-v1".parse().unwrap();

    peer_manager.add_configured_peer(
        bls,
        NetworkInfo {
            pubkey: old_net,
            multiaddrs: vec!["/ip4/184.32.201.190/udp/49101/quic-v1".parse().unwrap()],
            timestamp: 0,
        },
    );
    peer_manager.add_known_peer_addrs(
        bls,
        NetworkInfo { pubkey: new_net, multiaddrs: vec![rotated.clone()], timestamp: now() },
    );

    assert_eq!(peer_manager.auth_to_peer(bls), Some((new_peer_id, vec![rotated])));
}

/// The configured address is not repeated when the record carries the same one.
#[tokio::test]
async fn test_configured_addr_deduplicated() {
    let mut peer_manager = create_test_peer_manager(None);
    let (bls, net) = configured_test_keys(10);
    let peer_id: PeerId = net.clone().into();
    let addr: Multiaddr = "/ip4/184.32.201.190/udp/49101/quic-v1".parse().unwrap();

    peer_manager.add_configured_peer(
        bls,
        NetworkInfo { pubkey: net.clone(), multiaddrs: vec![addr.clone()], timestamp: 0 },
    );
    peer_manager.add_known_peer_addrs(
        bls,
        NetworkInfo { pubkey: net, multiaddrs: vec![addr.clone()], timestamp: now() },
    );

    assert_eq!(peer_manager.auth_to_peer(bls), Some((peer_id, vec![addr])));
}

/// A relay-reached member's configured `/dnsaddr` is not merged while its record carries
/// something dialable: any `/dnsaddr` in the list makes `DialBls` wait on a DNS lookup before
/// dialing, and the record already holds the circuits. It is the fallback only when the record
/// leaves nothing to dial.
#[tokio::test]
async fn test_configured_dnsaddr_only_when_record_has_nothing_dialable() {
    let dnsaddr: Multiaddr = "/dnsaddr/validator.example.com".parse().unwrap();
    let circuit: Multiaddr = "/ip4/10.0.0.5/udp/50002/quic-v1".parse().unwrap();
    let unspecified: Multiaddr = "/ip4/0.0.0.0/udp/49101/quic-v1".parse().unwrap();
    let (bls, net) = configured_test_keys(11);
    let peer_id: PeerId = net.clone().into();
    // the bare identity an outbound-only node publishes: names the peer, no way to reach it, so it
    // is neither dialable nor dialed
    let identity_only = Multiaddr::empty().with(Protocol::P2p(peer_id));

    for (record_addrs, expected) in [
        (vec![circuit.clone()], vec![circuit.clone()]),
        (vec![unspecified.clone()], vec![dnsaddr.clone()]),
        (vec![], vec![dnsaddr.clone()]),
        (vec![identity_only.clone()], vec![dnsaddr.clone()]),
    ] {
        let mut peer_manager = create_test_peer_manager(None);

        peer_manager.add_configured_peer(
            bls,
            NetworkInfo { pubkey: net.clone(), multiaddrs: vec![dnsaddr.clone()], timestamp: 0 },
        );
        peer_manager.add_known_peer_addrs(
            bls,
            NetworkInfo { pubkey: net.clone(), multiaddrs: record_addrs.clone(), timestamp: now() },
        );

        assert_eq!(
            peer_manager.auth_to_peer(bls),
            Some((peer_id, expected)),
            "record addresses: {record_addrs:?}"
        );
    }
}

/// The `advertised_peer_addr_*` metric reports what each record claims, not the dial list: an
/// unspecified address a peer publishes stays visible there, and the configured address merged
/// into the dial list does not appear.
#[tokio::test]
async fn test_known_peer_addrs_report_record_not_dial_list() {
    let mut peer_manager = create_test_peer_manager(None);
    let (bls, net) = configured_test_keys(12);
    let peer_id: PeerId = net.clone().into();
    let unspecified: Multiaddr = "/ip4/0.0.0.0/udp/49101/quic-v1".parse().unwrap();

    peer_manager.add_configured_peer(
        bls,
        NetworkInfo {
            pubkey: net.clone(),
            multiaddrs: vec!["/ip4/184.32.201.190/udp/49101/quic-v1".parse().unwrap()],
            timestamp: 0,
        },
    );
    peer_manager.add_known_peer_addrs(
        bls,
        NetworkInfo { pubkey: net, multiaddrs: vec![unspecified.clone()], timestamp: now() },
    );

    assert_eq!(peer_manager.known_peer_addrs(), vec![(peer_id, unspecified)]);
}

/// The isolated node's other way out: with nothing connected and no discovery candidates, the
/// heartbeat seeds discovery from `known_peers`. A peer whose record carries only `0.0.0.0` is
/// seeded with its configured address and dialed there, never at `0.0.0.0`.
#[tokio::test]
async fn test_isolated_heartbeat_seeds_configured_addr_not_unspecified() {
    let mut peer_manager = create_test_peer_manager(None);
    let (bls, net) = configured_test_keys(13);
    let peer_id: PeerId = net.clone().into();
    let configured: Multiaddr = "/ip4/184.32.201.190/udp/49101/quic-v1".parse().unwrap();

    // restart order: the stored 0.0.0.0 record, then committee.yaml
    peer_manager.add_known_peer_addrs(
        bls,
        NetworkInfo {
            pubkey: net.clone(),
            multiaddrs: vec!["/ip4/0.0.0.0/udp/49101/quic-v1".parse().unwrap()],
            timestamp: now(),
        },
    );
    peer_manager.add_configured_peer(
        bls,
        NetworkInfo { pubkey: net, multiaddrs: vec![configured.clone()], timestamp: 0 },
    );
    assert!(peer_manager.connected_or_dialing_peers().is_empty());

    peer_manager.discovery_heartbeat();

    let dial = peer_manager.dial_requests.pop_front().expect("the isolated node dials the peer");
    assert_matches!(
        dial,
        DialRequest { peer_id: dialed, multiaddrs, .. }
        if dialed == peer_id && multiaddrs == vec![configured]
    );
}

/// The inbound gate counts distinct peers, never connections, and an important peer bypasses even
/// that count: a committee member is admitted for every connection it opens, at and past the cap.
#[tokio::test]
async fn test_committee_member_connections_are_unbounded() {
    let all_nodes = CommitteeFixture::builder(MemDatabase::default).build();
    let mut authorities = all_nodes.authorities();
    let authority_1 = authorities.next().expect("first authority");
    let authority_2 = authorities.next().expect("second authority");
    let config = authority_1.consensus_config();
    let config_2 = authority_2.consensus_config();
    let mut peer_manager =
        PeerManager::new(config.network_config().peer_config(), PeerId::random());

    // resolve authority_2 and seat the committee, so it is a current validator
    peer_manager.add_known_peer(
        *authority_2.authority().protocol_key(),
        NetworkInfo {
            pubkey: config_2.key_config().primary_network_public_key(),
            multiaddrs: vec![config_2.primary_address()],
            timestamp: now(),
        },
    );
    peer_manager.new_epoch(config.committee_pub_keys(), config.committee_pub_keys());
    let member: PeerId = config_2.key_config().primary_network_public_key().into();
    assert!(peer_manager.is_peer_validator(&member), "precondition: seated member");

    // fill the inbound cap with ordinary peers
    let max_peers = config.network_config().peer_config().max_peers();
    while peer_manager.connected_or_dialing_peers().len() < max_peers {
        register_peer(&mut peer_manager, None);
    }
    assert!(peer_manager.peer_inbound_limit_reached(), "precondition: cap reached");

    // an ordinary newcomer is refused at the cap
    let local = create_multiaddr(None);
    let refused = peer_manager.handle_established_inbound_connection(
        ConnectionId::new_unchecked(0),
        PeerId::random(),
        &local,
        &create_multiaddr(None),
    );
    assert!(refused.is_err(), "ordinary peer admitted past the cap");

    // the member is admitted for every one of many simultaneous connections
    const CONNECTIONS: usize = 1_000;
    for i in 0..CONNECTIONS {
        let remote = create_multiaddr(None);
        let admitted = peer_manager.handle_established_inbound_connection(
            ConnectionId::new_unchecked(i + 1),
            member,
            &local,
            &remote,
        );
        // INVARIANT (inverted for a fix): admitted.is_err() once i >= per-peer connection limit
        assert!(admitted.is_ok(), "connection {i} from a committee member was refused");
        assert!(peer_manager.register_peer_connection(
            &member,
            ConnectionType::IncomingConnection { multiaddr: remote }
        ));
    }

    // connections are counted (saturating u8) but nothing ever enforces the count
    let status = *peer_manager.peers.get_peer(&member).expect("tracked").connection_status();
    assert_matches!(status, ConnectionStatus::Connected { num_in: u8::MAX, .. });
    // and the distinct-peer count the gate uses never moved
    assert_eq!(peer_manager.connected_or_dialing_peers().len(), max_peers + 1);
}

/// Below the cap, an ordinary (non-important) peer may also open any number of connections: extra
/// connections from an already connected peer do not move the distinct-peer count the gate reads.
#[tokio::test]
async fn test_ordinary_peer_extra_connections_are_not_counted() {
    let mut peer_manager = create_test_peer_manager(None);
    let local = create_multiaddr(None);
    let peer = PeerId::random();
    for i in 0..1_000usize {
        let remote = create_multiaddr(None);
        assert!(peer_manager
            .handle_established_inbound_connection(
                ConnectionId::new_unchecked(i),
                peer,
                &local,
                &remote
            )
            .is_ok());
        assert!(peer_manager.register_peer_connection(
            &peer,
            ConnectionType::IncomingConnection { multiaddr: remote }
        ));
    }
    assert_eq!(peer_manager.connected_or_dialing_peers().len(), 1);
}
