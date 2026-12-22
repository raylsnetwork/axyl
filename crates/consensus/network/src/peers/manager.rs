//! Manage peer connection status and reputation.

use super::{
    all_peers::AllPeers,
    cache::BannedPeerCache,
    dial_backoff::{DialBackoff, DialFailureKind, RoutingRemoval, ROUTING_REMOVAL_FAILURES},
    status::{DisconnectReason, NewConnectionStatus},
    types::{
        ConnectionDirection, ConnectionLimitExceeded, ConnectionType, DialRequest, PeerAction,
    },
    PeerEvent, PeerExchangeMap, Penalty,
};
use crate::{
    error::NetworkError,
    peers::status::ConnectionStatus,
    send_or_log_error,
    types::{NetworkInfo, NetworkResult},
};
use libp2p::{kad::PeerInfo, multiaddr::Protocol, Multiaddr, PeerId};
use rand::seq::{IteratorRandom as _, SliceRandom as _};
use rayls_infrastructure_config::PeerConfig;
use rayls_infrastructure_types::{now, BlsPublicKey, NetworkPublicKey};
use std::{
    collections::{hash_map::Entry, HashMap, HashSet, VecDeque},
    net::IpAddr,
    task::Context,
    time::Instant,
};
use tokio::sync::oneshot;
use tracing::{debug, error, info, trace, warn};

#[cfg(test)]
use libp2p::core::ConnectedPoint;

/// Rayls: Maximum known peers to track.
const MAX_KNOWN_PEERS: usize = 2000;

/// How long a relay hop noted at dial time stays a candidate without a circuit being established
/// through it. Long enough to cover a slow relay leg plus the circuit handshake; a hop that
/// produced nothing in this time is a failed dial or a peer id that is not a relay at all.
const PENDING_RELAY_HOP_TTL_SECS: u64 = 60;

/// Sizes of the peer manager's relay peer addr sets (see [`PeerManager::relay_set_sizes`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RelaySetSizes {
    /// Relays granted the exemptions: configured, or with a live circuit.
    pub registered: usize,
    /// Relays from this node's own configuration.
    pub configured: usize,
    /// Hops of circuits being dialed through, awaiting a circuit.
    pub pending: usize,
    /// Live circuits through registered relays, summed over relays.
    pub circuits: usize,
}

#[cfg(test)]
#[path = "../tests/peer_manager.rs"]
mod peer_manager;

/// The type to manage peers.
pub(crate) struct PeerManager {
    /// Config
    config: PeerConfig,
    /// The interval to perform maintenance.
    heartbeat: tokio::time::Interval,
    /// All peers for the manager.
    peers: AllPeers,
    /// The collection of bls public keys to known peers.
    /// This should incude the current and next couple of committee members network info.
    /// This is used for bootstrapping and to make sure we know the network settings of committee
    /// members.
    known_peers: HashMap<BlsPublicKey, NetworkInfo>,

    /// The time a peer was added to the known peers list. Used for pruning old entries when the
    /// list
    known_peers_time_added: HashMap<BlsPublicKey, u64>,

    /// The addresses this node's own configuration gives for an authority (committee.yaml
    /// bootstrap entries, trusted and explicit peers), with the network key they were given for.
    ///
    /// Kept apart from `known_peers` because neither source may replace the other there: a
    /// peer's signed record is newer than any configured entry and must win (the peer moved, the
    /// file is stale), yet the record may carry addresses this node cannot dial (an unspecified
    /// listen address published by mistake), and then the configured address is the only way
    /// back in. So the dial view merges both (see [`Self::dial_addrs`]). Bounded by the
    /// configuration, never evicted.
    configured_addrs: HashMap<BlsPublicKey, (NetworkPublicKey, Vec<Multiaddr>)>,

    /// PeerId -> BlsPublicKey for know peers.
    known_peerids: HashMap<PeerId, BlsPublicKey>,
    /// Every registered validator: the committee, the lookahead, and each key the registry
    /// holds in a non-exited status. Refreshed by [`Self::new_epoch`].
    ///
    /// Node records are kept in the kad store for these keys only, and their `known_peers`
    /// entries are never evicted. Registering needs a governance allowlist entry and the minimum
    /// stake, so the set is bounded by governance and economics rather than by how fast a peer
    /// can mint keys. Every other peer is identified by
    /// its connection alone: an owner-delivered record binds its peer id, holds one
    /// `known_peers` entry per peer id until replaced or evicted, and is never persisted.
    registered_validators: HashSet<BlsPublicKey>,
    /// PeerId -> BlsPublicKey for registered validators, taken from the record this node holds
    /// for each one, whoever delivered it. Used to attribute gossip only, never requests, and a
    /// penalty is never resolved to the peer id a record names: see
    /// [`Self::gossip_publisher_bls`]. Rebuilt by [`Self::rebuild_registered_record_peerids`].
    registered_record_peerids: HashMap<PeerId, BlsPublicKey>,
    /// A queue of events that the `PeerManager` is waiting to produce.
    events: VecDeque<PeerEvent>,
    /// A queue of peers to dial.
    dial_requests: VecDeque<DialRequest>,
    /// Tracks temporarily banned peers to prevent immediate reconnection attempts.
    ///
    /// This LRU cache manages a time-based ban list that operates independently
    /// from the peer's state. Characteristics:
    ///
    /// - Prevents reconnection attempts at the network layer without affecting the peer's stored
    ///   state
    /// - Peers appear to be banned for connection purposes while still having a non-banned state
    ///   in the database
    /// - Ban records persist even after a peer is removed from the database, allowing rejection of
    ///   unknown peers based on previous temporary bans
    /// - Control the time-based LRU cache mechanism by leveraging the PeerManager's heartbeat
    ///   cycle for maintenance instead of requiring separate polling
    /// - The actual ban duration has a resolution limited by the heartbeat interval, as cache
    ///   cleanup occurs during heartbeat events
    ///
    /// The implementation uses `FnvHashSet` instead of the default Rust hasher `SipHash`
    /// for improved performance for short keys.
    temporarily_banned: BannedPeerCache<PeerId>,
    /// Potential peers discovered through kad.
    ///
    /// These peers are not connected and reserved for dial attempts at heartbeat intervals if
    /// connections drop.
    discovery_peers: HashMap<PeerId, Vec<Multiaddr>>,
    /// Consecutive heartbeats with zero connected peers for dial backoff.
    isolation_streak: u32,
    /// Circuit-relay-v2 servers referenced by peers' `/p2p-circuit` addresses.
    ///
    /// Relays only speak the circuit protocol, not the consensus protocols (gossipsub, kad,
    /// req/res). The direct leg to a relay carries this node's reservation and every circuit
    /// routed through it, so these peer ids are exempt from *pruning*, kept out of kad and
    /// skipped by request fan-out. They are NOT exempt from penalties: no remaining penalty fires
    /// for merely lacking a protocol (`GossipsubNotSupported` is penalty-free), so anything that
    /// does score a relay is behaviour -- authoring gossip, sending requests, delivering kad
    /// records -- that a relay never exhibits, and it is banned like any other peer.
    ///
    /// Membership is evidence-based, never claim-based. A peer id gets here either from this
    /// node's own configuration ([`Self::configured_relays`]) or because a `/p2p-circuit`
    /// connection through it is actually established ([`Self::relay_circuits`]). A circuit
    /// address inside a peer's kad record or peer-exchange entry is a claim by that peer and
    /// grants nothing: a validator could otherwise name every honest validator as "its relay"
    /// in one valid record and have every node exclude them from fetches, keep them out of kad
    /// and never prune them, an eclipse of the sync paths built from address strings.
    relay_peers: HashSet<PeerId>,
    /// Relays from this node's own configuration: its external circuit address, the relays it
    /// reserves on, and the committee's `/dnsaddr` relays. Registered for the life of the
    /// process, whether or not a circuit is currently open through them.
    configured_relays: HashSet<PeerId>,
    /// Live `/p2p-circuit` connections per relay. A relay that is not configured is registered
    /// while this is non-zero and dropped again when its last circuit closes.
    relay_circuits: HashMap<PeerId, usize>,
    /// Relay hops named by circuit addresses this node is currently dialing through, with the
    /// time they were noted. Not relays yet: the direct leg to the hop comes up before the
    /// circuit does, and it must be classified and kept out of kad in that window. Nothing else
    /// is granted, and an entry that never turns into a circuit expires on the heartbeat.
    pending_relay_hops: HashMap<PeerId, u64>,
    /// Established connections per peer, as the swarm counts them on every opened and closed
    /// connection. A peer is removed when its last connection closes.
    established_connections: HashMap<PeerId, usize>,
    /// Consecutive failed dials of peers that are not exempt (see
    /// [`Self::exempt_from_dial_backoff`]), and the back-off they impose on dialing them again.
    dial_backoff: DialBackoff,
    /// This node's own peer id.
    ///
    /// Used to skip self when re-dialing missing committee members (this node appears in its own
    /// committee and known-peers maps) and to detect whether this node is itself a committee
    /// member.
    local_peer_id: PeerId,
}

impl PeerManager {
    /// Create a new instance of Self.
    pub(crate) fn new(config: &PeerConfig, local_peer_id: PeerId) -> Self {
        let heartbeat =
            tokio::time::interval(tokio::time::Duration::from_secs(config.heartbeat_interval));

        let peers = AllPeers::new(
            config.dial_timeout,
            config.max_banned_peers,
            config.max_disconnected_peers,
            config.score_config,
        );
        let temporarily_banned = BannedPeerCache::new(config.excess_peers_reconnection_timeout);

        Self {
            config: *config,
            heartbeat,
            peers,
            known_peers: Default::default(),
            known_peers_time_added: Default::default(),
            configured_addrs: Default::default(),
            known_peerids: Default::default(),
            registered_validators: Default::default(),
            registered_record_peerids: Default::default(),
            events: Default::default(),
            dial_requests: Default::default(),
            isolation_streak: 0,
            temporarily_banned,
            discovery_peers: Default::default(),
            relay_peers: Default::default(),
            configured_relays: Default::default(),
            relay_circuits: Default::default(),
            pending_relay_hops: Default::default(),
            established_connections: Default::default(),
            dial_backoff: Default::default(),
            local_peer_id,
        }
    }

    /// Explicitly add a "trusted" peer and dial it.
    ///
    /// These peers are considered "trusted" and do not receive penalties.
    /// This does not unban ips and should only be called during initialization.
    pub(crate) fn add_trusted_peer_and_dial(
        &mut self,
        bls_key: BlsPublicKey,
        info: NetworkInfo,
        reply: oneshot::Sender<NetworkResult<()>>,
    ) {
        let peer_id: PeerId = info.pubkey.clone().into();
        let multiaddr = info.multiaddrs.clone();
        self.peers.add_trusted_peer(bls_key, info.pubkey.clone(), multiaddr.clone());

        // remove from temporary banned and warn if peer was banned
        if self.temporarily_banned.remove(&peer_id) {
            warn!(target: "peer-manager", ?peer_id, "removed trusted peer from temporarily banned list");
        }
        debug!(target: "peer-manager", ?peer_id, "Inserting trusted peer into known_peers");
        self.add_configured_peer(bls_key, info);

        debug!(target: "peer-manager", ?peer_id, "Dialing trusted peer");
        self.dial_peer(peer_id, multiaddr, Some(reply));
    }

    /// Process the request to dial a peer.
    pub(crate) fn dial_peer(
        &mut self,
        peer_id: PeerId,
        multiaddrs: Vec<Multiaddr>,
        reply: Option<oneshot::Sender<NetworkResult<()>>>,
    ) {
        // A circuit dial rides on a direct leg to the relay named in the address, and that leg
        // comes up before the circuit does. Note the hop so the leg is classified as a relay leg
        // and kept out of kad meanwhile; it becomes a registered relay only once the circuit is
        // actually established (`relay_circuit_established`). No-op for non-circuit addresses.
        //
        // Deliberately BEFORE the early returns below, not after. The two placements fail in
        // opposite directions and the costs are not symmetric. Noting late can miss the hop:
        // `Dialing` means an earlier request is already in flight, possibly started by kademlia
        // or with an address set that carried no circuit, and `Connected` means the leg is
        // already up and the next reconnect through this circuit address needs the hop known.
        // A hop that is not a candidate when its leg comes up is classified as an ordinary
        // direct connection, added to our kad routing table and sent our record; other nodes
        // then discover and dial the relay as a peer and ban it for not speaking the consensus
        // protocols, which on a shared IP takes real peers down with it. Noting early costs
        // nothing: a candidate grants no exemption, is skipped by fan-out and the kad add for
        // one TTL and is then forgotten, and `note_relay_hops_from_addrs` never notes a bound
        // peer and never extends an existing TTL, so a rejected dial cannot be used to park a
        // peer id here.
        self.note_relay_hops_from_addrs(&multiaddrs);
        // return early if peer is banned, connected, or currently being dialed
        if let Some(peer) = self.peers.get_peer(&peer_id) {
            match peer.connection_status() {
                ConnectionStatus::Banned { .. } => {
                    // report error - dial banned peer
                    let error = NetworkError::DialBannedPeer(format!("Peer {peer_id} is banned"));
                    warn!(target: "peer-manager", ?error, "invalid dial request");
                    if let Some(reply) = reply {
                        send_or_log_error!(
                            reply,
                            Err(error),
                            "DialPeer- Peer Banned",
                            peer = peer_id
                        );
                    }
                    return;
                }
                ConnectionStatus::Dialing { .. } => {
                    // report error - dialing already in progress
                    let error = NetworkError::AlreadyDialing(format!("Already dialing {peer_id}"));
                    debug!(target: "peer-manager", ?error, "invalid dial request");
                    if let Some(reply) = reply {
                        send_or_log_error!(
                            reply,
                            Err(error),
                            "DialPeer- Already dialing",
                            peer = peer_id
                        );
                    }
                    return;
                }
                ConnectionStatus::Connected { .. } => {
                    // report error - dialing already connected
                    let error =
                        NetworkError::AlreadyConnected(format!("Already connected {peer_id}"));
                    debug!(target: "peer-manager", ?error, "invalid dial request");
                    if let Some(reply) = reply {
                        send_or_log_error!(
                            reply,
                            Err(error),
                            "DialPeer- Already connected",
                            peer = peer_id
                        );
                    }
                    return;
                }
                _ => { /* ignore */ }
            }
        }
        // refuse while the peer's recent dials failed: it is likely gone, and each attempt waits
        // out a dial timeout for nothing
        if self.dial_backed_off(&peer_id, Instant::now()) {
            let error =
                NetworkError::Dial(format!("dial back-off for {peer_id}: recent dials failed"));
            debug!(target: "peer-manager", ?error, "invalid dial request");
            if let Some(reply) = reply {
                send_or_log_error!(reply, Err(error), "DialPeer- Back-off", peer = peer_id);
            }
            return;
        }
        // schedule swarm to dial peer
        debug!(target: "peer-manager", ?peer_id, "sending dial request to swarm");
        let request = DialRequest { peer_id, multiaddrs, reply };
        self.dial_requests.push_back(request);
    }

    /// Whether this node keeps dialing `peer_id` however often its dials fail.
    ///
    /// Committee members (current and departing), trusted peers and registered validators are
    /// dialed from their configured or recorded addresses whatever the kad routing table holds,
    /// and they must stay in it for lookups.
    ///
    /// Relays are exempt when they carry traffic this node must keep: the relays from its own
    /// configuration (its reservation, the committee's `/dnsaddr` relays), and any relay that is
    /// the hop of a circuit address one of the peers above currently holds. Backing such a relay
    /// off would cut that peer off for as long as the back-off runs, since every circuit dial to
    /// it is refused at the relay leg. The second kind is decided from the current state on each
    /// call, so a relay stops being exempt as soon as the peer behind it does (it left the
    /// committee and the registry). Other relays are backed off like any peer.
    ///
    /// None of these is backed off or removed from routing.
    pub(super) fn exempt_from_dial_backoff(&self, peer_id: &PeerId) -> bool {
        self.exempt_peer(peer_id)
            || self.configured_relays.contains(peer_id)
            || self.relays_for_exempt_peer(peer_id)
    }

    /// Committee members (current and departing), trusted peers and registered validators.
    fn exempt_peer(&self, peer_id: &PeerId) -> bool {
        self.peer_is_important(peer_id)
            || self
                .known_peerids
                .get(peer_id)
                .is_some_and(|bls_key| self.registered_validators.contains(bls_key))
    }

    /// Whether `relay` is the hop of a circuit address held, configured or recorded, for an exempt
    /// peer (see [`Self::exempt_peer`]).
    ///
    /// Walks every held address, so it is meant for the rare calls it gets: a dial to a peer whose
    /// back-off runs, or a failed dial.
    fn relays_for_exempt_peer(&self, relay: &PeerId) -> bool {
        let is_hop = |addrs: &[Multiaddr]| {
            addrs.iter().any(|addr| crate::types::circuit_relay_peer_id(addr) == Some(*relay))
        };
        let recorded = self
            .known_peers
            .values()
            .map(|info| (PeerId::from(info.pubkey.clone()), &info.multiaddrs));
        let configured = self
            .configured_addrs
            .values()
            .map(|(pubkey, addrs)| (PeerId::from(pubkey.clone()), addrs));
        recorded
            .chain(configured)
            .any(|(peer_id, addrs)| is_hop(addrs) && self.exempt_peer(&peer_id))
    }

    /// Whether a dial to `peer_id` is refused at `now` because its recent dials failed.
    pub(super) fn dial_backed_off(&self, peer_id: &PeerId, now: Instant) -> bool {
        self.dial_backoff.is_backing_off(peer_id, now) && !self.exempt_from_dial_backoff(peer_id)
    }

    /// Record a dial to `peer_id` that reached the network and failed at `now`.
    ///
    /// Starts or extends the peer's back-off. A remote that proved to be another peer has
    /// `wrong_address`, where it was reached, removed from the kad routing table; from the
    /// failure threshold on, the whole peer is removed from it. Exempt peers are not tracked.
    ///
    /// The discovery candidates need nothing here: a peer in back-off is not eligible for
    /// discovery (see [`Self::eligible_for_discovery`]), so it leaves them at its first failure.
    pub(super) fn record_dial_failure(
        &mut self,
        peer_id: PeerId,
        kind: DialFailureKind,
        wrong_address: Option<Multiaddr>,
        now: Instant,
    ) {
        if self.exempt_from_dial_backoff(&peer_id) {
            return;
        }
        let outcome = self.dial_backoff.record_failure(peer_id, kind, now);
        debug!(
            target: "peer-manager",
            ?peer_id,
            ?kind,
            failures = outcome.failures,
            backoff = ?outcome.backoff,
            "dial failed - backing off"
        );
        match outcome.routing {
            RoutingRemoval::Keep => {}
            RoutingRemoval::Address => {
                // `Address` is only produced for a wrong peer id, which always carries the address
                let Some(address) = wrong_address else { return };
                info!(
                    target: "peer-manager",
                    ?peer_id,
                    ?address,
                    "dial reached another peer - removing the address from the kad routing table"
                );
                self.push_event(PeerEvent::RemoveFromRouting { peer_id, address: Some(address) });
            }
            RoutingRemoval::Peer => {
                // logged once at the threshold; later failures repeat a removal that is a no-op
                // unless an address was left behind
                if outcome.failures == ROUTING_REMOVAL_FAILURES {
                    info!(
                        target: "peer-manager",
                        ?peer_id,
                        ?kind,
                        failures = outcome.failures,
                        "removing unreachable peer from the kad routing table"
                    );
                }
                self.push_event(PeerEvent::RemoveFromRouting { peer_id, address: None });
            }
        }
    }

    /// A connection to `peer_id` was established, in either direction: the peer is reachable, so
    /// its dial back-off ends.
    pub(super) fn clear_dial_backoff(&mut self, peer_id: &PeerId) {
        if self.dial_backoff.clear(peer_id) {
            debug!(target: "peer-manager", ?peer_id, "connected - dial back-off cleared");
        }
    }

    /// Peers with failed dials currently tracked for back-off.
    #[cfg(test)]
    pub(super) fn dial_backoff_len(&self) -> usize {
        self.dial_backoff.len()
    }

    /// Check if this peer is already registered as dialing.
    ///
    /// Self and kad behaviors can initiate dial attempts. This is used to filter pending outbound
    /// connections.
    pub(super) fn dial_attempt_already_registered(&self, peer_id: &PeerId) -> bool {
        self.peers.get_peer(peer_id).is_some_and(|peer| peer.connection_status().is_dialing())
    }

    /// Push a [PeerEvent].
    pub(super) fn push_event(&mut self, event: PeerEvent) {
        self.events.push_back(event);
    }

    /// Register a dial attempt to return the result to caller.
    ///
    /// This method initializes the peer and sets the connection to `Dialing`.
    /// If a dial attempt was already registered, the reply channel is updated.
    pub(super) fn register_dial_attempt(
        &mut self,
        peer_id: PeerId,
        reply: Option<oneshot::Sender<NetworkResult<()>>>,
    ) {
        self.peers.register_dial_attempt(peer_id, reply);
    }

    /// Return the next dial request if it exists.
    pub(super) fn next_dial_request(&mut self) -> Option<DialRequest> {
        self.dial_requests.pop_front()
    }

    /// Notify the caller that a dial attempt was successful.
    pub(super) fn notify_dial_result(&mut self, peer_id: &PeerId, result: NetworkResult<()>) {
        self.peers.notify_dial_result(peer_id, result);
    }

    /// Poll events.
    ///
    /// This method is called when the peer manager is `poll`ed by the swarm.
    /// The next event is returned, unless there are no events to pass to the swarm.
    /// When events are empty, the capacity of the vector is shrunk as much as possible.
    pub(super) fn poll_events(&mut self) -> Option<PeerEvent> {
        if self.events.is_empty() {
            // expect ~32 events
            if self.events.capacity() > 64 {
                self.events.shrink_to(32);
            }
            None
        } else {
            self.events.pop_front()
        }
    }

    /// Returns a boolean indicating if the next instant in the heartbeat interval was reached.
    pub(super) fn heartbeat_ready(&mut self, cx: &mut Context<'_>) -> bool {
        self.heartbeat.poll_tick(cx).is_ready()
    }

    /// Heartbeat maintenance.
    ///
    /// The manager runs routine maintenance to decay penalties for peers. This method
    /// is routine and can not further penalize peers.
    pub(super) fn heartbeat(&mut self) {
        // update peers
        let actions = self.peers.heartbeat_maintenance();
        for (peer_id, action) in actions {
            self.apply_peer_action(peer_id, action);
        }

        // TODO: Issue #254 update metrics

        // enforce connection limits
        self.prune_connected_peers();

        // update timestamps
        self.unban_temp_banned_peers();

        // forget dial failures of peers nothing tried to dial for a while
        self.dial_backoff.prune(Instant::now());

        // heal committee connectivity without waiting for the epoch boundary
        self.redial_missing_committee();

        // manage discovery peers
        self.discovery_heartbeat();

        // forget relay hops we dialed through that never produced a circuit
        self.expire_pending_relay_hops(now());
    }

    /// Requests a re-dial, via [`PeerEvent::RedialCommittee`], of every current-committee member
    /// that is neither connected nor dialing.
    ///
    /// Committee connectivity must not wait for the epoch boundary: a member whose relay or host
    /// recovers mid-epoch becomes reachable again immediately, while the only other committee
    /// dial paths run at `NewEpoch` or when this node is fully isolated (discovery seeding). One
    /// attempt per member per heartbeat bounds the dial rate; committee members are ban-exempt,
    /// so failed attempts cannot escalate. Only committee members re-dial: an observer with
    /// peers must not pester the committee, matching the epoch-boundary dial policy.
    fn redial_missing_committee(&mut self) {
        if !self.is_peer_validator(&self.local_peer_id) {
            return;
        }
        let connected_or_dialing: HashSet<PeerId> =
            self.connected_or_dialing_peers().into_iter().collect();
        let missing: Vec<BlsPublicKey> = self
            .known_peers
            .iter()
            .filter_map(|(bls_key, info)| {
                let peer_id: PeerId = info.pubkey.clone().into();
                (peer_id != self.local_peer_id
                    && self.is_peer_validator(&peer_id)
                    && !connected_or_dialing.contains(&peer_id))
                .then_some(*bls_key)
            })
            .collect();
        for bls_key in missing {
            debug!(target: "peer-manager", ?bls_key, "requesting re-dial of missing committee member");
            self.events.push_back(PeerEvent::RedialCommittee(bls_key));
        }
    }

    /// Apply a [PeerAction].
    ///
    /// Actions on peers happen when their reputation or connection status changes.
    fn apply_peer_action(&mut self, peer_id: PeerId, action: PeerAction) {
        // this is the single point every reputation-driven action passes through, and each arm
        // fires only on an actual change, so the ban lifecycle is legible at warn/info without the
        // per-penalty decay noise that sits at debug
        match action {
            PeerAction::Ban(ip_addrs) => {
                warn!(target: "peer-manager", ?peer_id, score = ?self.peer_score(&peer_id), ?ip_addrs, "peer banned");
                self.process_ban(&peer_id);
            }
            PeerAction::Disconnect => {
                info!(target: "peer-manager", ?peer_id, score = ?self.peer_score(&peer_id), "peer disconnected for reputation");
                self.temporarily_banned.insert(peer_id);
                self.push_event(PeerEvent::DisconnectPeer(peer_id));
            }
            PeerAction::DisconnectWithPX => {
                debug!(target: "peer-manager", ?peer_id, "reputation update results in temp ban with PX");
                // prevent immediate reconnection attempts
                self.temporarily_banned.insert(peer_id);
                let exchange = self.peers.peer_exchange();
                self.events.push_back(PeerEvent::DisconnectPeerX(peer_id, exchange));
            }
            PeerAction::Unban(ip_addrs) => {
                info!(target: "peer-manager", ?peer_id, ?ip_addrs, "peer unbanned");
                self.push_event(PeerEvent::Unbanned(peer_id));
            }

            PeerAction::NoAction => { /* nothing to do */ }
        }
    }

    /// Returns a boolean indicating if a peer is already connected or disconnecting.
    ///
    /// Used when handling connection closed events from the swarm.
    pub(super) fn is_peer_connected_or_disconnecting(&self, peer_id: &PeerId) -> bool {
        self.peers.is_peer_connected_or_disconnecting(peer_id)
    }

    /// Returns boolean if the ip address is banned.
    pub(super) fn is_ip_banned(&self, ip: &IpAddr) -> bool {
        self.peers.ip_banned(ip)
    }

    /// Returns a boolean if the peer is a known validator.
    ///
    /// `AllPeers` only tracks CVVs for now. (current voting validators)
    ///
    /// This method will be extended to support any staked validator.
    pub(super) fn is_peer_validator(&self, peer_id: &PeerId) -> bool {
        self.peers.is_peer_validator(peer_id)
    }

    /// Returns a boolean if the peer is connected.
    pub(crate) fn is_connected(&self, peer_id: &PeerId) -> bool {
        self.peers.get_peer(peer_id).is_some_and(|peer| {
            matches!(peer.connection_status(), ConnectionStatus::Connected { .. })
        })
    }

    /// Check if the peer id is banned or associated with any banned ip addresses.
    ///
    /// This is called before accepting new connections. Also checks that the peer
    /// wasn't temporarily banned due to excess peers connections.
    ///
    /// Rayls: Committee members are exempt from ban checks to allow immediate reconnection
    /// after restart, even if they accumulated penalties before shutdown.
    pub(crate) fn peer_banned(&self, peer_id: &PeerId) -> bool {
        // committee members are never considered banned - allows immediate reconnection
        // after restart even if they accumulated penalties before shutdown
        if self.is_peer_validator(peer_id) {
            trace!(
                target: "peer-manager",
                ?peer_id,
                "committee member exempted from ban check"
            );
            return false;
        }

        // known peers are exempt from temp-ban cache (score-based bans still apply)
        let temp_banned = if self.known_peerids.contains_key(peer_id) {
            false
        } else {
            self.temporarily_banned.contains(peer_id)
        };

        trace!(
            target: "peer-manager",
            ?peer_id,
            "checking if peer banned"
        );
        temp_banned || self.peers.score_or_ip_banned(peer_id)
    }

    #[cfg(test)]
    /// Process new connection and return boolean indicating if the peer limit was reached.
    pub(super) fn peer_limit_reached(&self, endpoint: &ConnectedPoint) -> bool {
        debug!(target: "peer-manager", connected_peers=?self.peers.connected_peer_ids().count(), "checking peer limits");
        if endpoint.is_dialer() {
            // this node dialed peer
            self.peers.connected_peer_ids().count() >= self.config.max_outbound_dialing_peers()
        } else {
            // peer dialed this node
            self.connected_or_dialing_peers().len() >= self.config.max_peers()
        }
    }

    /// Check if the inbound peer limit was reached.
    pub(super) fn peer_inbound_limit_reached(&self) -> bool {
        debug!(target: "peer-manager", connected_peers=?self.peers.connected_peer_ids().count(), "checking peer limits");
        self.connected_or_dialing_peers().len() >= self.config.max_peers()
    }

    /// Return an iterator of peers that are connected or dialed.
    pub(crate) fn connected_or_dialing_peers(&self) -> Vec<PeerId> {
        trace!(target: "peer-manager", "all peers:\n{:?}", self.peers);
        self.peers.connected_or_dialing_peers()
    }

    /// Rayls: Returns only peers with fully established connections.
    pub(crate) fn connected_peers_only(&self) -> Vec<PeerId> {
        self.peers.connected_peers_only()
    }

    /// Process a penalty from the application layer.
    ///
    /// The application layer reports issues from peers that are processed here.
    /// Some reports are propagated to libp2p network layer. Caller is responsible
    /// for specifying the severity of the penalty to apply.
    pub(crate) fn process_penalty(&mut self, peer_id: PeerId, penalty: Penalty) {
        // Deliberately no carve-out for `relay_peers`: penalties are behaviour-based. A relay is
        // never scored for merely lacking gossip/kad/req-res (`GossipsubNotSupported` carries no
        // penalty), so a relay that does get here did something a relay never does and is banned
        // like any other peer. Banning a relay drops the reservation and all circuits through it,
        // hence the `warn` below naming the trigger.
        let action = self.peers.process_penalty(&peer_id, penalty);

        // Surface the penalty that tipped a peer into a ban. Emitted at warn (not trace, like the
        // step below) because a ban severs connectivity and the bare "peer banned" event otherwise
        // records no cause -- leaving the trigger to be guessed from surrounding logs.
        if matches!(action, PeerAction::Ban(_)) {
            warn!(target: "peer-manager", ?peer_id, ?penalty, "penalty resulted in ban");
        }
        trace!(target: "peer-manager", ?peer_id, ?action, "processed penalty");
        self.apply_peer_action(peer_id, action);
    }

    /// Whether `peer_id` is a relay server this node depends on: configured, or with a circuit
    /// currently established through it. Relays are exempt from pruning, kept out of the
    /// kademlia DHT (they only speak the circuit protocol) and skipped by request fan-out; they
    /// are NOT exempt from penalties -- see [`Self::process_penalty`].
    pub(crate) fn is_relay(&self, peer_id: &PeerId) -> bool {
        self.relay_peers.contains(peer_id)
    }

    /// Whether `peer_id` is a relay ([`Self::is_relay`]) or the hop of a circuit this node is
    /// currently dialing through. Used where the direct leg to a hop has to be told apart from an
    /// ordinary peer before the circuit confirms it: connection classification and the kad
    /// add/publish skip. It grants none of the relay exemptions.
    pub(crate) fn is_relay_hop_candidate(&self, peer_id: &PeerId) -> bool {
        self.relay_peers.contains(peer_id) || self.pending_relay_hops.contains_key(peer_id)
    }

    /// Note the hops of the `/p2p-circuit` addresses in `addrs` as candidates (see
    /// [`Self::is_relay_hop_candidate`]). No-op for non-circuit addresses.
    ///
    /// Two guards keep a circuit address from parking an arbitrary peer id in the candidate
    /// set, where it would be skipped by request fan-out and the kad add:
    /// - A hop that already has a BLS binding is never noted. A relay only speaks the circuit
    ///   protocol and never pushes a node record, so a bound peer is a validator or observer, not a
    ///   relay, whatever address named it.
    /// - A hop already noted keeps its original timestamp, so the TTL runs from the first dial
    ///   through it. The committee redial re-dials a missing member every heartbeat; renewing the
    ///   timestamp on each attempt would keep the hop a candidate for as long as the member stays
    ///   missing, which is exactly the lifetime an attacker's circuit address would want.
    pub(crate) fn note_relay_hops_from_addrs(&mut self, addrs: &[Multiaddr]) {
        let noted_at = now();
        for addr in addrs {
            if let Some(relay_id) = crate::types::circuit_relay_peer_id(addr) {
                if self.relay_peers.contains(&relay_id)
                    || self.known_peerids.contains_key(&relay_id)
                {
                    continue;
                }
                self.pending_relay_hops.entry(relay_id).or_insert(noted_at);
            }
        }
    }

    /// A `/p2p-circuit` connection through `relay` was established: the hop is a relay this node
    /// actually uses, so register it for as long as a circuit runs through it.
    pub(crate) fn relay_circuit_established(&mut self, relay: PeerId) {
        self.pending_relay_hops.remove(&relay);
        *self.relay_circuits.entry(relay).or_insert(0) += 1;
        if self.relay_peers.insert(relay) {
            debug!(target: "peer-manager", ?relay, "registered relay peer on an established circuit (prune-exempt, kept out of kad; penalties still apply)");
        }
    }

    /// A `/p2p-circuit` connection through `relay` closed. Only the circuit count changes: the
    /// registration lasts as long as the direct leg to the relay does
    /// ([`Self::relay_disconnected`]). Dropping it with the last circuit left the leg an ordinary
    /// peer between circuits -- picked by request fan-out, which a relay cannot serve, penalised
    /// for every failed stream, disconnected for reputation and temp-banned, which then blocked
    /// the very circuit dial that would have re-registered it.
    pub(crate) fn relay_circuit_closed(&mut self, relay: PeerId) {
        let Entry::Occupied(mut circuits) = self.relay_circuits.entry(relay) else { return };
        *circuits.get_mut() = circuits.get().saturating_sub(1);
        if *circuits.get() == 0 {
            circuits.remove();
        }
    }

    /// The last connection to `relay` closed. A relay this node reached a peer through stays
    /// registered while the leg to it is up; once the leg is gone and the relay is not configured,
    /// the registration goes with it, so `relay_peers` holds configured relays and relays this
    /// node is currently connected to, nothing stale.
    ///
    /// Called for every peer whose last connection closes, relay or not: for a peer that was
    /// never registered both removals are no-ops, so the caller need not know which it was.
    pub(crate) fn relay_disconnected(&mut self, relay: PeerId) {
        self.relay_circuits.remove(&relay);
        if !self.configured_relays.contains(&relay) && self.relay_peers.remove(&relay) {
            debug!(target: "peer-manager", ?relay, "relay peer unregistered: disconnected");
        }
    }

    /// Drop candidate hops noted more than [`PENDING_RELAY_HOP_TTL_SECS`] before `now` without a
    /// circuit having been established through them: the dial failed, or the hop is no relay.
    pub(crate) fn expire_pending_relay_hops(&mut self, now: u64) {
        self.pending_relay_hops
            .retain(|_, noted_at| now.saturating_sub(*noted_at) <= PENDING_RELAY_HOP_TTL_SECS);
    }

    /// Snapshot of the relay peer addr set sizes for the `relay_peer_addr_set_size` metric.
    pub(crate) fn relay_set_sizes(&self) -> RelaySetSizes {
        RelaySetSizes {
            registered: self.relay_peers.len(),
            configured: self.configured_relays.len(),
            pending: self.pending_relay_hops.len(),
            circuits: self.relay_circuits.values().sum(),
        }
    }

    /// Whether the gossip penalty may be skipped for a peer that completed connection setup but
    /// runs none of our gossip protocols (learned authoritatively from gossipsub's
    /// `GossipsubNotSupported`).
    ///
    /// Skipping it deliberately confers NO privilege. "Does not speak gossipsub" is not proof of
    /// being a relay -- from a bare peer id there is no way to tell a relay from a misconfigured or
    /// hostile peer -- so the only thing the caller may skip on this signal is the *gossip* penalty
    /// (the one such a peer would have tripped anyway). The peer stays subject to every other
    /// penalty and to pruning. Relay registration (prune-exempt, kad-skipped -- never
    /// penalty-exempt) is granted only to the hop of a `/p2p-circuit` we actually use: every
    /// relay we reserve on is registered at `StartListening`
    /// ([`Self::register_relays_from_addrs`]), and every relay we reach a peer through is
    /// registered once that circuit is established ([`Self::relay_circuit_established`]). A
    /// relay reaching here *without* being registered is one we do not depend on (typically one
    /// dialed via a leaked bare address), so leaving it unregistered costs nothing.
    ///
    /// Returns `false` when `peer_id` is a known committee validator: a validator that fails
    /// gossipsub negotiation is a real protocol/version fault the caller must surface, never a
    /// peer to be quietly reclassified.
    ///
    /// Deliberately stateless: any peer id can trigger `GossipsubNotSupported`, so remembering
    /// them would be an unbounded, attacker-fillable set for no benefit (nothing branches on it).
    pub(crate) fn should_skip_gossip_penalty(&self, peer_id: &PeerId) -> bool {
        !self.is_peer_validator(peer_id)
    }

    /// Register the relay servers referenced by this node's *own* `/p2p-circuit` addresses -- its
    /// external address, the relays it reserves on, the committee's `/dnsaddr` relays -- as
    /// configured relays: prune-exempt and kept out of kad for the life of the process. Not for
    /// addresses learned from peers; see [`Self::note_relay_hops_from_addrs`] and
    /// [`Self::relay_circuit_established`] for those.
    pub(crate) fn register_relays_from_addrs(&mut self, addrs: &[Multiaddr]) {
        for addr in addrs {
            if let Some(relay_id) = crate::types::circuit_relay_peer_id(addr) {
                self.configured_relays.insert(relay_id);
                self.pending_relay_hops.remove(&relay_id);
                if self.relay_peers.insert(relay_id) {
                    debug!(target: "peer-manager", ?relay_id, "registered configured relay peer (prune-exempt, kept out of kad; penalties still apply)");
                }
            }
        }
    }

    /// Process newly banned IP addresses.
    ///
    /// The peer is disconnected and is banned from network layer.
    fn process_ban(&mut self, peer_id: &PeerId) {
        // ensure unbanned events are removed for this peer
        self.events.retain(|event| {
            if let PeerEvent::Unbanned(unbanned_peer_id) = event {
                unbanned_peer_id != peer_id
            } else {
                true
            }
        });

        // push banned event
        self.events.push_back(PeerEvent::Banned(*peer_id));
    }

    /// Disconnect from a peer.
    ///
    /// This is the recommended graceful disconnect method and is called when peers
    /// are penalized or if connecting with a dialing peer would result in excess peer
    /// count.
    ///
    /// The argument `support_discovery` indicates if the disconnect message should
    /// include additional connected peers to help the peer discovery other nodes.
    /// Peers that are disconnected because of excess peer limits support discovery.
    pub(crate) fn disconnect_peer(&mut self, peer_id: PeerId, support_discovery: bool) {
        // include peer exchange or not
        let event = if support_discovery {
            let exchange = self.peers.peer_exchange();
            PeerEvent::DisconnectPeerX(peer_id, exchange)
        } else {
            PeerEvent::DisconnectPeer(peer_id)
        };

        self.events.push_back(event);
        let action = self.peers.update_connection_status(
            &peer_id,
            NewConnectionStatus::Disconnecting { reason: DisconnectReason::ExcessPeers },
        );

        debug!(target: "peer-manager", ?action, "disconnect peer results in:");
        self.apply_peer_action(peer_id, action);
    }

    /// Register a connected peer if their reputation is sufficient.
    ///
    /// Returns a boolean if the peer was successfully registered. This is the initial
    /// method to call for registering a new peer through dialing or incoming connections.
    ///
    /// A refusal closes the connection: the admission gates share this method's predicate, so a
    /// peer reaching here banned means the ban landed mid-handshake, and leaving that connection
    /// open would route application traffic to a peer this manager does not track.
    pub(super) fn register_peer_connection(
        &mut self,
        peer_id: &PeerId,
        connection: ConnectionType,
    ) -> bool {
        if self.peer_banned(peer_id) {
            error!(target: "peer-manager", ?peer_id, "connected with banned peer");
            self.push_event(PeerEvent::DisconnectPeer(*peer_id));
            return false;
        }

        let (multiaddr, con_type) = match connection {
            ConnectionType::IncomingConnection { multiaddr } => {
                (multiaddr, ConnectionDirection::Incoming)
            }
            ConnectionType::OutgoingConnection { multiaddr } => {
                // this node dials for outgoing connections
                self.notify_dial_result(peer_id, Ok(()));

                (multiaddr, ConnectionDirection::Outgoing)
            }
        };

        self.peers.update_connection_status(
            peer_id,
            NewConnectionStatus::Connected { multiaddr, direction: con_type },
        );

        // self.add_peer_metrics(peer_id, self.peers.get_peer(peer_id));

        true
    }

    /// Register disconnected peers.
    ///
    /// Some peers are disconnected with the intention to ban that peer.
    /// This method registers the peer as disconnected and ensures the list of banned/disconnected
    /// peers doesn't grow infinitely large. Peers may become "unbanned" if the limit for banned
    /// peers is reached.
    pub(super) fn register_disconnected(&mut self, peer_id: &PeerId) {
        let (action, pruned_peers) = self.peers.register_disconnected(peer_id);

        debug!(target: "peer-manager", ?action, ?pruned_peers, ?peer_id, "register disconnected");

        // banning is the only action that happens after disconnect
        // if the peer is banned then manager needs to apply the ban still
        // otherwise, there is no other action to take
        if action.is_ban() {
            debug!(target: "peer-manager", ?peer_id, "processing ban");
            self.apply_peer_action(*peer_id, action);
        }

        // process pruned peers
        self.events
            .extend(pruned_peers.into_iter().map(|(peer_id, _)| PeerEvent::Unbanned(peer_id)));
    }

    /// Prune peers to reach target peer counts.
    ///
    /// Trusted peers and validators are ignored. Peers are sorted from lowest to highest score and
    /// removed until excess peer count reaches target.
    fn prune_connected_peers(&mut self) {
        // connected peers sorted from lowest to highest aggregate score
        // peers that do not participate in the kad routing table are prioritized for disconnect
        let connected_peers = self.peers.connected_peers_by_score_and_routability();
        let mut excess_peer_count =
            connected_peers.len().saturating_sub(self.config.target_num_peers);
        if excess_peer_count == 0 {
            // no excess peers
            return;
        }

        // filter peers that are validators
        let ready_to_prune = connected_peers
            .iter()
            .filter_map(|(peer_id, peer)| {
                if !self.is_peer_validator(peer_id) && !peer.is_trusted() && !self.is_relay(peer_id)
                {
                    Some(**peer_id)
                } else {
                    None
                }
            })
            .collect::<Vec<_>>();

        // disconnect peers until excess_peer_count is 0 or no more peers
        for peer_id in ready_to_prune {
            if excess_peer_count > 0 {
                self.disconnect_peer(peer_id, true);
                excess_peer_count = excess_peer_count.saturating_sub(1);
                continue;
            }

            // excess peers 0 - finish pruning
            break;
        }
    }

    /// Unban temporarily banned peers.
    ///
    /// Peers are temporarily "banned" when trying to connect while this node has excess peers.
    fn unban_temp_banned_peers(&mut self) {
        for peer_id in self.temporarily_banned.heartbeat() {
            self.push_event(PeerEvent::Unbanned(peer_id));
        }
    }

    /// Process peer exchange for peer discovery.
    ///
    /// This method is called when a peer disconnects immediately from this node due to having too
    /// many peers. The disconnecting peer shares information about other known peers to
    /// facilitate discovery.
    ///
    /// Peers should be wary of these reported peers (eclipse attacks). Peers discovered through
    /// kademlia are prioritized over peer exchange by only processing up to the missing target
    /// number of discovery peers from exchange map.
    pub(crate) fn process_peer_exchange(&mut self, peers: PeerExchangeMap) {
        // check if discovery peers needed
        let max_discovery_peers = self.config.max_discovery_peers();
        let current_count = self.discovery_peers.len();

        // seed discovery peers from peer exchange
        if current_count < max_discovery_peers {
            // convert eligible peers to `PeerInfo` for processing
            let mut peers: Vec<_> = peers
                .into_iter()
                .filter_map(|(_, (net_key, addrs))| {
                    let info =
                        PeerInfo { peer_id: net_key.into(), addrs: addrs.into_iter().collect() };

                    // filter out ineligible peers
                    if self.eligible_for_discovery(&info) {
                        debug!(target: "peer-manager", ?info, "peer exchange eligible");
                        Some(info)
                    } else {
                        debug!(target: "peer-manager", peer=?self.peers.get_peer(&info.peer_id), ?info, "peer exchange ineligible");
                        None
                    }
                })
                .collect();

            debug!(target: "peer-manager", eligible=?peers, "processing peer exchange");

            // shuffle all peers
            let mut rng = rand::rng();
            peers.shuffle(&mut rng);

            // add target number of peers for discovery
            let peers_to_take = max_discovery_peers - current_count;
            for peer in peers.into_iter().take(peers_to_take) {
                debug!(target: "peer-manager", peer=?peer.peer_id, "added peer to discovery peers");
                self.discovery_peers.insert(peer.peer_id, peer.addrs);
            }
        }
    }

    /// Create [PeerExchangeMap] for exchange with peers.
    pub(crate) fn peers_for_exchange(&self) -> PeerExchangeMap {
        self.peers.peer_exchange()
    }

    /// Return the score for a peer if they exist.
    pub(crate) fn peer_score(&self, peer_id: &PeerId) -> Option<f64> {
        self.peers.get_peer(peer_id).map(|peer| peer.score().aggregate_score())
    }

    /// Bool indicating if the peer is trusted or a validator.
    pub(crate) fn peer_is_important(&self, peer_id: &PeerId) -> bool {
        self.peers.is_peer_recently_validator(peer_id)
            || self.peers.get_peer(peer_id).map(|p| p.is_trusted()).unwrap_or_default()
    }

    /// Record the swarm's count of established connections to `peer_id`.
    ///
    /// Set from the swarm's own numbers rather than counted up and down, so the map cannot
    /// drift, and a peer with no connection left holds no entry.
    pub(super) fn set_established_connections(&mut self, peer_id: PeerId, established: usize) {
        if established == 0 {
            self.established_connections.remove(&peer_id);
        } else {
            self.established_connections.insert(peer_id, established);
        }
    }

    /// Refuse one more connection from `peer_id` if it already holds its share.
    ///
    /// The share counts connections in both directions, this node's dials included; only the
    /// inbound check calls this, so outbound connections are counted but never refused.
    ///
    /// Validators and trusted peers get the larger share, so the committee is never refused for
    /// a reconnect race. Relays do not: a relay never dials this node (this node opens the
    /// reservation, and circuits run inside it and count under the peer behind them), while any
    /// peer can make an unbound id look like a hop by getting this node to dial a circuit address
    /// through it. Every connection can hold up to the QUIC send window of answers the peer has
    /// not acknowledged, so the share bounds what one peer can pin.
    pub(super) fn check_connection_limit(
        &self,
        peer_id: &PeerId,
    ) -> Result<(), ConnectionLimitExceeded> {
        let important = self.peer_is_important(peer_id);
        let limit = if important {
            self.config.max_connections_per_important_peer
        } else {
            self.config.max_connections_per_peer
        }
        .get();
        let established = self.established_connections.get(peer_id).copied().unwrap_or_default();
        if established < limit {
            Ok(())
        } else {
            Err(ConnectionLimitExceeded { important, limit })
        }
    }

    /// Whether `bls_key` is a registered validator (see [`Self::registered_validators`]).
    pub(crate) fn is_registered(&self, bls_key: &BlsPublicKey) -> bool {
        self.registered_validators.contains(bls_key)
    }

    /// Replace the registered-validator set. Called at every epoch by [`Self::new_epoch`]; tests
    /// use it directly.
    pub(crate) fn set_registered_validators(&mut self, registered: HashSet<BlsPublicKey>) {
        self.registered_validators = registered;
        self.rebuild_registered_record_peerids();
    }

    /// The BLS key a gossip message's original publisher is attributed to.
    ///
    /// The binding from the publisher's own connection first ([`Self::peer_to_bls`]). Failing
    /// that, a registered validator whose record names this peer id. Gossip reaches a node over
    /// any mesh path, so its publisher is often not connected here; without this fallback, a node
    /// with no direct link to a committee member ignores all of that member's gossip, however
    /// many honest peers relay it.
    ///
    /// Why this is safe when binding from a third-party record is not: it covers registered keys
    /// only. The re-mapping attack needs a record signed under the attacker's own key that names
    /// a validator's network key, and an observer's key is not registered. A registered key's
    /// record is that validator's own claim. If the network key it names is the validator's own,
    /// the attribution is right; if nobody holds that key, nothing is ever published from it. If
    /// it names another validator's network key, that is the re-mapping attack from a registered
    /// key: a peer id named by two registered keys is attributed to neither, and a direct binding
    /// always wins. A penalty for a message attributed this way is charged to the attributed key
    /// and resolved through [`Self::bound_auth_to_peer`], which reads direct bindings only: it
    /// lands on that key's own connection, never on the peer id the record names. So the victim
    /// loses only what it loses without the fallback: while the liar's claim is the only one this
    /// node holds, the victim's gossip is attributed to the liar, and whatever checks its author
    /// rejects it as a mismatch charged to the liar; once both records are held, it is ignored.
    /// Nothing can be published as the victim either way.
    pub(crate) fn gossip_publisher_bls(&self, peer_id: &PeerId) -> Option<BlsPublicKey> {
        self.peer_to_bls(peer_id).or_else(|| self.registered_record_peerids.get(peer_id).copied())
    }

    /// Rebuild [`Self::registered_record_peerids`] from the `known_peers` entries of registered
    /// validators. Every such entry is this node's configuration or a record whose BLS signature
    /// was verified against the key it is stored under. A peer id named by more than one key is
    /// left out. A direct binding of the same peer id to another key is not checked here: it wins
    /// at lookup, in [`Self::gossip_publisher_bls`].
    ///
    /// Called when the registered set changes and when a registered key's entry changes. The set
    /// is bounded by governance and stake, so a full rebuild is cheap.
    fn rebuild_registered_record_peerids(&mut self) {
        let mut claims: HashMap<PeerId, Option<BlsPublicKey>> = HashMap::new();
        for bls_key in &self.registered_validators {
            let Some(info) = self.known_peers.get(bls_key) else { continue };
            let peer_id: PeerId = info.pubkey.clone().into();
            claims
                .entry(peer_id)
                .and_modify(|claim| {
                    // warn, not debug: a misconfiguration or a re-mapping attempt by a
                    // registered key, and rebuilds are too rare for it to flood the log. Logged
                    // once per contested peer id, for its first two claimants.
                    if let Some(first) = claim.take() {
                        warn!(
                            target: "peer-manager",
                            ?peer_id,
                            ?first,
                            second = ?bls_key,
                            "two registered validators' records name the same network key; \
                             attributing its gossip to neither",
                        );
                    }
                })
                .or_insert(Some(*bls_key));
        }
        self.registered_record_peerids = claims
            .into_iter()
            .filter_map(|(peer_id, claim)| claim.map(|bls_key| (peer_id, bls_key)))
            .collect();
    }

    /// Update the committee and the registered-validator set for the new epoch.
    ///
    /// The committee is always registered: a seated member's record must be storable whatever
    /// the caller's registry view says, so the union is made here rather than trusted.
    pub(crate) fn new_epoch(
        &mut self,
        committee: HashSet<BlsPublicKey>,
        mut registered: HashSet<BlsPublicKey>,
    ) {
        registered.extend(committee.iter().copied());
        self.set_registered_validators(registered);
        // remove from temporary banned and warn if validator was banned
        //
        // every committee key is forwarded, resolved or not: membership is decided by stake, so a
        // member this node has not discovered yet must still be recognized the moment its record
        // arrives rather than at the next boundary
        let mut exp_committee = Vec::with_capacity(committee.len());
        for bls_key in &committee {
            let Some(NetworkInfo { pubkey, multiaddrs: multiaddr, timestamp }) =
                self.known_peers.get(bls_key)
            else {
                warn!(target: "peer-manager", "unknown committee member with key {bls_key}");
                exp_committee.push((*bls_key, None));
                continue;
            };

            let peer_id: PeerId = pubkey.clone().into();
            info!(target: "peer-manager", "adding committee member {bls_key}/{peer_id}");
            if self.temporarily_banned.remove(&peer_id) {
                warn!(target: "peer-manager", ?peer_id, "removed committee member from temporarily banned list");
            }
            exp_committee.push((
                *bls_key,
                Some(NetworkInfo {
                    pubkey: pubkey.clone(),
                    multiaddrs: multiaddr.clone(),
                    timestamp: *timestamp,
                }),
            ));
        }

        // add trusted peer record
        let unban_actions = self.peers.new_epoch(exp_committee);

        // apply unban for any banned validators
        for (peer_id, action) in unban_actions {
            self.apply_peer_action(peer_id, action);
        }
    }

    /// Add a peer from this node's own configuration: a committee.yaml bootstrap entry, a trusted
    /// or an explicit peer. `info` carries timestamp 0.
    ///
    /// Goes through the common path, so the rollback guard and the one-entry-per-peer-id rule
    /// apply: the entry binds the peer id but never overwrites a record learned from the peer.
    /// Its addresses are also kept in `configured_addrs`, where no record can displace them, and
    /// dialed alongside the record's (see [`Self::dial_addrs`]). They replace what was configured
    /// for the key before: the committee is re-added at every epoch boundary, so an address
    /// changed in committee.yaml takes over then and the old one is not kept.
    pub(crate) fn add_configured_peer(&mut self, bls_key: BlsPublicKey, info: NetworkInfo) {
        self.configured_addrs.insert(bls_key, (info.pubkey.clone(), info.multiaddrs.clone()));
        self.add_known_peer_inner(bls_key, info, true);
    }

    /// Add a known peer and bind its peer id to `bls_key` for attributing inbound traffic.
    ///
    /// Only for information whose author is proven to own the network key in `info`: this node's
    /// own configuration (bootstrap and committee entries), or a record delivered by the peer
    /// itself over a connection authenticated as `info.pubkey`. A record that reached this node
    /// any other way -- a kad query answer, hourly replication, the persisted store -- is a claim
    /// by whoever signed it about which network key is theirs, and any BLS key can name any
    /// network key. Binding on such a claim let one valid record under an attacker's BLS key
    /// re-map a validator's peer id, after which the validator's requests were rejected as not
    /// coming from their author. Those records go through [`Self::add_known_peer_addrs`].
    pub(crate) fn add_known_peer(&mut self, bls_key: BlsPublicKey, info: NetworkInfo) {
        self.add_known_peer_inner(bls_key, info, true);
    }

    /// Add a known peer's addresses without binding its peer id to `bls_key`.
    ///
    /// For records learned through third parties (see [`Self::add_known_peer`]). The addresses
    /// are dial hints: this node can dial the authority and, once connected, the peer pushes its
    /// own record over the authenticated connection, which is when the binding is made. For a
    /// registered key the record also attributes gossip, never requests or penalties (see
    /// [`Self::gossip_publisher_bls`]).
    pub(crate) fn add_known_peer_addrs(&mut self, bls_key: BlsPublicKey, info: NetworkInfo) {
        self.add_known_peer_inner(bls_key, info, false);
    }

    fn add_known_peer_inner(&mut self, bls_key: BlsPublicKey, info: NetworkInfo, bind: bool) {
        let peer_id: PeerId = info.pubkey.clone().into();
        trace!(
            target: "peer-manager",
            ?bls_key,
            ?peer_id,
            known_peerids_len = self.known_peerids.len(),
            "{}",
            if bind { "add_known_peer" } else { "add_known_peer_addrs" },
        );

        // Never roll an entry back: a record can be bound without being stored, so the newest
        // info for a key may live only here, and a replayed older (validly signed) record must
        // not replace it. Configured entries carry timestamp 0 and are superseded by any record;
        // an equal timestamp is the same record pushed again and refreshes the binding.
        //
        // A binding for the same network key still goes through: after a restart the store
        // preload fills `known_peers` with real timestamps and no bindings, and the configured
        // committee (timestamp 0) is what binds them until each member's own put arrives.
        // Nothing is rolled back by that, the addresses stay as they were. A newer entry naming
        // a different network key is a rotation, and the stale configured identity must not
        // bind over it.
        if let Some(known) = self.known_peers.get(&bls_key) {
            if known.timestamp > info.timestamp {
                if bind && known.pubkey == info.pubkey {
                    trace!(target: "peer-manager", ?bls_key, ?peer_id, "older record binds its peer id; newer addresses are kept");
                    self.bind_peer_id(peer_id, bls_key);
                } else {
                    trace!(target: "peer-manager", ?bls_key, ?peer_id, "older record ignored; newer info is known");
                }
                return;
            }
        }

        // A third-party record naming a network key this node already tracks under another BLS
        // key must not touch that peer's entry: `upsert_peer` would relabel the entry with the
        // record's BLS key and append the record's addresses to it, and the unban below would act
        // on the named peer. The record stays a dial hint for its own BLS key and, when that key
        // is registered, a gossip-attribution claim (contested if another registered key names
        // the same network key, see `gossip_publisher_bls`), nothing more.
        let relabels_tracked_peer = !bind
            && self
                .peers
                .get_peer(&peer_id)
                .and_then(|peer| peer.bls_public_key())
                .is_some_and(|tracked| tracked != bls_key);
        if relabels_tracked_peer {
            debug!(
                target: "peer-manager",
                ?bls_key,
                ?peer_id,
                "third-party record names a tracked peer's network key under another BLS key; kept as a dial hint only",
            );
        } else {
            self.peers.upsert_peer(bls_key, info.pubkey.clone(), info.multiaddrs.clone());

            // A member banned before discovery resolved it still carries its ban after
            // `upsert_peer` trusts it; release it so the unban action repairs the gossipsub
            // blacklist and kad routing entry. Not in `upsert_peer`: `new_epoch` also calls it
            // and does its own boundary unban.
            if self.peers.is_peer_validator(&peer_id)
                && self.peers.get_peer(&peer_id).is_some_and(|p| p.connection_status().is_banned())
            {
                let action =
                    self.peers.update_connection_status(&peer_id, NewConnectionStatus::Unbanned);
                self.apply_peer_action(peer_id, action);
            }
        }

        let previous = self.known_peers.insert(bls_key, info.clone());
        self.known_peers_time_added.insert(bls_key, now());
        if bind {
            self.bind_peer_id(peer_id, bls_key);
        }
        // the record map depends only on which network key a registered key names, so a re-push
        // of an unchanged record (every connect, every replication round) leaves it as it is
        let names_new_key = previous.is_none_or(|previous| previous.pubkey != info.pubkey);
        if names_new_key && self.is_registered(&bls_key) {
            self.rebuild_registered_record_peerids();
        }

        // The circuit addresses in `info` are dial hints for reaching this peer, nothing more.
        // The relay they name is registered when a circuit through it is established, not here:
        // a record is the peer's own claim, and it may name any peer id it likes as its relay.

        // Cleanup if we've exceeded the maximum known peers limit
        self.cleanup_known_peers();
    }

    /// Bind `peer_id` to `bls_key`, keeping both tables consistent. The one place that binds, so
    /// every caller gets the same two invariants:
    ///
    /// - one `known_peers` entry per peer id for unregistered keys: a peer that re-binds under a
    ///   fresh key must not leave the old key's entry behind, or one connection could mint keys
    ///   until the table is full and honest entries are evicted. A registered key's entry stays: it
    ///   is a validator's dial target in its own right;
    /// - one binding per BLS key: a peer that re-binds from a new network key must not leave its
    ///   old peer id attributed to it. The map is keyed by peer id, so clear by value.
    fn bind_peer_id(&mut self, peer_id: PeerId, bls_key: BlsPublicKey) {
        if let Some(previous) = self.known_peerids.get(&peer_id).copied() {
            if previous != bls_key && !self.is_registered(&previous) {
                self.known_peers.remove(&previous);
                self.known_peers_time_added.remove(&previous);
            }
        }
        self.known_peerids.retain(|_, bound| bound != &bls_key);
        self.known_peerids.insert(peer_id, bls_key);
    }

    /// Timestamp of the info `known_peers` holds for `bls_key`, if any. Configured entries carry
    /// 0. The kad put path uses it to refuse a record older than what is already bound.
    pub(crate) fn known_peer_timestamp(&self, bls_key: &BlsPublicKey) -> Option<u64> {
        self.known_peers.get(bls_key).map(|info| info.timestamp)
    }

    /// Snapshot the addresses in `known_peers` as `(peer_id, multiaddr)` pairs (one per
    /// advertised address), for the `advertised_peer_addr_*` metric: what each peer's record
    /// claims, including peers this node has not connected to. The raw record, not the dial list
    /// ([`Self::dial_addrs`]): an undialable address a peer publishes (such as `0.0.0.0`) must stay
    /// visible here, and the configured addresses merged into the dial list are not advertised.
    ///
    /// This node is in its own committee, so `known_peers` contains itself; skip it (as `redial`
    /// does) so the node's own address is not reported as a dial target -- otherwise it would show
    /// as a phantom "never connected" entry in the diff against the routing table.
    pub(crate) fn known_peer_addrs(&self) -> Vec<(PeerId, Multiaddr)> {
        self.known_peers
            .values()
            .flat_map(|info| {
                let peer_id: PeerId = info.pubkey.clone().into();
                info.multiaddrs.iter().map(move |addr| (peer_id, addr.clone()))
            })
            .filter(|(peer_id, _)| *peer_id != self.local_peer_id)
            .collect()
    }

    /// Snapshot the kad-discovery dial candidates in `discovery_peers` as `(peer_id, multiaddr)`
    /// pairs. These are peers learned from other nodes' routing tables via `get_closest_peers` and
    /// dialed on the heartbeat -- the path by which a cross-host-unreachable address (e.g. a
    /// co-located peer's `127.0.0.1`) becomes dial churn. Exposed for the `discovery_peer_addr_*`
    /// metric.
    pub(crate) fn discovery_peer_addrs(&self) -> Vec<(PeerId, Multiaddr)> {
        self.discovery_peers
            .iter()
            .flat_map(|(peer_id, addrs)| addrs.iter().map(move |addr| (*peer_id, addr.clone())))
            .collect()
    }

    /// Rayls: Remove oldest known peers when exceeding maximum size.
    fn cleanup_known_peers(&mut self) {
        if self.known_peers.len() <= MAX_KNOWN_PEERS {
            return;
        }

        // Entries whose bound peer is connected right now are exempt: evicting one would drop
        // the binding of a live peer and its requests would be refused as unknown. Peer ids are
        // free, so a host reconnecting under fresh identities can fill the table in minutes; age
        // alone would then evict the longest-connected honest observers first. Skipping live
        // bindings makes such churn evict only its own disconnected entries.
        let live: HashSet<BlsPublicKey> = self
            .known_peerids
            .iter()
            .filter(|(peer_id, _)| self.is_connected(peer_id))
            .map(|(_, bound)| *bound)
            .collect();

        // The evictable entries, oldest first. Exemption is judged by the BLS key the entry is
        // stored under, not by the network key it names: a third-party record under any BLS key
        // can name a validator's network key, and exempting on that would let an attacker pin
        // unevictable entries at will. Registered keys are exempt too: a staked candidate
        // discovered before its seat must not be aged out by observer churn before the boundary
        // it is needed at.
        let mut evictable = self
            .known_peers_time_added
            .iter()
            .filter(|(bls_key, _)| {
                !(self.peers.is_committee_key(bls_key)
                    || self.is_registered(bls_key)
                    || live.contains(bls_key))
            })
            .map(|(k, timestamp)| (*k, *timestamp))
            .collect::<Vec<_>>();
        // The table can sit above the cap for good when the exempt entries alone exceed it
        // (registered set plus connected observers); then there is nothing to do, and sorting
        // on every insert would be wasted work on a hot path.
        if evictable.is_empty() {
            return;
        }
        evictable.sort_by_key(|(_, timestamp)| *timestamp);

        // Remove the oldest evictable entries until the excess is gone.
        let entries_to_remove = self.known_peers.len() - MAX_KNOWN_PEERS;
        let mut removed = 0;
        for (bls_key, _) in evictable.iter() {
            if self.known_peers.remove(bls_key).is_some() {
                self.known_peers_time_added.remove(bls_key);
                // Remove the binding by its value, not via the evicted dial entry's network key:
                // a third-party record may have pointed that entry at another peer's network key,
                // and following it here would drop that other peer's binding.
                self.known_peerids.retain(|_, bound| bound != bls_key);
                removed += 1;

                if removed >= entries_to_remove {
                    break;
                }
            }
        }

        if removed > 0 {
            trace!(
                target: "peer-manager",
                removed,
                remaining = self.known_peers.len(),
                "cleaned up known peers"
            );
        }
    }

    /// Find authorities for the epoch manager.
    pub(crate) fn find_authorities(&mut self, authorities: Vec<BlsPublicKey>) {
        let mut missing = Vec::new();

        // check all peers for authority and track missing
        for bls_key in authorities {
            // identify missing authorities
            if !self.known_peers.contains_key(&bls_key) {
                missing.push(bls_key);
            }
        }

        // emit event for kad to try to discover
        trace!(target: "peer-manager", ?missing, "requesting kad records");
        self.events.push_back(PeerEvent::MissingAuthorities(missing));
    }

    /// Find the peer id and dial addresses for an authority, as its record claims them.
    ///
    /// Good for dialing: a wrong claim costs a failed handshake. Not good for anything that acts
    /// on the peer id, such as a penalty; use [`Self::bound_auth_to_peer`] for that.
    pub(crate) fn auth_to_peer(&self, bls_key: BlsPublicKey) -> Option<(PeerId, Vec<Multiaddr>)> {
        if let Some(info) = self.known_peers.get(&bls_key) {
            Some((info.pubkey.clone().into(), self.dial_addrs(&bls_key, info)))
        } else {
            debug!(target: "peer-manager", ?bls_key, "unknown peer for bls key");
            None
        }
    }

    /// The addresses to dial for the `known_peers` entry `info` of `bls_key`: the entry's own,
    /// then the configured ones for the same network key, without duplicates. Addresses that can
    /// only fail are dropped: unspecified IPs (`0.0.0.0`, `::`), which the transport refuses
    /// locally, and a bare `/p2p/<id>`, which names no transport. When nothing is left, the dial
    /// fails at once with `NoAddresses`, as dialing one of those addresses would have: the dial
    /// passes its addresses explicitly, so libp2p does not add any a behaviour knows. A
    /// configured `/dnsaddr` is added only when the entry has nothing dialable of its own, which
    /// keeps a relay-reached member's dials on its record's circuits, as before.
    ///
    /// The configured addresses are added only when the entry names the network key they were
    /// configured for. A newer entry naming another key is a rotation; the configured address
    /// belongs to the old identity, and a dial to it would fail the handshake. The reverse also
    /// holds: a stored record for the old key outranks a configuration already updated to the new
    /// one, and the old identity is dialed until the peer's new record arrives. Which side is stale
    /// cannot be told from here; `rayls clear-kad-records` drops the stored side.
    fn dial_addrs(&self, bls_key: &BlsPublicKey, info: &NetworkInfo) -> Vec<Multiaddr> {
        let configured = self
            .configured_addrs
            .get(bls_key)
            .filter(|(pubkey, _)| *pubkey == info.pubkey)
            .map(|(_, addrs)| addrs.as_slice())
            .unwrap_or_default();
        let mut addrs: Vec<Multiaddr> =
            Vec::with_capacity(info.multiaddrs.len() + configured.len());
        let dialable = crate::types::is_dialable;
        // Any `/dnsaddr` in the list sends `DialBls` through a DNS lookup before it dials, so a
        // configured one is merged only when the entry has nothing dialable of its own.
        let entry_dialable = info.multiaddrs.iter().any(dialable);
        let configured =
            configured.iter().filter(|a| !(entry_dialable && crate::types::is_dnsaddr(a)));
        for addr in info.multiaddrs.iter().chain(configured) {
            if dialable(addr) && !addrs.contains(addr) {
                addrs.push(addr.clone());
            }
        }
        addrs
    }

    /// Find the peer id an authority is bound to: the one whose binding to `bls_key` was made
    /// from this node's configuration or from the peer's own record over its own connection
    /// (see [`Self::add_known_peer`]). Resolved by the binding table alone, never through the
    /// dial table: a peer can publish a record pointing its own dial entry at someone else's
    /// network key, and a penalty for its key must still land on the connection it actually
    /// misbehaved from, not on the peer it named and not nowhere. `None` when the authority has
    /// never connected as itself, in which case none of its traffic was ever attributed to it and
    /// there is nothing to punish.
    pub(crate) fn bound_auth_to_peer(&self, bls_key: BlsPublicKey) -> Option<PeerId> {
        self.known_peerids.iter().find(|(_, bound)| **bound == bls_key).map(|(peer_id, _)| *peer_id)
    }

    /// Find the BlsPublicKey for a known PeerId.
    pub(crate) fn peer_to_bls(&self, peer_id: &PeerId) -> Option<BlsPublicKey> {
        self.known_peerids.get(peer_id).copied()
    }

    /// Return the number of PeerId → BLS mappings currently held.
    pub(crate) fn known_peerids_len(&self) -> usize {
        self.known_peerids.len()
    }

    /// Extract IP addresses from multiaddrs and check if any are banned.
    ///
    /// Returns `true` if the peer has valid IP addresses and NONE are banned.
    /// Returns `false` if no valid IPs found OR any IP is banned.
    pub(super) fn has_valid_unbanned_ips(&self, multiaddrs: &[Multiaddr]) -> bool {
        let mut found_valid_ip = false;

        for addr in multiaddrs {
            if let Some(ip) = Self::extract_ip_from_multiaddr(addr) {
                found_valid_ip = true;
                if self.is_ip_banned(&ip) {
                    return false; // Early return on first banned IP
                }
            }
        }

        found_valid_ip
    }

    /// Extract IP address from a single multiaddr.
    ///
    /// Only supports IPv4 and IPv6.
    fn extract_ip_from_multiaddr(addr: &Multiaddr) -> Option<IpAddr> {
        addr.iter().find_map(|protocol| match protocol {
            Protocol::Ip4(ip) => Some(IpAddr::V4(ip)),
            Protocol::Ip6(ip) => Some(IpAddr::V6(ip)),
            _ => None,
        })
    }

    /// Check if peer is eligible for discovery.
    ///
    /// A peer is eligible if:
    /// - it has at least one valid ip address (ipv4/ipv6)
    /// - none of its ip addresses are banned
    /// - it can be dialed (not connected/dialing/banned)
    /// - its recent dials did not fail (no dial back-off)
    fn eligible_for_discovery(&self, info: &PeerInfo) -> bool {
        self.has_valid_unbanned_ips(&info.addrs)
            && self.peers.can_dial(&info.peer_id)
            && !self.dial_backed_off(&info.peer_id, Instant::now())
    }

    /// Process newly discovered peers for potential dial attempts.
    ///
    /// Only eligible peers are stored for dialing during heartbeat.
    /// Enforces size limits to prevent unbounded growth between heartbeats.
    pub(crate) fn process_peers_for_discovery(&mut self, mut peers: Vec<PeerInfo>) {
        peers.retain(|peer| self.eligible_for_discovery(peer));

        // Only add peers not already in the discovery map to prevent duplicates
        let max_discovery = self.config.max_discovery_peers();
        for info in peers {
            // Skip if already at max capacity - enforce strict limit to prevent
            // unbounded growth between heartbeat cleanup cycles
            if self.discovery_peers.len() >= max_discovery {
                break;
            }
            // Skip duplicates
            if let Entry::Vacant(e) = self.discovery_peers.entry(info.peer_id) {
                e.insert(info.addrs);
            }
        }
        trace!(target: "peer-manager", count = self.discovery_peers.len(), "discovery peers after processing");
    }

    /// Check peer counts and initiate dial attempts to maintain connection targets.
    fn discovery_heartbeat(&mut self) {
        // take discovery peers and filter ineligble peers
        let mut discovery_peers = std::mem::take(&mut self.discovery_peers);
        discovery_peers.retain(|peer_id, addrs| {
            let peer_info = PeerInfo { peer_id: *peer_id, addrs: addrs.clone() };
            self.eligible_for_discovery(&peer_info)
        });

        // calculate dial attempts needed for target connection limits
        let connected_or_dialing = self.connected_or_dialing_peers().len();

        // track isolation for backoff: when completely disconnected, avoid
        // dial storms that accumulate penalties and trigger permanent bans.
        let mut skip_dial = false;
        if connected_or_dialing == 0 {
            self.isolation_streak = self.isolation_streak.saturating_add(1);

            // exponential backoff: skip increasingly many heartbeats (2, 4, 8)
            if self.isolation_streak > 1 {
                let backoff = 1u32 << (self.isolation_streak - 1).min(3);
                if self.isolation_streak % backoff != 1 {
                    skip_dial = true;
                }
            }

            // seed from known_peers when discovery is empty
            if !skip_dial && discovery_peers.is_empty() {
                for (bls_key, info) in &self.known_peers {
                    let peer_id: PeerId = info.pubkey.clone().into();
                    if self.peer_banned(&peer_id) {
                        continue;
                    }
                    // A `/dnsaddr` member MUST be reached through the resolving `DialBls` path,
                    // which resolves it to a concrete `/p2p-circuit` before dialing. Raw-dialing
                    // the unresolved `/dnsaddr` here opens a non-circuit connection that
                    // `sanitize_ip_addr` denies ("no valid unbanned IP"); the resulting
                    // `on_dial_failure` then `register_disconnected`s the peer, racing with and
                    // tearing down the circuit the proper path just established. Committee members
                    // are re-dialed via `redial_missing_committee`, so seed only concrete
                    // (already-dialable) addresses and drop `/dnsaddr` ones.
                    let dialable: Vec<Multiaddr> = self
                        .dial_addrs(bls_key, info)
                        .into_iter()
                        .filter(|a| !crate::types::is_dnsaddr(a))
                        .collect();
                    if !dialable.is_empty() {
                        discovery_peers.insert(peer_id, dialable);
                    }
                }
                if !discovery_peers.is_empty() {
                    warn!(
                        target: "peer-manager",
                        seeded = discovery_peers.len(),
                        streak = self.isolation_streak,
                        "node isolated - seeding discovery from known peers"
                    );
                }
            }
        } else {
            self.isolation_streak = 0;
        }
        let peers_needed = self.config.target_num_peers.saturating_sub(connected_or_dialing);

        // used for random selections
        let mut rng = rand::rng();

        // initiate dial attempts (skip during isolation backoff)
        if peers_needed > 0 && !skip_dial {
            // randomly select peers to dial
            let to_dial: Vec<(PeerId, Vec<Multiaddr>)> = discovery_peers
                .iter()
                .map(|(id, addrs)| (*id, addrs.clone()))
                .choose_multiple(&mut rng, peers_needed);

            // remove from discovery and dial discovery candidate
            for (peer, addrs) in to_dial {
                debug!(target: "peer-manager", ?peer, "dialing peer for discovery");
                discovery_peers.remove(&peer);
                self.dial_peer(peer, addrs, None);
            }
        }

        // manage target discovery peer counts
        let max_discovery_peers = self.config.max_discovery_peers();
        let current_count = discovery_peers.len();
        if current_count > max_discovery_peers {
            debug!(target: "peer-manager", "pruning discovery peers");
            // prune excess
            let excess = current_count - max_discovery_peers;
            let to_remove: Vec<PeerId> =
                discovery_peers.keys().copied().choose_multiple(&mut rng, excess);
            for peer in to_remove {
                discovery_peers.remove(&peer);
            }

            debug!(
                target: "peer-manager",
                pruned = excess,
                remaining = discovery_peers.len(),
                "pruned excess discovery peers"
            );
        } else if current_count < max_discovery_peers {
            // emit discovery event to find closest peers
            debug!(target: "peer-manager", "discovery peers low");
            self.events.push_back(PeerEvent::Discovery);
        }

        // store discovery peers
        self.discovery_peers = discovery_peers;
    }

    /// Update a peer's status in the routing table.
    pub(crate) fn update_routing_for_peer(&mut self, peer_id: &PeerId, routable: bool) {
        self.peers.update_routing_for_peer(peer_id, routable);
    }
}
