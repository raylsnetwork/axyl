//! Metrics for the network.

use prometheus::{
    default_registry, register_gauge_vec_with_registry, register_int_counter_vec_with_registry,
    register_int_gauge_vec_with_registry, GaugeVec, IntCounterVec, IntGaugeVec, Registry,
};

#[derive(Clone, Debug)]
pub struct NetworkMetrics {
    // total number of connected peers.
    pub connected_peers_count: IntGaugeVec,
    // total number of banned peers.
    pub banned_peers_count: IntGaugeVec,
    // connected peers by peer id.
    pub connected_peers: IntGaugeVec,
    // banned peers by peer id.
    pub banned_peers: IntGaugeVec,
    /// peer scores by peer id.
    pub peer_scores: IntGaugeVec,
    /// gossipsub's own score for each connected peer (`gossipsub::Behaviour::peer_score`).
    ///
    /// Scoring runs with every weight at 0 only so that unanswered IWANT promises expire (see
    /// `neutral_peer_score`), so every series must read 0. Any other value means gossip no longer
    /// behaves as it does without scoring: a negative score prunes the peer from the mesh, and a
    /// positive one changes which peers a full mesh keeps.
    pub gossip_peer_scores: GaugeVec,
    /// Established connections by transport path ("circuit", "relay_direct", "direct_nonrelay").
    ///
    /// In a relayed-only topology "direct_nonrelay" must stay 0: every connection is either a leg
    /// to a relay server or a `/p2p-circuit` through one. Non-zero means the node opened a direct
    /// connection to a peer, bypassing the relays.
    pub connections_by_path: IntCounterVec,
    /// primary swarm's kademlia routing table (`kbuckets`), as an info-style gauge (like
    /// `connected_peers`): one series per `(peer_id, multiaddr)` of a peer this node is CONNECTED
    /// to, using the resolved address the connection runs on. Populated only on a successful
    /// connect, so unreachable peers never appear here. Contrast `advertised_peer_addr_primary`,
    /// which lists dial *intent*. Rebuilt each refresh (departed peers drop out); primary and
    /// worker use separate vecs so each can `reset()` its own without touching the other.
    pub kad_known_peer_addr_primary: IntGaugeVec,
    /// worker swarm's kademlia routing table; see [`Self::kad_known_peer_addr_primary`].
    pub kad_known_peer_addr_worker: IntGaugeVec,
    /// primary swarm's dial targets: one series per `(peer_id, multiaddr)` a peer ADVERTISED (via
    /// its DHT `NodeRecord` or committee bootstrap) that this node will redial -- including peers
    /// it has not connected to, so undialable/churn addresses show up here. Diff against
    /// `kad_known_peer_addr_primary` by `peer_id` (`advertised unless on(peer_id) kad_known`) to
    /// find targets that never connect. Same separate-vec / reset scheme.
    pub advertised_peer_addr_primary: IntGaugeVec,
    /// worker swarm's dial targets; see [`Self::advertised_peer_addr_primary`].
    pub advertised_peer_addr_worker: IntGaugeVec,
    /// primary swarm's kad-discovery dial candidates: one series per `(peer_id, multiaddr)` in the
    /// peer-manager's `discovery_peers` -- peers learned from OTHER nodes' routing tables via
    /// `get_closest_peers` and dialed on the heartbeat. Distinct from `advertised_peer_addr_*`
    /// (record/committee) and `kad_known_peer_addr_*` (connected): this is where a
    /// cross-host-unreachable address a co-located peer advertised (e.g. a `127.0.0.1`)
    /// surfaces as churn. Same separate-vec / reset scheme.
    pub discovery_peer_addr_primary: IntGaugeVec,
    /// worker swarm's kad-discovery dial candidates; see [`Self::discovery_peer_addr_primary`].
    pub discovery_peer_addr_worker: IntGaugeVec,
    /// Failed outbound dials by target `(peer_id, multiaddr, swarm)` (`swarm` = primary/worker).
    /// Each dial error
    /// increments once per attempted address. A climbing count for an unreachable address (e.g. a
    /// cross-host `127.0.0.1`) is the dial-churn signal -- and unlike the `*_peer_addr` gauges it
    /// captures every dial path (kad iterative query, discovery heartbeat, committee redial),
    /// including kad-internal dials that never land in an app-side map.
    pub dial_peer_addr_failures: IntCounterVec,
    /// This node's own identity, per swarm: `node_peer_addr_self{peer_id, authority, swarm} = 1`.
    /// `authority` is the node's BLS committee key (same across primary+worker); `peer_id` is the
    /// per-swarm libp2p id. Set once at startup, so `grep peer_addr` maps any peer id seen
    /// elsewhere back to a node and its authority.
    pub node_peer_addr_self: IntGaugeVec,
    /// The address(es) this node publishes (its `NodeRecord` / `external_addr`), per swarm. In
    /// practice `NodeRecord::build` uses exactly one, but the record holds a `Vec`. Set once at
    /// startup.
    pub node_peer_addr_external: IntGaugeVec,
    /// Addresses the primary swarm is currently listening on (`swarm.listeners()`). Refreshed each
    /// tick (listeners come and go); separate primary/worker vecs so each can `reset()` its own.
    pub node_peer_addr_listen_primary: IntGaugeVec,
    /// Addresses the worker swarm is currently listening on; see
    /// [`Self::node_peer_addr_listen_primary`].
    pub node_peer_addr_listen_worker: IntGaugeVec,
    /// Primary swarm's desired relay reservations: value `1` = active, `0` = desired but currently
    /// down (relay gone). Refreshed each tick. Surfaces a flapping relay that
    /// `node_peer_addr_listen_*` cannot (a down reservation is not a live listener).
    pub node_peer_addr_reservation_primary: IntGaugeVec,
    /// Worker swarm's desired relay reservations; see
    /// [`Self::node_peer_addr_reservation_primary`].
    pub node_peer_addr_reservation_worker: IntGaugeVec,
    /// Sizes of the peer manager's relay peer addr sets, one series per `set`: `registered`
    /// (prune-exempt, kept out of kad, skipped by fan-out), `configured` (from this node's own
    /// configuration, registered for life), `pending` (hops of circuits being dialed through,
    /// awaiting a circuit), `circuits` (live circuits through registered relays). Refreshed
    /// each tick. `registered` should track `configured` plus the relays this node is connected
    /// to and has had a circuit through; a `registered` that grows on its own is the signature
    /// of a peer id being granted relay status without a circuit.
    pub relay_peer_addr_set_size: IntGaugeVec,
    /// Gossip messages dropped by `verify_gossip` because the author was not on the topic's
    /// publisher list or had no peer id to BLS binding, per `(topic, kad_type)`. Neither
    /// forwarded nor penalized. On a node behind a committee rotation this is the sign that it
    /// is dropping its new committee's traffic; on a node under attack it counts the forged
    /// messages that reached it.
    pub gossip_ignored: IntCounterVec,
    /// Requests refused by admission because too many jobs were running, by class, by the limit
    /// that refused them, and by swarm (primary/worker).
    pub request_admission_busy: IntCounterVec,
    /// Inbound connections refused because the peer already held its share of connections, by
    /// tier (`important` for validators and trusted peers, `other` for the rest) and by
    /// swarm (primary/worker). An `important` refusal on an honest network means the share is
    /// too small for its topology.
    pub connections_refused_over_limit: IntCounterVec,
}

impl NetworkMetrics {
    pub fn try_new(registry: &Registry) -> Result<Self, prometheus::Error> {
        Ok(Self {
            connected_peers_count: register_int_gauge_vec_with_registry!(
                "connected_peers_count",
                "Total number of connected peers",
                &["kad_type"],
                registry
            )?,
            banned_peers_count: register_int_gauge_vec_with_registry!(
                "banned_peers_count",
                "Total number of banned peers",
                &["kad_type"],
                registry
            )?,
            connected_peers: register_int_gauge_vec_with_registry!(
                "connected_peers",
                "Connected peers by peer id",
                &["peer_id", "kad_type"],
                registry
            )?,
            banned_peers: register_int_gauge_vec_with_registry!(
                "banned_peers",
                "Banned peers by peer id",
                &["peer_id", "kad_type"],
                registry
            )?,
            peer_scores: register_int_gauge_vec_with_registry!(
                "peer_scores",
                "Peer scores by peer id",
                &["peer_id", "kad_type"],
                registry
            )?,
            gossip_peer_scores: register_gauge_vec_with_registry!(
                "gossip_peer_scores",
                "gossipsub score by connected peer id; must stay 0 (neutral scoring)",
                &["peer_id", "kad_type"],
                registry
            )?,
            connections_by_path: register_int_counter_vec_with_registry!(
                "connections_by_path",
                "Established connections classified by transport path",
                &["path", "kad_type"],
                registry
            )?,
            kad_known_peer_addr_primary: register_int_gauge_vec_with_registry!(
                "kad_known_peer_addr_primary",
                "Primary kademlia routing table (kbuckets): connected peers and the resolved address in use",
                &["peer_id", "multiaddr"],
                registry
            )?,
            kad_known_peer_addr_worker: register_int_gauge_vec_with_registry!(
                "kad_known_peer_addr_worker",
                "Worker kademlia routing table (kbuckets): connected peers and the resolved address in use",
                &["peer_id", "multiaddr"],
                registry
            )?,
            advertised_peer_addr_primary: register_int_gauge_vec_with_registry!(
                "advertised_peer_addr_primary",
                "Primary dial targets peers advertised (DHT record / committee); includes not-yet-connected peers",
                &["peer_id", "multiaddr"],
                registry
            )?,
            advertised_peer_addr_worker: register_int_gauge_vec_with_registry!(
                "advertised_peer_addr_worker",
                "Worker dial targets peers advertised (DHT record / committee); includes not-yet-connected peers",
                &["peer_id", "multiaddr"],
                registry
            )?,
            discovery_peer_addr_primary: register_int_gauge_vec_with_registry!(
                "discovery_peer_addr_primary",
                "Primary kad-discovery dial candidates (discovery_peers: peers learned via get_closest_peers, dialed on heartbeat)",
                &["peer_id", "multiaddr"],
                registry
            )?,
            discovery_peer_addr_worker: register_int_gauge_vec_with_registry!(
                "discovery_peer_addr_worker",
                "Worker kad-discovery dial candidates (discovery_peers: peers learned via get_closest_peers, dialed on heartbeat)",
                &["peer_id", "multiaddr"],
                registry
            )?,
            dial_peer_addr_failures: register_int_counter_vec_with_registry!(
                "dial_peer_addr_failures",
                "Failed outbound dials by target address (increments per attempted multiaddr on each dial error)",
                &["peer_id", "multiaddr", "swarm"],
                registry
            )?,
            node_peer_addr_self: register_int_gauge_vec_with_registry!(
                "node_peer_addr_self",
                "This node's own identity per swarm (peer_id + BLS authority)",
                &["peer_id", "authority", "swarm"],
                registry
            )?,
            node_peer_addr_external: register_int_gauge_vec_with_registry!(
                "node_peer_addr_external",
                "The address(es) this node publishes (its NodeRecord external_addr) per swarm",
                &["multiaddr", "swarm"],
                registry
            )?,
            node_peer_addr_listen_primary: register_int_gauge_vec_with_registry!(
                "node_peer_addr_listen_primary",
                "Addresses the primary swarm is currently listening on",
                &["multiaddr"],
                registry
            )?,
            node_peer_addr_listen_worker: register_int_gauge_vec_with_registry!(
                "node_peer_addr_listen_worker",
                "Addresses the worker swarm is currently listening on",
                &["multiaddr"],
                registry
            )?,
            node_peer_addr_reservation_primary: register_int_gauge_vec_with_registry!(
                "node_peer_addr_reservation_primary",
                "Primary swarm desired relay reservations (1 = active, 0 = desired but currently down)",
                &["multiaddr"],
                registry
            )?,
            node_peer_addr_reservation_worker: register_int_gauge_vec_with_registry!(
                "node_peer_addr_reservation_worker",
                "Worker swarm desired relay reservations (1 = active, 0 = desired but currently down)",
                &["multiaddr"],
                registry
            )?,
            relay_peer_addr_set_size: register_int_gauge_vec_with_registry!(
                "relay_peer_addr_set_size",
                "Size of the peer manager's relay peer addr sets (registered, configured, pending, circuits)",
                &["set", "swarm"],
                registry
            )?,
            gossip_ignored: register_int_counter_vec_with_registry!(
                "gossip_ignored",
                "Gossip dropped without forwarding or penalty: author not on the topic's publisher list or unbound",
                &["topic", "kad_type"],
                registry
            )?,
            request_admission_busy: register_int_counter_vec_with_registry!(
                "request_admission_busy",
                "Requests refused by admission because too many jobs were running",
                &["class", "limit", "swarm"],
                registry
            )?,
            connections_refused_over_limit: register_int_counter_vec_with_registry!(
                "connections_refused_over_limit",
                "Inbound connections refused because the peer already held its share of connections",
                &["tier", "swarm"],
                registry
            )?,
        })
    }
}

impl Default for NetworkMetrics {
    fn default() -> Self {
        match Self::try_new(default_registry()) {
            Ok(metrics) => metrics,
            Err(e) => {
                tracing::warn!(target: "rayls::metrics", ?e, "Network::try_new metrics error");
                // If we are in a test then don't panic on prometheus errors (usually an already
                // registered error) but try again with a new Registry. This is not
                // great for prod code, however should not happen, but will happen in tests do to
                // how Rust runs them so lets just gloss over it. cfg(test) does not
                // always work as expected.
                Self::try_new(&Registry::new()).expect("Prometheus error, are you using it wrong?")
            }
        }
    }
}
