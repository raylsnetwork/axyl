use crate::{
    admission::{AdmissionClass, ClassValues, RequestLimits},
    codec::{RLCodec, RLMessage},
    consensus::{
        behaviour::RLBehavior,
        types::{IDENTIFY_PROTOCOL_VERSION, PRIMARY_KAD_PROTO_NAME, WORKER_KAD_PROTO_NAME},
    },
    error::NetworkError,
    kad::{KadStore, KadStoreType},
    types::{NetworkEvent, NetworkHandle, NetworkResult, NodeRecord},
    ConsensusNetwork, NetworkMetrics,
};
use libp2p::{
    core::upgrade::Version, gossipsub, identify, kad, relay, request_response, Multiaddr, PeerId,
    SwarmBuilder, Transport,
};
use rayls_infrastructure_config::{KeyConfig, NetworkConfig};
use rayls_infrastructure_types::{
    BlsSigner, Database, NetworkKeypair, NetworkPublicKey, RaylsSender, TaskSpawner,
};
use std::{
    collections::{HashMap, HashSet, VecDeque},
    sync::Arc,
    time::{Duration, Instant},
};

/// How long gossipsub remembers a seen message id (`duplicate_cache_time`). Applies to both the
/// primary and the worker network, which share the builder in `new`. See there for why this is
/// far above the 60 s default.
const GOSSIP_DUPLICATE_CACHE_TIME: Duration = Duration::from_secs(15 * 60);

/// Gossipsub peer scoring that keeps every peer's score at exactly 0.
///
/// Scoring is enabled only for its heartbeat bookkeeping. When a peer advertises a message id
/// (IHAVE) that this node has not seen, gossipsub asks for it (IWANT) and records a promise that
/// the peer will deliver it within `iwant_followup_time`. The only code that removes a promise
/// whose message never arrives is the broken-promise check on each heartbeat, and gossipsub runs
/// it only while scoring is active. Without scoring, a peer that keeps advertising fresh ids it
/// never sends grows the promise map without bound (up to `max_control_messages_sent` ids per peer
/// per heartbeat), and the entries outlive its connection. This holds up to libp2p-gossipsub
/// 0.50.1; when upgrading, check whether gossipsub now expires promises without scoring, and if so
/// drop this helper and the per-message delivery records it costs.
///
/// Every weight is 0 and no topic is scored, so the score stays 0 whatever a peer does. With
/// scoring disabled, gossipsub reads every peer's score as 0, so at 0 the mesh, IHAVE/IWANT,
/// publish and graylist decisions are the ones made without scoring. The thresholds are set so
/// that none of them triggers at 0: the library defaults are not neutral (IP colocation alone
/// sends a peer on a shared host below the gossip and publish thresholds). Penalties and bans
/// stay with the peer manager.
///
/// Every field is spelled out, without `..Default::default()`: a gossipsub release that adds a
/// score term with a non-zero default weight must fail to compile here rather than move scores
/// off 0. A score that carries no information is not kept after the peer disconnects
/// (`retain_score` 0), so the cost is the score's per-message delivery record, kept for 2 minutes
/// (~400 B per message). gossipsub creates that record before it checks the topic subscription,
/// so a peer sending validly signed messages on topics this node never joined fills it at wire
/// rate, not at the honest message rate: the same exposure as the duplicate cache
/// ([`GOSSIP_DUPLICATE_CACHE_TIME`]), held for 2 minutes instead of 15.
fn neutral_peer_score() -> (gossipsub::PeerScoreParams, gossipsub::PeerScoreThresholds) {
    // The thresholds, counts and decays next to a weight of 0 have no effect; they are set only
    // because every field is spelled out. Tuning them changes nothing.
    let params = gossipsub::PeerScoreParams {
        // no per-topic scores (P1-P4)
        topics: HashMap::new(),
        topic_score_cap: 0.0,
        // P5: application score
        app_specific_weight: 0.0,
        // P6: peers sharing an IP
        ip_colocation_factor_weight: 0.0,
        ip_colocation_factor_threshold: 10.0,
        ip_colocation_factor_whitelist: HashSet::new(),
        // P7: broken promises and GRAFTs during backoff
        behaviour_penalty_weight: 0.0,
        behaviour_penalty_threshold: 0.0,
        behaviour_penalty_decay: 0.2,
        // messages dropped from a slow peer's send queue
        slow_peer_weight: 0.0,
        slow_peer_threshold: 0.0,
        slow_peer_decay: 0.2,
        decay_interval: Duration::from_secs(1),
        decay_to_zero: 0.1,
        retain_score: Duration::ZERO,
    };
    // gossipsub acts on `score < threshold`. The negative thresholds sit far below any score, so
    // none of them would trigger even if a weight became non-zero by mistake; the two that must be
    // >= 0 are exactly 0, which a score of 0 does not fall below.
    let thresholds = gossipsub::PeerScoreThresholds {
        gossip_threshold: -1e12,
        publish_threshold: -1e12,
        graylist_threshold: -1e12,
        accept_px_threshold: 0.0,
        opportunistic_graft_threshold: 0.0,
    };
    (params, thresholds)
}

/// Largest control part (IHAVE, IWANT, GRAFT, PRUNE and subscriptions) a peer's RPC may carry
/// (`max_control_message_size`).
///
/// gossipsub enforces it on receipt, before decoding: an RPC over it is refused whole, published
/// messages included, and the inbound stream is closed; the gossip handler disables itself on a
/// connection at its fifth inbound stream, so a few refusals stop gossip with that peer until it
/// reconnects. Senders do not split by size: they cap an IHAVE or IWANT at
/// `max_control_messages_sent` (5000) ids. With the default message id (the publisher's base58 peer
/// id and its decimal sequence number, at most 74 bytes on the wire), gossipsub's 16 KiB default
/// refuses an IHAVE or IWANT of more than about 220 ids, which one topic reaches at about 75
/// messages/s over the 3 s IHAVE window; peers on gossipsub 0.49 apply no limit when sending.
/// 512 KiB fits the largest honest one (5000 ids, about 362 KiB) and still bounds what a peer can
/// make the node scan before decoding.
const GOSSIP_MAX_CONTROL_MESSAGE_SIZE: usize = 512 * 1024;

/// The gossipsub configuration shared by the primary and worker networks.
fn gossipsub_config() -> NetworkResult<gossipsub::Config> {
    Ok(gossipsub::ConfigBuilder::default()
        .max_transmit_size(2 * 1024 * 1024) // 2 MiB
        // explicitly set default
        .heartbeat_interval(Duration::from_secs(1))
        // explicitly set default
        .validation_mode(gossipsub::ValidationMode::Strict)
        // RL specific: filter against authorized_publishers for certain topics
        .validate_messages()
        // Announce IDONTWANT to mesh peers as soon as we publish, not only on receive:
        // published batches approach max_transmit_size, and each duplicate a mesh peer sends
        // back costs a full path transit (doubly so when links hairpin through relay
        // circuits). Peers negotiate gossipsub v1.2 per connection, so this is a no-op toward
        // peers that don't support it.
        .idontwant_on_publish(true)
        // How long a seen message id is remembered. The default (60 s) is shorter than the
        // time a message can spend in transit during a stall (in transport buffers on a
        // stalled connection, or in the receiver's validation backlog): once that delay
        // passes 60 s, every certificate that then arrives re-enters the receiving node as
        // new, is re-verified, re-delivered and re-forwarded, and the mesh feeds on its own
        // backlog until nodes are restarted (mainnet 2026-10-05, 2026-10-06, 2026-10-26:
        // re-deliveries spaced exactly 60 s). 15 minutes is an order of magnitude above the
        // delays seen in those stalls. The cache holds message ids only (default ids of ~72 B;
        // ~200 B per cache entry in memory): at the ~20 messages/s mainnet sees across primary and
        // worker topics that is ~4 MB; a storm at 120/s would reach ~20 MB. The cache has
        // no size cap (gossipsub 0.49 and 0.50 expire entries only on insert) and an id is
        // cached before the topic-subscription check, so a connected peer can grow
        // it at wire rate with validly signed messages on topics we never validate,
        // now for 15 min instead of 60 s. Accepted: ~200 B per entry means ~10 MB per
        // minute of sustained spam from one peer, bounded by `max_peers`, and
        // nothing else in the node keys on it.
        .duplicate_cache_time(GOSSIP_DUPLICATE_CACHE_TIME)
        .max_control_message_size(GOSSIP_MAX_CONTROL_MESSAGE_SIZE)
        .build()?)
}

impl<Req, Res, DB, Events> ConsensusNetwork<Req, Res, DB, Events>
where
    Req: RLMessage,
    Res: RLMessage,
    DB: Database,
    Events: RaylsSender<NetworkEvent<Req, Res>> + Send + 'static,
{
    /// Convenience method for spawning a primary network instance.
    #[allow(clippy::too_many_arguments)]
    pub fn new_for_primary(
        network_config: &NetworkConfig,
        event_stream: Events,
        key_config: KeyConfig,
        db: DB,
        task_manager: TaskSpawner,
        external_addr: Multiaddr,
        network_metrics: Arc<NetworkMetrics>,
        admission: Vec<(AdmissionClass, ClassValues)>,
    ) -> NetworkResult<Self> {
        let network_key = key_config.primary_network_keypair().clone();
        Self::new(
            network_config,
            event_stream,
            key_config,
            network_key,
            db,
            task_manager,
            KadStoreType::Primary,
            external_addr,
            network_metrics,
            admission,
        )
    }

    /// Convenience method for spawning a worker network instance.
    #[allow(clippy::too_many_arguments)]
    pub fn new_for_worker(
        network_config: &NetworkConfig,
        event_stream: Events,
        key_config: KeyConfig,
        db: DB,
        task_manager: TaskSpawner,
        external_addr: Multiaddr,
        network_metrics: Arc<NetworkMetrics>,
        admission: Vec<(AdmissionClass, ClassValues)>,
    ) -> NetworkResult<Self> {
        let network_key = key_config.worker_network_keypair().clone();
        Self::new(
            network_config,
            event_stream,
            key_config,
            network_key,
            db,
            task_manager,
            KadStoreType::Worker,
            external_addr,
            network_metrics,
            admission,
        )
    }

    /// Create a new instance of Self.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        network_config: &NetworkConfig,
        event_stream: Events,
        key_config: KeyConfig,
        keypair: NetworkKeypair,
        db: DB,
        task_spawner: TaskSpawner,
        kad_type: KadStoreType,
        external_addr: Multiaddr,
        network_metrics: Arc<NetworkMetrics>,
        admission: Vec<(AdmissionClass, ClassValues)>,
    ) -> NetworkResult<Self> {
        let gossipsub_config = gossipsub_config()?;
        let mut gossipsub = gossipsub::Behaviour::new(
            gossipsub::MessageAuthenticity::Signed(keypair.clone()),
            gossipsub_config,
        )
        .map_err(NetworkError::GossipBehavior)?;
        // Expires IWANT promises that are never answered; scores stay 0 (see the helper).
        let (score_params, score_thresholds) = neutral_peer_score();
        gossipsub
            .with_peer_score(score_params, score_thresholds)
            .map_err(NetworkError::EnablePeerScoreBehavior)?;

        let rayls_codec =
            RLCodec::<Req, Res>::new(network_config.libp2p_config().max_rpc_message_size);

        let req_res = request_response::Behaviour::with_codec(
            rayls_codec,
            network_config.libp2p_config().supported_req_res_protocols.clone(),
            request_response::Config::default(),
        );
        let peer_id: PeerId = keypair.public().into();
        let kad_proto = match kad_type {
            KadStoreType::Primary => PRIMARY_KAD_PROTO_NAME,
            KadStoreType::Worker => WORKER_KAD_PROTO_NAME,
        };
        let mut kad_config = libp2p::kad::Config::new(kad_proto);
        // manually add peers
        kad_config.set_kbucket_inserts(kad::BucketInserts::Manual);
        kad_config.set_kbucket_size(network_config.libp2p_config().k_bucket_size);
        let two_days = Some(Duration::from_secs(48 * 60 * 60));
        let twelve_hours = Some(Duration::from_secs(12 * 60 * 60));
        kad_config
            .set_record_ttl(two_days)
            .set_record_filtering(kad::StoreInserts::FilterBoth)
            .set_publication_interval(twelve_hours)
            .set_query_timeout(Duration::from_secs(60))
            .set_provider_record_ttl(two_days);
        let kad_store = KadStore::new(db.clone(), &key_config, kad_type);
        let kademlia = kad::Behaviour::with_config(peer_id, kad_store.clone(), kad_config);

        let network_pubkey = keypair.public().into();
        let peer_config = network_config.peer_config();

        // DNS resolver used by the transport for /dns4 & /dnsaddr resolution.
        let (resolver_cfg, resolver_opts) = dns_resolver_config()?;
        // A standalone resolver with the same config, used to resolve committee `/dnsaddr` peers at
        // ingest so we can learn (and prune-protect) the relays we dial through -- configless: the
        // relay set is discovered from DNS, not passed in. See
        // `discover_and_register_relays`. Idle unless a `/dnsaddr` address is actually
        // ingested, so direct/`--relay` setups are unaffected.
        let relay_resolver = hickory_resolver::TokioResolver::builder_with_config(
            resolver_cfg.clone(),
            hickory_resolver::net::runtime::TokioRuntimeProvider::default(),
        )
        .with_options(resolver_opts.clone())
        .build()
        .map_err(|e| NetworkError::DnsConfig(format!("failed to build relay resolver: {e}")))?;

        // Identify: peers exchange the list of protocols they speak. Only our external address is
        // shared, never the local listen addresses.
        let identify = identify::Behaviour::new(
            identify::Config::new(IDENTIFY_PROTOCOL_VERSION.to_string(), keypair.public())
                .with_hide_listen_addrs(true),
        );

        // Relay client transport + behaviour. Built manually (rather than `.with_relay_client`) so
        // we control transport ordering below.
        let (relay_transport, relay_behaviour) = relay::client::new(peer_id);

        // create swarm
        //
        // Transport ordering matters: we add the relay client transport as an "other transport"
        // (OR'd with QUIC) BEFORE `.with_dns_config`, so the DNS transport ends up on the OUTSIDE:
        // `dns(or(quic, relay))`. That way a `/dnsaddr/.../p2p/<peer>` address is first resolved by
        // DNS into a `<relay>/p2p-circuit/p2p/<peer>` address and THEN dialed through the relay
        // transport. The builder's `.with_relay_client` puts relay outside DNS, which would resolve
        // the circuit and then (wrongly) dial it on QUIC -- so /dnsaddr failover would never open a
        // circuit. The relayed connection is upgraded with noise + yamux; the hop to the relay is
        // QUIC. Relay behaviour is only exercised for circuit addresses, so direct nets are
        // unaffected.
        let mut swarm = SwarmBuilder::with_existing_identity(keypair)
            .with_tokio()
            .with_quic_config(|config| network_config.quic_config().apply(config))
            .with_other_transport(|keypair| {
                // `with_other_transport` boxes the muxer itself, so stop at `.multiplex`.
                Ok::<_, Box<dyn std::error::Error + Send + Sync>>(
                    relay_transport
                        .upgrade(Version::V1Lazy)
                        .authenticate(libp2p::noise::Config::new(keypair)?)
                        .multiplex(libp2p::yamux::Config::default()),
                )
            })
            .map_err(|_| NetworkError::BuildSwarm)?
            // Resolve /dns4, /dns6 and /dnsaddr multiaddrs. Placed AFTER the relay transport so DNS
            // wraps it (see note above). Uses RAYLS_DNS_SERVER when set, else the system resolver.
            .with_dns_config(resolver_cfg, resolver_opts)
            .with_behaviour(|_| {
                RLBehavior::new(
                    gossipsub,
                    req_res,
                    kademlia,
                    peer_config,
                    relay_behaviour,
                    identify,
                    peer_id,
                )
            })
            .map_err(|_| NetworkError::BuildSwarm)?
            .with_swarm_config(|c| {
                // Open every stream with `V1Lazy`: the protocol name and the first data go out
                // together, so a request costs one round trip and not two (#482). Only the side
                // that opens the stream changes. The listener answers the same way in both modes,
                // so nodes with and without this can talk to each other.
                //
                // Lazy only applies to the last protocol name offered. That covers req/res, kad
                // and the relay client (one name each). Gossipsub offers several names and agrees
                // on the first one with every node of ours, so it stays on the normal handshake.
                //
                // A peer with no gossip protocol at all (a relay) is different: gossipsub sends
                // its last name lazily and never reads the "no", so `GossipsubNotSupported` does
                // not fire any more. The identify behaviour covers that case.
                //
                // A peer that does not speak the protocol is now found on the first read, not on
                // stream open. A request to such a peer fails with `OutboundFailure::Io`, where
                // it used to fail with `OutboundFailure::UnsupportedProtocols`.
                c.with_idle_connection_timeout(
                    network_config.libp2p_config().max_idle_connection_timeout,
                )
                .with_substream_upgrade_protocol_override(Version::V1Lazy)
            })
            .build();

        // set external address
        swarm.add_external_address(external_addr.clone());

        // If this node is reached via a relay, its own external address is a `/p2p-circuit` on that
        // relay. Register that relay as protected so the node doesn't ban its own relay (which
        // would drop the reservation and close its only listener). Committee peers' relays
        // are registered via `add_known_peer`, but a node's own relay -- especially for
        // non-committee nodes like observers -- is only visible here.
        swarm
            .behaviour_mut()
            .peer_manager
            .register_relays_from_addrs(std::slice::from_ref(&external_addr));

        let (handle, commands) = tokio::sync::mpsc::channel(100);
        let config = network_config.libp2p_config().clone();
        let pending_px_disconnects = HashMap::with_capacity(config.max_px_disconnects);
        let node_record = Self::create_node_record(external_addr, &key_config, network_pubkey);
        let network_label = match kad_type {
            KadStoreType::Primary => "primary",
            KadStoreType::Worker => "worker",
        };
        // Before the first epoch, every peer is an outsider; `NewEpoch` sets the member shares.
        let request_limits = RequestLimits::new(admission, network_metrics.clone(), network_label);
        let request_slots = request_limits.for_members(&HashSet::new());
        Ok(Self {
            swarm,
            handle,
            commands,
            event_stream,
            authorized_publishers: Default::default(),
            outbound_requests: Default::default(),
            inbound_requests: Default::default(),
            request_limits,
            request_slots,
            kad_record_queries: Default::default(),
            kad_expecting_to_fail_query_ids: Default::default(),
            kad_put_budget: Default::default(),
            config,
            connected_peers: VecDeque::new(),
            pending_px_disconnects,
            key_config,
            task_spawner,
            node_record,
            last_cleanup: Instant::now(),
            network_metrics,
            network_label,
            relay_reservations: Default::default(),
            relay_resolver,
            connection_paths: Default::default(),
        })
    }

    /// Return a [NetworkHandle] to send commands to this network.
    pub fn network_handle(&self) -> NetworkHandle<Req, Res> {
        NetworkHandle::new(self.handle.clone())
    }

    /// Create and sign this node's [NodeRecord].
    fn create_node_record(
        external_addr: Multiaddr,
        key_config: &KeyConfig,
        network_pubkey: NetworkPublicKey,
    ) -> NodeRecord {
        NodeRecord::build(network_pubkey, external_addr, |data| {
            key_config.request_signature_direct(data)
        })
    }
}

/// Build the DNS resolver config for the transport.
///
/// If `RAYLS_DNS_SERVER` is set (e.g. `127.0.0.1:5353` for a local dnsmasq serving `/dnsaddr`
/// records), resolve exclusively against that server -- avoids touching the system resolver /
/// systemd-resolved. Otherwise fall back to the system configuration (`/etc/resolv.conf`), i.e.
/// the same behaviour as plain `.with_dns()`.
fn dns_resolver_config(
) -> NetworkResult<(hickory_resolver::config::ResolverConfig, hickory_resolver::config::ResolverOpts)>
{
    use hickory_resolver::config::{
        ConnectionConfig, NameServerConfig, ResolverConfig, ResolverOpts,
    };

    let (cfg, mut opts) = match std::env::var("RAYLS_DNS_SERVER") {
        Ok(server) => {
            let addr: std::net::SocketAddr = server
                .parse()
                .map_err(|e| NetworkError::DnsConfig(format!("invalid RAYLS_DNS_SERVER: {e}")))?;
            // trust_negative_responses=false: don't cache an early NXDOMAIN/empty (e.g. a query
            // racing dnsmasq startup) as authoritative -- retry instead, so a transient miss
            // doesn't lock a name out for the resolver's cache lifetime.
            let mut udp = ConnectionConfig::udp();
            udp.port = addr.port();
            let mut tcp = ConnectionConfig::tcp();
            tcp.port = addr.port();
            let trust_negative_responses = false;
            let name_servers =
                vec![NameServerConfig::new(addr.ip(), trust_negative_responses, vec![udp, tcp])];
            (ResolverConfig::from_parts(None, vec![], name_servers), ResolverOpts::default())
        }
        Err(_) => hickory_resolver::system_conf::read_system_conf()
            .map_err(|e| NetworkError::DnsConfig(format!("failed to read system resolver: {e}")))?,
    };
    // Enable EDNS0: a `/dnsaddr` fan-out returns several long TXT records (each a full circuit
    // multiaddr), easily exceeding the 512-byte classic UDP limit. Without EDNS0 the response is
    // truncated (TC=1), forcing a TCP fallback that stalls -- the resolver then retries one name
    // forever and never resolves the rest. EDNS0 advertises a large UDP buffer so the whole answer
    // arrives in one datagram.
    opts.edns0 = true;
    Ok((cfg, opts))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The promise-expiry fix relies on every peer's gossipsub score staying exactly 0: no scored
    /// topic, every weight 0, and no threshold that a score of 0 falls below. A weight edited to
    /// gossipsub's default would still expire promises, but a broken promise would then push an
    /// honest peer below the gossip threshold and cut gossip with it.
    #[test]
    fn neutral_peer_score_never_moves_or_acts_on_a_score() {
        let (params, thresholds) = neutral_peer_score();
        params.validate().expect("params pass gossipsub's validation");
        thresholds.validate().expect("thresholds pass gossipsub's validation");

        assert!(params.topics.is_empty(), "a scored topic adds P1-P4 to the score");
        for (name, weight) in [
            ("app_specific_weight", params.app_specific_weight),
            ("ip_colocation_factor_weight", params.ip_colocation_factor_weight),
            ("behaviour_penalty_weight", params.behaviour_penalty_weight),
            ("slow_peer_weight", params.slow_peer_weight),
        ] {
            assert!(weight == 0.0, "{name} is {weight}, must be 0");
        }
        assert_eq!(params.retain_score, Duration::ZERO, "a zero score is not worth keeping");

        // gossipsub acts on `score < threshold`; a score of 0 must trigger none of them
        for (name, threshold) in [
            ("gossip", thresholds.gossip_threshold),
            ("publish", thresholds.publish_threshold),
            ("graylist", thresholds.graylist_threshold),
            ("accept_px", thresholds.accept_px_threshold),
            ("opportunistic_graft", thresholds.opportunistic_graft_threshold),
        ] {
            assert!(threshold <= 0.0, "{name} threshold {threshold} would act on a score of 0");
        }
    }

    /// The largest IHAVE or IWANT an honest peer sends must fit the control limit the node runs
    /// with, or receivers refuse it and, after a few refusals, stop gossiping with that peer.
    #[test]
    fn control_limit_fits_largest_honest_ihave() {
        let cfg = gossipsub_config().expect("gossipsub config builds");
        assert_eq!(cfg.max_control_message_size(), GOSSIP_MAX_CONTROL_MESSAGE_SIZE);

        // default message id: the publisher's base58 peer id and its decimal sequence number
        let peer = PeerId::from(libp2p::identity::Keypair::generate_ed25519().public());
        let id_len = peer.to_base58().len() + u64::MAX.to_string().len();
        // one protobuf tag byte and one length byte per id (ids are under 128 bytes)
        let per_id = id_len + 2;
        assert!(id_len < 128);
        let ids = cfg.max_control_messages_sent();
        // the topic name and the nested message framing of one IHAVE
        let framing = 1024;
        assert!(
            ids * per_id + framing <= cfg.max_control_message_size(),
            "an IHAVE of {ids} ids of {per_id} B does not fit {} B",
            cfg.max_control_message_size()
        );
    }
}
