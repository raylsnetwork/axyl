use crate::{
    codec::RLMessage,
    error::NetworkError,
    send_or_log_error,
    types::{NetworkCommand, NetworkEvent, NetworkInfo, NetworkResult},
    ConsensusNetwork,
};
use libp2p::{
    gossipsub::{IdentTopic, Topic, TopicHash},
    multiaddr::Protocol,
    Multiaddr,
};
use rayls_infrastructure_types::{Database, RaylsSender};
use tracing::{debug, error, info, warn};

impl<Req, Res, DB, Events> ConsensusNetwork<Req, Res, DB, Events>
where
    Req: RLMessage,
    Res: RLMessage,
    DB: Database,
    Events: RaylsSender<NetworkEvent<Req, Res>> + Send + 'static,
{
    /// Process commands for the network.
    pub(super) fn process_command(
        &mut self,
        command: NetworkCommand<Req, Res>,
    ) -> NetworkResult<()> {
        match command {
            NetworkCommand::UpdateAuthorizedPublishers { authorities, reply } => {
                // this value should be updated at the start of each epoch
                self.authorized_publishers = authorities;
                send_or_log_error!(reply, Ok(()), "UpdateAuthorizedPublishers");
            }
            NetworkCommand::StartListening { multiaddr, reply } => {
                // When listening on a relay circuit (a node may reserve on several relays for
                // failover), protect that relay from pruning so we don't tear down our own
                // reservation. No-op for direct (non-circuit) listen addresses.
                self.swarm
                    .behaviour_mut()
                    .peer_manager
                    .register_relays_from_addrs(std::slice::from_ref(&multiaddr));
                let is_relayed = multiaddr.iter().any(|p| matches!(p, Protocol::P2pCircuit));
                let res = self.swarm.listen_on(multiaddr.clone());
                // Track relay reservations so we can re-establish them if the relay drops and
                // later comes back (see `retry_relay_reservations`).
                if is_relayed {
                    self.relay_reservations.insert(multiaddr, res.as_ref().ok().copied());
                }
                send_or_log_error!(reply, res, "StartListening");
            }
            NetworkCommand::GetListener { reply } => {
                let addrs = self.swarm.listeners().cloned().collect();
                send_or_log_error!(reply, addrs, "GetListeners");
            }
            NetworkCommand::AddTrustedPeerAndDial { bls_pubkey, network_pubkey, addr, reply } => {
                // update peer manager
                // Configured entries carry timestamp 0: any signed record from the peer supersedes
                // them in `known_peers`, while the configured address is still dialed alongside
                // the record's (`PeerManager::dial_addrs`).
                self.swarm.behaviour_mut().peer_manager.add_trusted_peer_and_dial(
                    bls_pubkey,
                    NetworkInfo { pubkey: network_pubkey, multiaddrs: vec![addr], timestamp: 0 },
                    reply,
                );
            }
            NetworkCommand::AddExplicitPeer { bls_pubkey, network_pubkey, addr, reply } => {
                // update peer manager
                self.swarm.behaviour_mut().peer_manager.add_configured_peer(
                    bls_pubkey,
                    NetworkInfo {
                        pubkey: network_pubkey,
                        multiaddrs: vec![addr],
                        timestamp: 0, // configured hint, see AddTrustedPeerAndDial
                    },
                );
                let _ = reply.send(Ok(()));
            }
            NetworkCommand::AddBootstrapPeers { peers, reply } => {
                // update peer manager
                let mut dnsaddrs = Vec::new();
                let pm = &mut self.swarm.behaviour_mut().peer_manager;
                for (bls, info) in peers {
                    // Collect /dnsaddr advertise addresses so we can resolve them below and
                    // register the relays they're reached through (their committee address carries
                    // no circuit, so `add_known_peer` alone can't learn those relays).
                    if crate::types::is_dnsaddr(&info.network_address) {
                        dnsaddrs.push(info.network_address.clone());
                    }
                    pm.add_configured_peer(
                        bls,
                        NetworkInfo {
                            pubkey: info.network_key,
                            multiaddrs: vec![info.network_address],
                            timestamp: 0, // configured hint, see AddTrustedPeerAndDial
                        },
                    );
                }
                // Resolve /dnsaddr peers and register the relays we dial through (prune-exempt,
                // kept out of kad).
                //
                // This MUST NOT run on the swarm loop: `txt_lookup().await` blocks the loop for as
                // long as the resolver takes, and while blocked the swarm cannot service relayed
                // (yamux-over-circuit) connections -- which, unlike direct QUIC, have no
                // transport-level keep-alive -- so peers reset them and consensus connectivity
                // churns. Instead resolve in a detached task and hand the results back via
                // `RegisterRelays`, which registers cheaply on the loop. The registration may land
                // slightly after the first dials; that's fine (pruning only runs on excess peers at
                // heartbeat), and it's far better than stalling the loop.
                if !dnsaddrs.is_empty() {
                    let resolver = self.relay_resolver.clone();
                    let handle = self.handle.clone();
                    self.task_spawner.spawn_task("dnsaddr-relay-discovery", async move {
                        let circuits = resolve_relay_circuits(&resolver, &dnsaddrs).await;
                        if !circuits.is_empty() {
                            let _ = handle.send(NetworkCommand::RegisterRelays { circuits }).await;
                        }
                    });
                }
                let _ = reply.send(Ok(()));
            }
            NetworkCommand::RegisterRelays { circuits } => {
                // Cheap, non-blocking: just records relay peer ids (prune-exempt, kept out of kad).
                // Sent by the off-loop `/dnsaddr` discovery task spawned in `AddBootstrapPeers`.
                self.swarm.behaviour_mut().peer_manager.register_relays_from_addrs(&circuits);
            }
            NetworkCommand::Dial { peer_id, peer_addr, reply } => {
                self.swarm.behaviour_mut().peer_manager.dial_peer(
                    peer_id,
                    vec![peer_addr],
                    Some(reply),
                );
            }
            NetworkCommand::DialBls { bls_key, reply } => {
                debug!(target: "network", "command for dial bls {bls_key}");
                let Some((peer_id, addrs)) =
                    self.swarm.behaviour().peer_manager.auth_to_peer(bls_key)
                else {
                    let _ = reply.send(Err(NetworkError::PeerMissing));
                    return Ok(());
                };
                // Split committee `/dnsaddr` addresses from any already-concrete ones.
                let (dnsaddrs, concrete): (Vec<_>, Vec<_>) =
                    addrs.into_iter().partition(crate::types::is_dnsaddr);
                if dnsaddrs.is_empty() {
                    // Nothing to resolve; dial the concrete addresses directly.
                    self.swarm.behaviour_mut().peer_manager.dial_peer(
                        peer_id,
                        concrete,
                        Some(reply),
                    );
                } else {
                    // Resolve `/dnsaddr` -> concrete `/p2p-circuit` addresses at dial time, OFF the
                    // swarm loop. This must NOT be dialed as `/dnsaddr`: the relay client behaviour
                    // picks its connection handler from the multiaddr shape (`is_relayed`), so it
                    // has to see the `/p2p-circuit`; dialing `/dnsaddr` (resolved only inside the
                    // DNS transport) makes it treat the relayed connection as a direct link to a
                    // relay and reset it. Resolving here (rather than caching) keeps it always
                    // fresh -- a reconnect picks up whatever relays DNS currently advertises, which
                    // is how failover works. The DNS lookup is async, hence the detached task.
                    let resolver = self.relay_resolver.clone();
                    let handle = self.handle.clone();
                    self.task_spawner.spawn_task("dial-resolve-dnsaddr", async move {
                        let mut resolved = resolve_relay_circuits(&resolver, &dnsaddrs).await;
                        // A `/dnsaddr` host advertises circuits for several peer ids (e.g. a
                        // validator's primary and worker); keep only those that terminate at the
                        // peer we're dialing.
                        resolved.retain(
                            |c| matches!(c.iter().last(), Some(Protocol::P2p(id)) if id == peer_id),
                        );
                        let mut all = concrete;
                        all.extend(resolved);
                        if all.is_empty() {
                            let _ = reply.send(Err(NetworkError::Dial(
                                "no circuit addresses resolved from /dnsaddr".to_string(),
                            )));
                        } else {
                            let _ = handle
                                .send(NetworkCommand::DialResolved { peer_id, addrs: all, reply })
                                .await;
                        }
                    });
                }
            }
            NetworkCommand::DialResolved { peer_id, addrs, reply } => {
                self.swarm.behaviour_mut().peer_manager.dial_peer(peer_id, addrs, Some(reply));
            }
            NetworkCommand::LocalPeerId { reply } => {
                let peer_id = *self.swarm.local_peer_id();
                send_or_log_error!(reply, peer_id, "LocalPeerId");
            }
            NetworkCommand::Publish { topic, msg, reply } => {
                let topic_hash = TopicHash::from_raw(topic.clone());
                let mesh_peers: Vec<_> =
                    self.swarm.behaviour_mut().gossipsub.mesh_peers(&topic_hash).cloned().collect();
                let all_topic_peers: Vec<_> = self
                    .swarm
                    .behaviour_mut()
                    .gossipsub
                    .all_peers()
                    .filter(|(_, topics)| topics.contains(&&topic_hash))
                    .map(|(peer_id, _)| *peer_id)
                    .collect();

                let res = self.swarm.behaviour_mut().gossipsub.publish(topic_hash, msg);

                if res.is_err() {
                    warn!(
                        target: "network::gossipsub",
                        ?topic,
                        ?res,
                        mesh_peer_count = mesh_peers.len(),
                        ?mesh_peers,
                        all_topic_peer_count = all_topic_peers.len(),
                        ?all_topic_peers,
                        connected_peers = self.connected_peers.len(),
                        "gossipsub PUBLISH FAILED"
                    );
                } else {
                    debug!(
                        target: "network::gossipsub",
                        ?topic,
                        mesh_peer_count = mesh_peers.len(),
                        all_topic_peer_count = all_topic_peers.len(),
                        connected_peers = self.connected_peers.len(),
                        "gossipsub publish OK"
                    );
                }

                send_or_log_error!(reply, res, "Publish");
            }
            NetworkCommand::Subscribe { topic, publishers, reply } => {
                let sub: IdentTopic = Topic::new(&topic);
                let res = self.swarm.behaviour_mut().gossipsub.subscribe(&sub);
                self.authorized_publishers.insert(topic.clone(), publishers);

                let topic_hash: TopicHash = sub.into();
                let mesh_peers: Vec<_> =
                    self.swarm.behaviour_mut().gossipsub.mesh_peers(&topic_hash).cloned().collect();
                let all_topic_peers: Vec<_> = self
                    .swarm
                    .behaviour_mut()
                    .gossipsub
                    .all_peers()
                    .filter(|(_, topics)| topics.contains(&&topic_hash))
                    .map(|(peer_id, _)| *peer_id)
                    .collect();

                info!(
                    target: "network::gossipsub",
                    ?topic,
                    ?res,
                    mesh_peer_count = mesh_peers.len(),
                    ?mesh_peers,
                    all_topic_peer_count = all_topic_peers.len(),
                    ?all_topic_peers,
                    connected_peers = self.connected_peers.len(),
                    "SUBSCRIBE to topic"
                );

                send_or_log_error!(reply, res, "Subscribe");
            }
            NetworkCommand::Unsubscribe { topic, reply } => {
                let sub: IdentTopic = Topic::new(&topic);
                let was_subscribed = self.swarm.behaviour_mut().gossipsub.unsubscribe(&sub);
                self.authorized_publishers.remove(&topic);
                if was_subscribed {
                    info!(target: "network::gossipsub", ?topic, "UNSUBSCRIBE from topic");
                } else {
                    debug!(target: "network::gossipsub", ?topic, "UNSUBSCRIBE from a topic not subscribed");
                }
                send_or_log_error!(reply, was_subscribed, "Unsubscribe");
            }
            NetworkCommand::ConnectedPeerIds { reply } => {
                let res = self.swarm.behaviour().peer_manager.connected_peers_only();
                debug!(target: "network", ?res, "peer manager connected peers:");
                send_or_log_error!(reply, res, "ConnectedPeers");
            }
            NetworkCommand::ConnectedPeers { reply } => {
                let peers = self
                    .swarm
                    .behaviour()
                    .peer_manager
                    .connected_or_dialing_peers()
                    .iter()
                    .flat_map(|id| self.swarm.behaviour().peer_manager.peer_to_bls(id))
                    .collect();
                debug!(target: "network", ?peers, "peer manager connected peers:");
                send_or_log_error!(reply, peers, "ConnectedPeers");
            }
            NetworkCommand::PeerScore { peer_id, reply } => {
                let opt_score = self.swarm.behaviour().peer_manager.peer_score(&peer_id);
                send_or_log_error!(reply, opt_score, "PeerScore");
            }
            NetworkCommand::AllPeers { reply } => {
                let collection = self
                    .swarm
                    .behaviour_mut()
                    .gossipsub
                    .all_peers()
                    .map(|(peer_id, vec)| (*peer_id, vec.into_iter().cloned().collect()))
                    .collect();

                send_or_log_error!(reply, collection, "AllPeers");
            }
            NetworkCommand::MeshPeers { topic, reply } => {
                let topic: IdentTopic = Topic::new(&topic);
                let collection = self
                    .swarm
                    .behaviour_mut()
                    .gossipsub
                    .mesh_peers(&topic.into())
                    .cloned()
                    .collect();
                send_or_log_error!(reply, collection, "MeshPeers");
            }
            NetworkCommand::SendRequest { peer, request, reply } => {
                debug!(target: "network", "send request for bls {peer}");
                if let Some((peer_id, addr)) =
                    self.swarm.behaviour().peer_manager.auth_to_peer(peer)
                {
                    // Rayls: Check if peer is actually connected before sending to avoid
                    // OutboundFailure spam from sending to known but not-yet-connected peers
                    if !self.swarm.behaviour().peer_manager.is_connected(&peer_id) {
                        debug!(
                            target: "network",
                            ?peer_id,
                            "request delayed - peer not yet connected"
                        );
                        let _ = reply.send(Err(NetworkError::PeerNotConnected));
                        return Ok(());
                    }

                    debug!(target: "network", "trying to send to {peer_id} at {addr:?}");
                    let request_id = self
                        .swarm
                        .behaviour_mut()
                        .req_res
                        .send_request_with_addresses(&peer_id, request, addr);
                    self.outbound_requests.insert((peer_id, request_id), reply);
                } else {
                    // Best effort to return an error to caller.
                    let _ = reply.send(Err(NetworkError::PeerMissing));
                }
            }
            NetworkCommand::SendRequestDirect { peer, request, reply } => {
                let request_id = self.swarm.behaviour_mut().req_res.send_request(&peer, request);
                self.outbound_requests.insert((peer, request_id), reply);
            }
            NetworkCommand::SendRequestAny { request, reply } => {
                // Rotating an empty list will panic...
                if !self.connected_peers.is_empty() {
                    self.connected_peers.rotate_left(1);
                }

                // find first non-banned peer that can actually serve a request. Relays are in
                // `connected_peers` (the direct leg we route circuits over) but only speak the
                // circuit protocol, so picking one as a request target always fails, as an `Io`
                // error on the first read (streams open with `V1Lazy`) or as a reset stream.
                // Skip registered relays and the hops of circuits still being dialed alike: a
                // hop cannot serve a request whether or not its circuit has confirmed yet.
                if let Some(peer) = self.connected_peers.iter().find(|p| {
                    let pm = &self.swarm.behaviour().peer_manager;
                    !pm.peer_banned(p) && !pm.is_relay_hop_candidate(p)
                }) {
                    let request_id = self.swarm.behaviour_mut().req_res.send_request(peer, request);
                    self.outbound_requests.insert((*peer, request_id), reply);
                } else {
                    let _ = reply.send(Err(NetworkError::NoPeers));
                }
            }
            NetworkCommand::SendResponse { response, channel, reply } => {
                let (channel, response) = channel.into_parts(response);
                // If libp2p refuses the answer (the request is already gone), its place is freed
                // here and the answer goes back on `reply`; the handle reports it as an error.
                let res = self
                    .swarm
                    .behaviour_mut()
                    .req_res
                    .send_response(channel, response)
                    .map_err(|held| held.msg);
                send_or_log_error!(reply, res, "SendResponse");
            }
            NetworkCommand::PendingRequestCount { reply } => {
                let count = self.outbound_requests.len();
                send_or_log_error!(reply, count, "SendResponse");
            }
            NetworkCommand::ReportPenalty { peer, penalty } => {
                debug!(target: "network", "penalty reported for peer {peer}");
                // Resolve through the bound mapping only: a third-party record may name any
                // network key for this BLS key, and a penalty must not land on the peer it named.
                if let Some(peer) = self.swarm.behaviour().peer_manager.bound_auth_to_peer(peer) {
                    self.swarm.behaviour_mut().peer_manager.process_penalty(peer, penalty);
                } else {
                    // debug, not warn: gossip attributed from a registered validator's record
                    // reaches here once per message for a key with no binding, and a validator
                    // must not be able to fill the log of every node it is not connected to
                    debug!(target: "peer-manager", ?peer, "unable to assess penalty for peer");
                }
            }
            NetworkCommand::DisconnectPeer { peer_id, reply } => {
                // this is called after timeout for disconnected peer exchanges
                let res = self.swarm.disconnect_peer_id(peer_id);
                send_or_log_error!(reply, res, "DisconnectPeer");
            }
            NetworkCommand::PeersForExchange { reply } => {
                let peers = self.swarm.behaviour_mut().peer_manager.peers_for_exchange();
                send_or_log_error!(reply, peers, "PeersForExchange");
            }
            NetworkCommand::NewEpoch { committee, previous, registered } => {
                // Members of this and the previous committee get their own share of each
                // admitted request class; the previous ones may still be finishing their epoch.
                let members = committee.union(&previous).copied().collect();
                self.request_slots = self.request_limits.for_members(&members);
                // at the start of a new epoch, each node needs to know:
                // - the current committee, so its members are never banned
                // - every registered validator, so their node records (and only theirs) are
                //   admitted to the kad store; a newly staked candidate becomes storable from this
                //   boundary on, epochs before it is seated, with no config change

                info!(target: "network", this_node=?self.swarm.local_peer_id(), "network update for next committee - ensuring no committee members are banned");
                // ensure that the next committee isn't banned; refresh the registered set the
                // kad store and the peer tables are gated on
                self.swarm.behaviour_mut().peer_manager.new_epoch(committee, registered);
                // Republish our own record now: peers admit a newly registered key only from
                // this boundary on, and the next scheduled republish could be hours away. The put
                // reaches the K peers closest to our key, which is the set lookups ask, not every
                // node; a node elsewhere learns the record from a GetRecord, or directly when we
                // connect to it. Best effort: a peer whose own NewEpoch has not run yet binds
                // this record without storing it, and the next boundary or the 12-hour republish
                // catches it up. On
                // the initial epoch this runs before the listeners are up, on the primary and
                // the worker alike, and is a no-op; the startup publish and the per-connection
                // push cover that case. Put
                // only: the provider announcement is dropped by every peer, so it is made once
                // at startup and not re-walked at every boundary. Every node republishes,
                // observers included: an observer's record is never stored by anyone, but the
                // per-connection push that binds it can fail on a fresh circuit (seen in the
                // field as `QuorumFailed` right after connect), and without this walk the next
                // retry would be the 12-hour republish. The walk costs the K receivers one
                // verify each; that is the price of an observer rebinding within an epoch.
                self.publish_our_record();
            }
            NetworkCommand::FindAuthorities { bls_keys } => {
                // this will trigger a PeerEvent to fetch records through kad if not in the peer map
                self.swarm.behaviour_mut().peer_manager.find_authorities(bls_keys);
            }
        }

        Ok(())
    }
}

/// Resolve each `/dnsaddr/<host>/...` address's `_dnsaddr.<host>` TXT records into the circuit
/// multiaddrs they advertise (`dnsaddr=<multiaddr>` entries). This is how a node learns -- from
/// DNS, configlessly -- which relays it dials through when peers are advertised via `/dnsaddr`, so
/// it can register them as protected and not ban them (which would trigger an IP-level cascade).
///
/// Free function taking a cloned resolver so it can run in a detached task off the swarm event
/// loop -- the DNS lookup must never block the loop (see `AddBootstrapPeers`). The returned
/// circuits are handed back via `NetworkCommand::RegisterRelays` for on-loop registration.
///
/// The zone is untrusted input, so every entry is validated against the `/dnsaddr` it was looked
/// up for (see [`crate::types::dnsaddr_entry_matches`]): it must terminate at that address's
/// `/p2p/<id>` -- the authenticated anchor, since the `/dnsaddr` itself came from the committee /
/// a BLS-signed record. Both relay circuits and direct addresses qualify (a split-horizon zone
/// serves direct records to co-located nodes). At most [`MAX_CIRCUITS_PER_DNSADDR`] entries are
/// accepted per name, and a `/dnsaddr` without a `/p2p` suffix cannot be validated and is skipped.
/// Without this a poisoned or misconfigured zone could register arbitrary peers as protected
/// relays (via `RegisterRelays`) or fan dials out to an unbounded set of addresses.
async fn resolve_relay_circuits(
    resolver: &hickory_resolver::TokioResolver,
    dnsaddrs: &[Multiaddr],
) -> Vec<Multiaddr> {
    let mut circuits = Vec::new();
    for addr in dnsaddrs {
        let Some(host) = addr.iter().find_map(|p| match p {
            Protocol::Dnsaddr(h) => Some(h.to_string()),
            _ => None,
        }) else {
            continue;
        };
        // The trust anchor: the `/dnsaddr`'s own `/p2p/<id>` suffix (the last `P2p` component).
        let Some(expected_dst) = addr
            .iter()
            .filter_map(|p| match p {
                Protocol::P2p(id) => Some(id),
                _ => None,
            })
            .last()
        else {
            warn!(target: "network", %addr, "/dnsaddr has no /p2p suffix; cannot validate resolved circuits, skipping");
            continue;
        };
        let name = format!("_dnsaddr.{host}");
        match resolver.txt_lookup(name.clone()).await {
            Ok(txts) => {
                let mut accepted = 0usize;
                'records: for record in txts.answers() {
                    let hickory_resolver::proto::rr::RData::TXT(txt) = &record.data else {
                        continue;
                    };
                    for data in txt.txt_data.iter() {
                        let Ok(s) = std::str::from_utf8(data) else { continue };
                        let Some(rest) = s.strip_prefix("dnsaddr=") else { continue };
                        let Ok(ma) = rest.parse::<Multiaddr>() else { continue };
                        if !crate::types::dnsaddr_entry_matches(&ma, &expected_dst) {
                            debug!(target: "network", %name, %ma, %expected_dst, "rejecting resolved dnsaddr entry: does not terminate at the anchored peer");
                            continue;
                        }
                        if accepted >= MAX_CIRCUITS_PER_DNSADDR {
                            warn!(target: "network", %name, cap = MAX_CIRCUITS_PER_DNSADDR, "dnsaddr advertises more circuits than the cap; ignoring the rest");
                            break 'records;
                        }
                        circuits.push(ma);
                        accepted += 1;
                    }
                }
            }
            Err(e) => {
                warn!(target: "network", %name, ?e, "failed to resolve /dnsaddr for relay discovery");
            }
        }
    }
    circuits
}

/// Upper bound on entries accepted per `/dnsaddr` name. The zone is untrusted input: without a
/// cap a single answer (up to 64 KiB over TCP, i.e. a few hundred circuit records) could register
/// an unbounded number of "relays" and fan out an unbounded number of dials. Generous relative to
/// real deployments (a node fronts itself with a couple of relays for failover, so 2-4 records per
/// name) and equal to `libp2p-dns`'s own `MAX_TXT_RECORDS`.
const MAX_CIRCUITS_PER_DNSADDR: usize = 16;
