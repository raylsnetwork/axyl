//! Constants and trait implementations for network compatibility.

use crate::{
    admission::RequestPermits,
    codec::{HeldResponse, RLMessage},
    error::NetworkError,
    peers::Penalty,
    GossipMessage, PeerExchangeMap,
};
pub use libp2p::gossipsub::MessageId;
use libp2p::{
    core::transport::ListenerId,
    gossipsub::{PublishError, SubscriptionError, TopicHash},
    multiaddr::Protocol,
    request_response, Multiaddr, PeerId, TransportError,
};
use rayls_infrastructure_types::{
    encode, now, BlsPublicKey, BlsSignature, NetworkPublicKey, P2pNode, TimestampSec,
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    fmt,
    net::{IpAddr, SocketAddr},
};
use tokio::sync::{mpsc, oneshot};
use tracing::debug;

#[cfg(test)]
#[path = "tests/types.rs"]
mod network_types;

/// The result for network operations.
pub type NetworkResult<T> = Result<T, NetworkError>;

/// The channel to answer one peer's request on.
///
/// For a request whose class bounds its answers, it holds the request's answer-class permits.
/// Answering moves them into the answer, which keeps them until libp2p is done writing; dropping
/// the channel unanswered gives them back.
pub struct ResponseChannel<Res> {
    /// The libp2p channel.
    inner: request_response::ResponseChannel<HeldResponse<Res>>,
    /// The answer-class permits, if the request took any.
    guard: Option<RequestPermits>,
}

impl<Res> ResponseChannel<Res> {
    /// A channel holding `guard` until it is answered or dropped.
    pub(crate) fn new(
        inner: request_response::ResponseChannel<HeldResponse<Res>>,
        guard: Option<RequestPermits>,
    ) -> Self {
        Self { inner, guard }
    }

    /// The libp2p channel, and `response` carrying this channel's permits.
    pub(crate) fn into_parts(
        self,
        response: Res,
    ) -> (request_response::ResponseChannel<HeldResponse<Res>>, HeldResponse<Res>) {
        (self.inner, HeldResponse { msg: response, guard: self.guard })
    }
}

impl<Res> fmt::Debug for ResponseChannel<Res> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ResponseChannel").field("holds_permits", &self.guard.is_some()).finish()
    }
}

/// Returns true when the address contains a `/dnsaddr` component.
///
/// Such an address is advertise-only: it names relay circuits via `_dnsaddr` DNS TXT records,
/// so it can neither be listened on nor dialed raw (the relay client selects its connection
/// handler from the literal address shape) - it must be resolved to concrete circuits first.
pub fn is_dnsaddr(addr: &Multiaddr) -> bool {
    addr.iter().any(|p| matches!(p, Protocol::Dnsaddr(_)))
}

/// Returns true when the address names an unspecified IP (`0.0.0.0` or `::`).
///
/// Such an address is a listen address, never a destination: the transport refuses to dial it
/// before any packet leaves the host. A peer publishes one when it advertises the address it
/// binds to instead of the one it is reached at.
pub fn is_unspecified_ip(addr: &Multiaddr) -> bool {
    addr.iter().any(|p| match p {
        Protocol::Ip4(ip) => ip.is_unspecified(),
        Protocol::Ip6(ip) => ip.is_unspecified(),
        _ => false,
    })
}

/// Returns true when the address names a transport destination (an IP or a DNS name), as
/// opposed to a bare `/p2p/<peer-id>` identity, which names a peer but no way to reach it.
pub fn has_transport(addr: &Multiaddr) -> bool {
    addr.iter().any(|p| {
        matches!(
            p,
            Protocol::Ip4(_)
                | Protocol::Ip6(_)
                | Protocol::Dns(_)
                | Protocol::Dns4(_)
                | Protocol::Dns6(_)
                | Protocol::Dnsaddr(_)
        )
    })
}

/// Returns true when the address is one the node dials: it names a transport and is not an
/// unspecified IP. The one rule for the dial list (`PeerManager::dial_addrs`) and for anything
/// that reports on it, so the two cannot drift apart.
pub fn is_dialable(addr: &Multiaddr) -> bool {
    has_transport(addr) && !is_unspecified_ip(addr)
}

/// Extracts the relay server's [`PeerId`] from a circuit address of the form
/// `<relay-addr>/p2p/<relay-id>/p2p-circuit/p2p/<dst-id>`: the `P2p` component immediately
/// preceding the `P2pCircuit` protocol. Returns `None` for non-relayed addresses.
pub fn circuit_relay_peer_id(addr: &Multiaddr) -> Option<PeerId> {
    let mut last_p2p = None;
    for proto in addr.iter() {
        match proto {
            Protocol::P2p(peer) => last_p2p = Some(peer),
            Protocol::P2pCircuit => return last_p2p,
            _ => {}
        }
    }
    None
}

/// Returns true when `candidate` terminates at `expected_dst`: either a relay circuit
/// `<relay>/p2p/<relay-id>/p2p-circuit/p2p/<expected_dst>` or a direct `<addr>/p2p/<expected_dst>`.
///
/// This is the acceptance test for an address learned from an untrusted source such as a
/// `_dnsaddr` DNS TXT record. The `/dnsaddr/<host>/p2p/<id>` address it was resolved for comes
/// from the committee / a BLS-signed record, so its `/p2p/<id>` suffix is the authenticated
/// anchor: an entry terminating at a different peer (or at none) is rejected. Without this a
/// poisoned zone could register arbitrary peers as protected relays or point a dial at a peer
/// other than the one intended. Direct entries are deliberately allowed -- a split-horizon zone
/// serves them to co-located nodes (`MULTI_LISTEN`), noise authenticates the destination anyway,
/// and a non-circuit yields no relay hop to protect. It does NOT authenticate the relay hop
/// itself -- nothing signed names it. Hops learned this way are registered as configured relays
/// because the zone is anchored to the committee config; hops learned from peers' records are
/// only registered once a circuit through them is actually established (see
/// `PeerManager::relay_circuit_established`).
pub fn dnsaddr_entry_matches(candidate: &Multiaddr, expected_dst: &PeerId) -> bool {
    matches!(candidate.iter().last(), Some(Protocol::P2p(id)) if id == *expected_dst)
}

/// The transport path a swarm connection was established over.
///
/// Every protocol (gossipsub, kademlia, request-response) is multiplexed over the swarm's
/// connections, so classifying each connection once at establishment is sufficient to audit that
/// a relayed-only node never exchanges a message with a peer outside a `/p2p-circuit`: a request
/// cannot travel over a connection that does not exist.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum ConnectionPath {
    /// A `/p2p-circuit` connection relayed through a relay server.
    Circuit {
        /// The relay server the circuit runs through, when the address names it.
        relay: Option<PeerId>,
        /// The relay server's transport endpoint (the first-hop leg the circuit rides on). This is
        /// NOT the peer's own endpoint -- a relayed peer's address is never observable here
        /// (that's the point of the relay) -- it's the relay we circuit through, for log
        /// correlation.
        relay_endpoint: Option<Endpoint>,
    },
    /// A direct connection to a registered relay server (the first-hop leg circuits ride on).
    RelayDirect {
        /// The relay server's transport endpoint.
        endpoint: Option<Endpoint>,
    },
    /// A direct connection to a non-relay peer.
    ///
    /// Forbidden in a relayed-only topology: a private validator must only ever hold relay legs
    /// and circuits.
    DirectNonRelay {
        /// The peer's transport endpoint.
        endpoint: Option<Endpoint>,
    },
}

impl ConnectionPath {
    /// Classifies the negotiated endpoint of an established connection.
    ///
    /// The circuit marker sits on the dial address for outbound connections and on the local
    /// (listen) address for inbound ones - a relayed inbound's send-back address is a bare
    /// `/p2p/<src>` with no transport to classify.
    pub fn classify(endpoint: &libp2p::core::ConnectedPoint, peer_is_relay: bool) -> Self {
        let path_addr = match endpoint {
            libp2p::core::ConnectedPoint::Dialer { address, .. } => address,
            libp2p::core::ConnectedPoint::Listener { local_addr, .. } => local_addr,
        };
        let ep = Endpoint::from_multiaddr(path_addr);
        if path_addr.iter().any(|p| matches!(p, Protocol::P2pCircuit)) {
            Self::Circuit { relay: circuit_relay_peer_id(path_addr), relay_endpoint: ep }
        } else if peer_is_relay {
            Self::RelayDirect { endpoint: ep }
        } else {
            Self::DirectNonRelay { endpoint: ep }
        }
    }

    /// Returns the `path` label value for the `connections_by_path` metric.
    pub fn metric_label(&self) -> &'static str {
        match self {
            Self::Circuit { .. } => "circuit",
            Self::RelayDirect { .. } => "relay_direct",
            Self::DirectNonRelay { .. } => "direct_nonrelay",
        }
    }
}

impl fmt::Debug for ConnectionPath {
    /// Compact one-line form for logs, e.g. `circuit via 10.20.0.11:4001/quic-v1 relay=12D3KooW…`,
    /// `relay-direct 10.20.0.11:4001/quic-v1`, `direct 10.0.0.5:4001/tcp` -- no `Some(..)`/struct
    /// noise. An unknown endpoint (bare `/p2p`) or relay is elided.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Circuit { relay, relay_endpoint } => {
                f.write_str("circuit")?;
                if let Some(ep) = relay_endpoint {
                    write!(f, " {ep:?}")?;
                }
                if let Some(relay) = relay {
                    write!(f, " relay={relay}")?;
                }
                Ok(())
            }
            Self::RelayDirect { endpoint } => {
                f.write_str("relay-direct")?;
                if let Some(ep) = endpoint {
                    write!(f, " {ep:?}")?;
                }
                Ok(())
            }
            Self::DirectNonRelay { endpoint } => {
                f.write_str("direct")?;
                if let Some(ep) = endpoint {
                    write!(f, " {ep:?}")?;
                }
                Ok(())
            }
        }
    }
}

/// Logging wrapper for the next hop a message traversed -- an optional [`ConnectionPath`]. Renders
/// the path's compact one-line form, or `closed` when the connection is gone. `Copy` and cheap to
/// construct, so it can be built on the message hot path; the `Debug` formatting only runs if the
/// log event is actually enabled (no allocation or work when the level is filtered out).
#[derive(Clone, Copy)]
pub struct NexthopFmt(pub Option<ConnectionPath>);

impl fmt::Debug for NexthopFmt {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.0 {
            Some(path) => fmt::Debug::fmt(path, f),
            None => f.write_str("closed"),
        }
    }
}

/// The most bytes of a peer's message that one log line carries.
pub const LOGGED_VALUE_MAX_BYTES: usize = 1024;

/// Logging wrapper that renders at most [`LOGGED_VALUE_MAX_BYTES`] of a value's `Debug` form.
pub struct CappedDebug<'a, T: ?Sized>(pub &'a T);

impl<T: fmt::Debug + ?Sized> fmt::Debug for CappedDebug<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut out = CappedWriter { text: String::new(), cut: false };
        // the writer fails past the cap, which stops formatting the rest of the value
        let _ = fmt::write(&mut out, format_args!("{:?}", self.0));
        f.write_str(&out.text)?;
        if out.cut {
            f.write_str("...")?;
        }
        Ok(())
    }
}

/// Keeps the first [`LOGGED_VALUE_MAX_BYTES`] written to it and fails after them.
struct CappedWriter {
    text: String,
    cut: bool,
}

impl fmt::Write for CappedWriter {
    fn write_str(&mut self, s: &str) -> fmt::Result {
        let room = LOGGED_VALUE_MAX_BYTES - self.text.len();
        if s.len() <= room {
            self.text.push_str(s);
            return Ok(());
        }
        let mut end = room;
        while !s.is_char_boundary(end) {
            end -= 1;
        }
        self.text.push_str(&s[..end]);
        self.cut = true;
        Err(fmt::Error)
    }
}

/// The transport (L4) protocol of a connection endpoint, read from the multiaddr's typed protocols
/// (QUIC runs over UDP but is kept distinct from raw UDP).
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Transport {
    /// QUIC (over UDP).
    Quic,
    /// Raw UDP (no QUIC negotiated).
    Udp,
    /// TCP.
    Tcp,
    /// WebSocket.
    Ws,
    /// No transport recognized in the address.
    Other,
}

impl Transport {
    fn as_str(&self) -> &'static str {
        match self {
            Self::Quic => "quic-v1",
            Self::Udp => "udp",
            Self::Tcp => "tcp",
            Self::Ws => "ws",
            Self::Other => "?",
        }
    }
}

impl fmt::Debug for Transport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A connection's transport endpoint: `ip:port` plus the transport protocol.
///
/// `SocketAddr` carries ip + port (and formats IPv6 with brackets); [`Transport`] carries the L4
/// protocol, which `SocketAddr` alone cannot distinguish. `Copy`, so [`ConnectionPath`] stays
/// `Copy`. Renders compactly as `127.0.0.1:4001/quic-v1`.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Endpoint {
    /// The `ip:port`.
    pub addr: SocketAddr,
    /// The transport protocol.
    pub transport: Transport,
}

impl Endpoint {
    /// Extract the transport endpoint from a multiaddr by reading its typed protocols up to the
    /// overlay (`/p2p`, `/p2p-circuit`) layer. Not string parsing -- `Multiaddr::iter` yields the
    /// `Protocol` enum, which is how libp2p models the transport the socket was opened with.
    /// Returns `None` if the address names no ip+port transport (e.g. a bare `/p2p/<peer>`).
    pub fn from_multiaddr(addr: &Multiaddr) -> Option<Self> {
        let mut ip = None;
        let mut port = None;
        let mut transport = Transport::Other;
        for proto in addr.iter() {
            match proto {
                Protocol::Ip4(a) => ip = Some(IpAddr::V4(a)),
                Protocol::Ip6(a) => ip = Some(IpAddr::V6(a)),
                Protocol::Udp(p) => {
                    port = Some(p);
                    transport = Transport::Udp;
                }
                Protocol::Tcp(p) => {
                    port = Some(p);
                    transport = Transport::Tcp;
                }
                Protocol::QuicV1 | Protocol::Quic => transport = Transport::Quic,
                Protocol::Ws(_) | Protocol::Wss(_) => transport = Transport::Ws,
                // stop at the overlay layer: /p2p and /p2p-circuit carry peer ids, not transport
                Protocol::P2p(_) | Protocol::P2pCircuit => break,
                _ => {}
            }
        }
        Some(Self { addr: SocketAddr::new(ip?, port?), transport })
    }
}

impl fmt::Debug for Endpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.addr, self.transport.as_str())
    }
}

/// Helper trait to cast lib-specific results into RPC messages.
pub trait IntoResponse<M> {
    /// Convert a [Result] into a [RLMessage] type.
    fn into_response(self) -> M;
}

impl<M, E> IntoResponse<M> for Result<M, E>
where
    M: RLMessage + IntoRpcError<E>,
{
    fn into_response(self) -> M {
        self.unwrap_or_else(|e| M::into_error(e))
    }
}

/// Convenience trait for casting lib-specific error types to RPC application-layer error messages.
pub trait IntoRpcError<E> {
    /// Convert application-layer error into message.
    fn into_error(error: E) -> Self;
}

/// The topic for NVVs to subscribe to for published worker batches.
pub const WORKER_BATCH_TOPIC: &str = "rayls_batches";
/// The topic for NVVs to subscribe to for published primary certificates.
pub const PRIMARY_CERT_TOPIC: &str = "rayls_certificates";
/// The topic for NVVs to subscribe to for published consensus chain.
pub const CONSENSUS_HEADER_TOPIC: &str = "rayls_consensus_headers";

/// Events created from network activity.
#[derive(Debug)]
pub enum NetworkEvent<Req, Res> {
    /// Direct request from peer.
    Request {
        /// The peer that made the request.
        peer: BlsPublicKey,
        /// The network request type.
        request: Req,
        /// The network response channel.
        channel: ResponseChannel<Res>,
        /// The oneshot channel if the request gets cancelled at the network level.
        cancel: oneshot::Receiver<()>,
        /// The permits taken for a request with an admission class, to keep until its work ends.
        permits: Option<RequestPermits>,
    },
    /// Gossip message received and propagation source.
    Gossip(GossipMessage, BlsPublicKey),
    /// Send an error back the requester.
    Error(String, ResponseChannel<Res>),
}

/// Commands for the swarm.
#[derive(Debug)]
pub enum NetworkCommand<Req, Res>
where
    Req: RLMessage,
    Res: RLMessage,
{
    /// Update the list of authorized publishers.
    ///
    /// This list is used to verify messages came from an authorized source.
    /// Only valid for Subscriber implementations.
    UpdateAuthorizedPublishers {
        /// The unique set of authorized peers by topic.
        authorities: HashMap<String, Option<HashSet<BlsPublicKey>>>,
        /// The acknowledgement that the set was updated.
        reply: oneshot::Sender<NetworkResult<()>>,
    },
    /// Start listening on the provided multiaddr.
    ///
    /// Return the result to caller.
    StartListening {
        /// The [Multiaddr] for the swarm to connect.
        multiaddr: Multiaddr,
        /// Oneshot channel for reply.
        reply: oneshot::Sender<Result<ListenerId, TransportError<std::io::Error>>>,
    },
    /// Listeners
    GetListener {
        /// The reply to caller.
        reply: oneshot::Sender<Vec<Multiaddr>>,
    },
    /// Add explicit peer and then dial it.
    ///
    /// This adds to the swarm's peers and the gossipsub's peers.
    AddTrustedPeerAndDial {
        /// The Bls public key for this record.
        bls_pubkey: BlsPublicKey,
        /// The peer's id.
        network_pubkey: NetworkPublicKey,
        /// The peer's address.
        addr: Multiaddr,
        /// Reply for connection outcome.
        reply: oneshot::Sender<NetworkResult<()>>,
    },
    /// Add explicit peer to internal bls to peer cache.
    AddExplicitPeer {
        /// The Bls public key for this record.
        bls_pubkey: BlsPublicKey,
        /// The peer's id.
        network_pubkey: NetworkPublicKey,
        /// The peer's address.
        addr: Multiaddr,
        /// Reply for connection outcome.
        reply: oneshot::Sender<NetworkResult<()>>,
    },
    /// Add explicit peers to internal bls to peer cache.
    /// Don't overwrite existing records.
    AddBootstrapPeers {
        /// The Bls public key for t.
        peers: BTreeMap<BlsPublicKey, P2pNode>,
        /// Reply for connection outcome.
        reply: oneshot::Sender<NetworkResult<()>>,
    },
    /// Register relays discovered from `/dnsaddr` resolution as protected.
    ///
    /// Sent by an off-loop discovery task (see `AddBootstrapPeers`) so the blocking DNS lookup
    /// never runs on the swarm event loop -- blocking the loop stops the swarm from servicing
    /// relayed (yamux-over-circuit) connections, which have no transport-level keep-alive and get
    /// reset by peers. Registration itself is cheap and runs on the loop. Fire-and-forget.
    RegisterRelays {
        /// Circuit multiaddrs whose `/p2p/<relay>` peer ids should be registered as relays
        /// (prune-exempt, kept out of kad; penalties still apply).
        circuits: Vec<Multiaddr>,
    },
    /// Dial a peer to establish a connection.
    Dial {
        /// The peer's id.
        peer_id: PeerId,
        /// The peer's address.
        peer_addr: Multiaddr,
        /// Oneshot for reply
        reply: oneshot::Sender<NetworkResult<()>>,
    },
    /// Dial a peer by bls key to establish a connection.
    DialBls {
        /// The peer's bls public key.
        bls_key: BlsPublicKey,
        /// Oneshot for reply
        reply: oneshot::Sender<NetworkResult<()>>,
    },
    /// Dial a peer with a set of already-resolved addresses.
    ///
    /// Used by `DialBls` after resolving a committee peer's `/dnsaddr` to concrete
    /// `/p2p-circuit` addresses off the swarm loop. The dialed address MUST be the concrete
    /// circuit (not `/dnsaddr`): the relay client behaviour selects its connection handler by
    /// multiaddr shape (`is_relayed`), so it has to see the `/p2p-circuit` to treat the
    /// connection as relayed rather than as a direct link to a relay.
    DialResolved {
        /// The peer's id.
        peer_id: PeerId,
        /// Concrete addresses to dial (e.g. circuits via each advertised relay).
        addrs: Vec<Multiaddr>,
        /// Oneshot for reply
        reply: oneshot::Sender<NetworkResult<()>>,
    },
    /// Return an owned copy of this node's [PeerId].
    LocalPeerId {
        /// Reply to caller.
        reply: oneshot::Sender<PeerId>,
    },
    /// Send a request to a peer.
    ///
    /// The caller is responsible for decoding message bytes and reporting peers who return bad
    /// data. Peers that send messages that fail to decode must receive an application score
    /// penalty.
    SendRequest {
        /// The destination peer.
        peer: BlsPublicKey,
        /// The request to send.
        request: Req,
        /// Channel for forwarding any responses.
        reply: oneshot::Sender<NetworkResult<Res>>,
    },
    /// Send a request to a peer by PeerId.
    ///
    /// The caller is responsible for decoding message bytes and reporting peers who return bad
    /// data. Peers that send messages that fail to decode must receive an application score
    /// penalty.
    SendRequestDirect {
        /// The destination peer.
        peer: PeerId,
        /// The request to send.
        request: Req,
        /// Channel for forwarding any responses.
        reply: oneshot::Sender<NetworkResult<Res>>,
    },
    /// Send a request to any connected peer.
    ///
    /// The caller is responsible for decoding message bytes and reporting peers who return bad
    /// data. Peers that send messages that fail to decode must receive an application score
    /// penalty.
    SendRequestAny {
        /// The request to send.
        request: Req,
        /// Channel for forwarding any responses.
        reply: oneshot::Sender<NetworkResult<Res>>,
    },
    /// Send response to a peer's request.
    SendResponse {
        /// The encoded message data.
        response: Res,
        /// The libp2p response channel.
        channel: ResponseChannel<Res>,
        /// Oneshot channel for returning result.
        reply: oneshot::Sender<Result<(), Res>>,
    },
    /// Subscribe to a topic.
    Subscribe {
        /// The topic to subscribe to.
        topic: String,
        /// Authorized publishers.
        publishers: Option<HashSet<BlsPublicKey>>,
        /// The reply to caller.
        reply: oneshot::Sender<Result<bool, SubscriptionError>>,
    },
    /// Unsubscribe from a topic.
    Unsubscribe {
        /// The topic to unsubscribe from.
        topic: String,
        /// The reply to caller: whether this node was subscribed.
        reply: oneshot::Sender<bool>,
    },
    /// Publish a message to topic subscribers.
    Publish {
        /// The topic to publish the message on.
        topic: String,
        /// The encoded message to publish.
        msg: Vec<u8>,
        /// The reply to caller.
        reply: oneshot::Sender<Result<MessageId, PublishError>>,
    },
    /// Map of all known peers and their associated subscribed topics.
    AllPeers {
        /// Reply to caller.
        reply: oneshot::Sender<HashMap<PeerId, Vec<TopicHash>>>,
    },
    /// Collection of this node's connected peers.
    ConnectedPeerIds {
        /// Reply to caller.
        reply: oneshot::Sender<Vec<PeerId>>,
    },
    /// Collection of this node's connected peers.
    ConnectedPeers {
        /// Reply to caller.
        reply: oneshot::Sender<Vec<BlsPublicKey>>,
    },
    /// Collection of all mesh peers by a certain topic hash.
    MeshPeers {
        /// The topic to filter peers.
        topic: String,
        /// Reply to caller.
        reply: oneshot::Sender<Vec<PeerId>>,
    },
    /// The peer's score, if it exists.
    PeerScore {
        /// The peer's id.
        peer_id: PeerId,
        /// Reply to caller.
        reply: oneshot::Sender<Option<f64>>,
    },
    /// Report penalty for peer.
    ReportPenalty {
        /// The peer's id.
        peer: BlsPublicKey,
        /// The penalty to apply to the peer.
        penalty: Penalty,
    },
    /// Return the number of pending outbound requests.
    PendingRequestCount {
        /// Reply to caller.
        reply: oneshot::Sender<usize>,
    },
    /// Disconnect a peer by [PeerId]. The oneshot returns a result if the peer
    /// was connected or not.
    DisconnectPeer {
        /// The peer's id.
        peer_id: PeerId,
        /// Reply to caller.
        reply: oneshot::Sender<Result<(), ()>>,
    },
    /// Retrieve peers from peer manager to share with a requesting peer.
    PeersForExchange {
        /// The reply to caller.
        reply: oneshot::Sender<PeerExchangeMap>,
    },
    /// Start a new epoch.
    NewEpoch {
        /// The epoch committee.
        committee: HashSet<BlsPublicKey>,
        /// The previous epoch's committee, whose members may still be finishing it.
        previous: HashSet<BlsPublicKey>,
        /// Every registered validator (committee, lookahead, and each staked key the registry
        /// knows). Node records are kept in the kad store for these keys only.
        registered: HashSet<BlsPublicKey>,
    },
    /// Find authorities for a future committee by bls key and return to sender.
    FindAuthorities {
        /// The collection of bls public keys associated with authorities to find.
        bls_keys: Vec<BlsPublicKey>,
    },
}

/// Network handle.
///
/// The type that sends commands to the running network (swarm) task.
#[derive(Clone, Debug)]
pub struct NetworkHandle<Req, Res>
where
    Req: RLMessage,
    Res: RLMessage,
{
    /// Sending channel to the network to process commands.
    sender: mpsc::Sender<NetworkCommand<Req, Res>>,
}

impl<Req, Res> NetworkHandle<Req, Res>
where
    Req: RLMessage,
    Res: RLMessage,
{
    /// Create a new instance of Self.
    pub fn new(sender: mpsc::Sender<NetworkCommand<Req, Res>>) -> Self {
        Self { sender }
    }

    /// Create a handle to no where for test setup.
    pub fn new_for_test() -> Self {
        let (sender, _) = mpsc::channel(100);
        Self { sender }
    }

    /// Update the list of authorized publishers.
    pub async fn update_authorized_publishers(
        &self,
        authorities: HashMap<String, Option<HashSet<BlsPublicKey>>>,
    ) -> NetworkResult<()> {
        let (reply, ack) = oneshot::channel();
        self.sender.send(NetworkCommand::UpdateAuthorizedPublishers { authorities, reply }).await?;
        ack.await?
    }

    /// Start swarm listening on the given address. Returns an error if the address is not
    /// supported.
    ///
    /// Return swarm error to caller.
    pub async fn start_listening(&self, multiaddr: Multiaddr) -> NetworkResult<ListenerId> {
        let (reply, ack) = oneshot::channel();
        self.sender.send(NetworkCommand::StartListening { multiaddr, reply }).await?;
        let res = ack.await?;
        res.map_err(Into::into)
    }

    /// Request listeners from the swarm.
    pub async fn listeners(&self) -> NetworkResult<Vec<Multiaddr>> {
        let (reply, listeners) = oneshot::channel();
        self.sender.send(NetworkCommand::GetListener { reply }).await?;
        listeners.await.map_err(Into::into)
    }

    /// Add explicit "trusted" peer.
    ///
    /// These peers are considered "trusted" and do not receive penalties.
    /// This does not unban ips and should only be called during initialization.
    pub async fn add_trusted_peer_and_dial(
        &self,
        bls_pubkey: BlsPublicKey,
        network_pubkey: NetworkPublicKey,
        addr: Multiaddr,
    ) -> NetworkResult<()> {
        let (reply, rx) = oneshot::channel();
        self.sender
            .send(NetworkCommand::AddTrustedPeerAndDial { bls_pubkey, network_pubkey, addr, reply })
            .await?;
        rx.await?
    }

    /// Add explicit peer.
    pub async fn add_explicit_peer(
        &self,
        bls_pubkey: BlsPublicKey,
        network_pubkey: NetworkPublicKey,
        addr: Multiaddr,
    ) -> NetworkResult<()> {
        let (reply, rx) = oneshot::channel();
        self.sender
            .send(NetworkCommand::AddExplicitPeer { bls_pubkey, network_pubkey, addr, reply })
            .await?;
        rx.await?
    }

    /// Add explicit bootstrap peers.
    pub async fn add_bootstrap_peers(
        &self,
        peers: BTreeMap<BlsPublicKey, P2pNode>,
    ) -> NetworkResult<()> {
        let (reply, rx) = oneshot::channel();
        self.sender.send(NetworkCommand::AddBootstrapPeers { peers, reply }).await?;
        rx.await?
    }

    /// Dial a peer by Bls public key.
    ///
    /// Return swarm error to caller.
    pub async fn dial_by_bls(&self, bls_key: BlsPublicKey) -> NetworkResult<()> {
        let (reply, ack) = oneshot::channel();
        self.sender.send(NetworkCommand::DialBls { bls_key, reply }).await?;
        ack.await?
    }

    /// Subscribe to a topic with valid publishers.
    ///
    /// Return swarm error to caller.
    pub async fn subscribe_with_publishers(
        &self,
        topic: String,
        publishers: HashSet<BlsPublicKey>,
    ) -> NetworkResult<bool> {
        self.subscribe_inner(topic, Some(publishers)).await
    }

    /// Subscribe to a topic, any publisher valid.
    ///
    /// Return swarm error to caller.
    pub async fn subscribe(&self, topic: String) -> NetworkResult<bool> {
        self.subscribe_inner(topic, None).await
    }

    async fn subscribe_inner(
        &self,
        topic: String,
        publishers: Option<HashSet<BlsPublicKey>>,
    ) -> NetworkResult<bool> {
        let has_publishers = publishers.is_some();
        let (reply, already_subscribed) = oneshot::channel();
        self.sender.send(NetworkCommand::Subscribe { topic, publishers, reply }).await?;
        let res = already_subscribed.await?;
        debug!(target: "network", already_subscribed=?res, with_publishers=has_publishers, "Subscribe");
        res.map_err(Into::into)
    }

    /// Unsubscribe from a topic and forget its publisher list. Peers stop sending this node the
    /// topic's messages, and any that still arrive are dropped without being validated or
    /// forwarded.
    ///
    /// Returns whether this node was subscribed.
    pub async fn unsubscribe(&self, topic: String) -> NetworkResult<bool> {
        let (reply, was_subscribed) = oneshot::channel();
        self.sender.send(NetworkCommand::Unsubscribe { topic, reply }).await?;
        Ok(was_subscribed.await?)
    }

    /// Publish a message on a certain topic.
    pub async fn publish(&self, topic: String, msg: Vec<u8>) -> NetworkResult<MessageId> {
        let (reply, published) = oneshot::channel();
        self.sender.send(NetworkCommand::Publish { topic, msg, reply }).await?;
        published.await?.map_err(Into::into)
    }

    /// Retrieve a collection of connected peers.
    pub async fn connected_peer_count(&self) -> NetworkResult<usize> {
        let (reply, peers) = oneshot::channel();
        self.sender.send(NetworkCommand::ConnectedPeerIds { reply }).await?;
        Ok(peers.await?.len())
    }

    /// Retrieve a collection of connected peers.
    pub async fn connected_peers(&self) -> NetworkResult<Vec<BlsPublicKey>> {
        let (reply, peers) = oneshot::channel();
        self.sender.send(NetworkCommand::ConnectedPeers { reply }).await?;
        peers.await.map_err(Into::into)
    }

    /// Send a request to a peer.
    ///
    /// Returns a handle for the caller to await the peer's response.
    pub async fn send_request(
        &self,
        request: Req,
        peer: BlsPublicKey,
    ) -> NetworkResult<oneshot::Receiver<NetworkResult<Res>>> {
        let (reply, to_caller) = oneshot::channel();
        self.sender.send(NetworkCommand::SendRequest { peer, request, reply }).await?;
        Ok(to_caller)
    }

    /// Send a request to a peer- any peer will do.
    ///
    /// Returns a handle for the caller to await the peer's response.
    pub async fn send_request_any(
        &self,
        request: Req,
    ) -> NetworkResult<oneshot::Receiver<NetworkResult<Res>>> {
        let (reply, to_caller) = oneshot::channel();
        self.sender.send(NetworkCommand::SendRequestAny { request, reply }).await?;
        Ok(to_caller)
    }

    /// Respond to a peer's request.
    pub async fn send_response(
        &self,
        response: Res,
        channel: ResponseChannel<Res>,
    ) -> NetworkResult<()> {
        let (reply, res) = oneshot::channel();
        self.sender.send(NetworkCommand::SendResponse { response, channel, reply }).await?;
        res.await?.map_err(|_| NetworkError::SendResponse)
    }

    /// Return the number of pending requests.
    ///
    /// Mostly helpful for testing, but could be useful for managing outbound requests.
    pub async fn get_pending_request_count(&self) -> NetworkResult<usize> {
        let (reply, count) = oneshot::channel();
        self.sender.send(NetworkCommand::PendingRequestCount { reply }).await?;
        count.await.map_err(Into::into)
    }

    /// Disconnect from the peer.
    ///
    /// This method closes all connections to the peer without waiting for handlers
    /// to complete.
    pub(crate) async fn disconnect_peer(&self, peer_id: PeerId) -> NetworkResult<()> {
        let (reply, res) = oneshot::channel();
        self.sender.send(NetworkCommand::DisconnectPeer { peer_id, reply }).await?;
        res.await?.map_err(|_| NetworkError::DisconnectPeer)
    }

    /// Report a penalty to the peer manager.
    pub async fn report_penalty(&self, peer: BlsPublicKey, penalty: Penalty) {
        let _ = self.sender.send(NetworkCommand::ReportPenalty { peer, penalty }).await;
    }

    /// Create a [PeerExchangeMap] for exchanging peers.
    pub async fn peers_for_exchange(&self) -> NetworkResult<PeerExchangeMap> {
        let (reply, res) = oneshot::channel();
        self.sender.send(NetworkCommand::PeersForExchange { reply }).await?;
        res.await.map_err(Into::into)
    }

    /// Start a new epoch: the committee is protected from bans, and node records are admitted
    /// to the kad store for the registered validators only.
    pub async fn new_epoch(
        &self,
        committee: HashSet<BlsPublicKey>,
        previous: HashSet<BlsPublicKey>,
        registered: HashSet<BlsPublicKey>,
    ) -> NetworkResult<()> {
        self.sender.send(NetworkCommand::NewEpoch { committee, previous, registered }).await?;
        Ok(())
    }

    /// Return network information for authorities by bls pubkey on kad.
    pub async fn find_authorities(&self, bls_keys: Vec<BlsPublicKey>) -> NetworkResult<()> {
        self.sender.send(NetworkCommand::FindAuthorities { bls_keys }).await?;
        Ok(())
    }

    /// Map of all known peers and their associated subscribed topics.
    pub async fn all_peers(&self) -> NetworkResult<HashMap<PeerId, Vec<TopicHash>>> {
        let (reply, all_peers) = oneshot::channel();
        self.sender.send(NetworkCommand::AllPeers { reply }).await?;
        all_peers.await.map_err(Into::into)
    }

    /// Collection of all mesh peers by a certain topic hash.
    pub async fn mesh_peers(&self, topic: String) -> NetworkResult<Vec<PeerId>> {
        let (reply, mesh_peers) = oneshot::channel();
        self.sender.send(NetworkCommand::MeshPeers { topic, reply }).await?;
        mesh_peers.await.map_err(Into::into)
    }
}

/// List of addresses for a node, signature will be the nodes BLS signature
/// over the addresses to verify they are from the node in question.
/// Used to publish this to kademlia.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct NodeRecord {
    /// The network information contained within the record.
    pub info: NetworkInfo,
    /// Signature of the info field with the node's BLS key.
    /// This is part of a kademlia record keyed on a BLS public key
    /// that can be used for verifiction.  Intended to stop malicious
    /// nodes from poisoning the routing table.
    pub signature: BlsSignature,
}

impl NodeRecord {
    /// Helper method to build a signed node record.
    pub fn build<F>(pubkey: NetworkPublicKey, multiaddr: Multiaddr, signer: F) -> NodeRecord
    where
        F: FnOnce(&[u8]) -> BlsSignature,
    {
        let info = NetworkInfo { pubkey, multiaddrs: vec![multiaddr], timestamp: now() };
        let data = encode(&info);
        let signature = signer(&data);
        Self { info, signature }
    }

    /// Verify if a signature matches the record.
    pub fn verify(&self, pubkey: &BlsPublicKey) -> Result<(), String> {
        let data = encode(&self.info);
        if self.signature.verify_raw(&data, pubkey) {
            Ok(())
        } else {
            Err("Invalid signature for NodeRecord".to_string())
        }
    }

    /// Return a reference to the record's [NetworkInfo].
    pub fn info(&self) -> &NetworkInfo {
        &self.info
    }
}

/// The network information needed for consensus.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct NetworkInfo {
    /// The node's [NetworkPublicKey].
    pub pubkey: NetworkPublicKey,
    /// Network address for node.
    pub multiaddrs: Vec<Multiaddr>,
    /// The timestamps when this was published.
    /// Useful for nodes to compare latest records.
    pub timestamp: TimestampSec,
}

/// Outbound kad query from this node.
#[derive(Debug)]
pub struct KadQuery {
    /// The [BlsPublicKey] for the requested authority record.
    pub request: BlsPublicKey,
    /// The best result so far.
    pub result: Option<NodeRecord>,
}

impl From<BlsPublicKey> for KadQuery {
    fn from(request: BlsPublicKey) -> Self {
        Self { request, result: None }
    }
}

/// Helper macro for sending oneshot replies and logging errors.
///
/// The arguments are:
/// 1) oneshot::Sender
/// 2) value to send through oneshot channel
/// 3) string error message
/// 4) `key = value` for additional logging (Optional)
#[macro_export]
macro_rules! send_or_log_error {
    // basic case: Takes a result expression and an error message string
    ($reply:expr, $result:expr, $error_msg:expr) => {
        if let Err(e) = $reply.send($result) {
            error!(target: "network", ?e, $error_msg);
        }
    };

    // optional case that allows specifying additional error context
    ($reply:expr, $result:expr, $error_msg:expr, $($field:ident = $value:expr),+ $(,)?) => {
        if let Err(e) = $reply.send($result) {
            error!(target: "network", ?e, $($field = ?$value,)+ $error_msg);
        }
    };
}

/// Some PeerId specific code only used for in-crate testing.
#[cfg(test)]
impl<Req, Res> NetworkHandle<Req, Res>
where
    Req: RLMessage,
    Res: RLMessage,
{
    /// Dial a peer.
    ///
    /// Return swarm error to caller.
    pub(crate) async fn dial(&self, peer_id: PeerId, peer_addr: Multiaddr) -> NetworkResult<()> {
        let (reply, ack) = oneshot::channel();
        self.sender.send(NetworkCommand::Dial { peer_id, peer_addr, reply }).await?;
        ack.await?
    }

    /// Retrieve a specific peer's score, if it exists.
    pub(crate) async fn peer_score(&self, peer_id: PeerId) -> NetworkResult<Option<f64>> {
        let (reply, score) = oneshot::channel();
        self.sender.send(NetworkCommand::PeerScore { peer_id, reply }).await?;
        score.await.map_err(Into::into)
    }

    /// Get local peer id.
    pub(crate) async fn local_peer_id(&self) -> NetworkResult<PeerId> {
        let (reply, peer_id) = oneshot::channel();
        self.sender.send(NetworkCommand::LocalPeerId { reply }).await?;
        peer_id.await.map_err(Into::into)
    }

    /// Retrieve a collection of connected peers.
    pub(crate) async fn connected_peer_ids(&self) -> NetworkResult<Vec<PeerId>> {
        let (reply, peers) = oneshot::channel();
        self.sender.send(NetworkCommand::ConnectedPeerIds { reply }).await?;
        peers.await.map_err(Into::into)
    }

    /// Send a request to a peer by peer id.
    ///
    /// Returns a handle for the caller to await the peer's response.
    /// For internal network use.
    pub(crate) async fn send_request_direct(
        &self,
        request: Req,
        peer: PeerId,
    ) -> NetworkResult<oneshot::Receiver<NetworkResult<Res>>> {
        let (reply, to_caller) = oneshot::channel();
        self.sender.send(NetworkCommand::SendRequestDirect { peer, request, reply }).await?;
        Ok(to_caller)
    }
}
