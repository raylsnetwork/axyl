//! Gossipsub must forget an IWANT promise that is never answered.
//!
//! A peer that advertises a message id (IHAVE) gets an IWANT, and the node records a promise
//! that the peer will deliver the message within `iwant_followup_time` (3 s). gossipsub skips
//! the IWANT for any id that already has a promise, so once a promise has expired and been
//! removed, a new IHAVE for the same id is answered with an IWANT again. gossipsub removes an
//! expired promise only while peer scoring is enabled (see `neutral_peer_score`); without it,
//! every unanswered id stays in memory for the node's lifetime and is never asked for again.
//!
//! The test peer speaks raw `/meshsub/1.1.0`: a stock gossipsub behaviour only advertises
//! messages it holds and answers every IWANT, so it cannot leave a promise unanswered.

use super::*;
use crate::{
    common::{TestPrimaryRequest, TestPrimaryResponse},
    kad::KadStoreType,
};
use futures::{AsyncReadExt as _, AsyncWriteExt as _, StreamExt as _};
use libp2p::{
    core::{transport::PortUse, upgrade::ReadyUpgrade, Endpoint},
    identity::Keypair,
    swarm::{
        handler::{ConnectionEvent, FullyNegotiatedInbound, FullyNegotiatedOutbound},
        ConnectionDenied, ConnectionHandler, ConnectionHandlerEvent, ConnectionId, FromSwarm,
        NetworkBehaviour, SubstreamProtocol, SwarmEvent, THandler, THandlerInEvent,
        THandlerOutEvent, ToSwarm,
    },
    Multiaddr, PeerId, Stream, StreamProtocol, SwarmBuilder,
};
use rayls_infrastructure_storage::mem_db::MemDatabase;
use rayls_infrastructure_types::TaskManager;
use rayls_testing_test_utils::CommitteeFixture;
use std::{
    collections::VecDeque,
    convert::Infallible,
    sync::Arc,
    task::{Context, Poll},
    time::{Duration, Instant},
};
use tokio::sync::{mpsc, oneshot};

const TOPIC: &str = "promise-test";
const MESHSUB: StreamProtocol = StreamProtocol::new("/meshsub/1.1.0");
/// The node's gossipsub `max_transmit_size`.
const MAX_FRAME: u64 = 2 * 1024 * 1024;

#[tokio::test]
async fn test_unanswered_iwant_promise_expires() -> eyre::Result<()> {
    let fixture = CommitteeFixture::builder(MemDatabase::default).build();
    let config = fixture.authorities().next().expect("first authority").consensus_config();
    let task_manager = TaskManager::default();
    let metrics = Arc::new(NetworkMetrics::default());
    let (tx, _events) = mpsc::channel(10);
    let network = ConsensusNetwork::<
        TestPrimaryRequest,
        TestPrimaryResponse,
        MemDatabase,
        mpsc::Sender<NetworkEvent<TestPrimaryRequest, TestPrimaryResponse>>,
    >::new(
        config.network_config(),
        tx,
        config.key_config().clone(),
        config.key_config().primary_network_keypair().clone(),
        MemDatabase::default(),
        task_manager.get_spawner(),
        KadStoreType::Primary,
        config.primary_address(),
        metrics.clone(),
        Vec::new(),
    )?;
    let node = network.network_handle();
    tokio::spawn(async move {
        network.run().await.expect("network run failed!");
    });
    node.start_listening(config.primary_address()).await?;
    let node_addr = node.listeners().await?.first().expect("listen addr").clone();
    node.subscribe(TOPIC.into()).await?;

    let mut peer = RawPeer::connect(node_addr).await;
    peer.send(&rpc_subscribe()).await;
    tokio::time::sleep(Duration::from_millis(500)).await;

    let id = b"never-delivered".to_vec();
    peer.send(&rpc_ihave(&id)).await;
    assert!(peer.asked_for(&id, Duration::from_secs(2)).await, "first IHAVE answered with IWANT");
    let promised = Instant::now();

    // Advertise the id again every 500 ms. While the promise is pending the node must not ask
    // again; once it is removed the node must. Removal happens on the first heartbeat after the
    // 3 s follow-up time, and the first heartbeat comes `heartbeat_initial_delay` (5 s) + 1 s
    // after the node starts, so a node this young asks again after about 6 s.
    let asked_again = loop {
        tokio::time::sleep(Duration::from_millis(500)).await;
        peer.send(&rpc_ihave(&id)).await;
        if peer.asked_for(&id, Duration::from_millis(300)).await {
            break promised.elapsed();
        }
        assert!(
            promised.elapsed() < Duration::from_secs(15),
            "an unanswered IWANT promise is never removed: the id is never asked for again"
        );
    };
    assert!(
        asked_again >= Duration::from_secs(3),
        "asked again after {asked_again:?}, before the promise's follow-up time"
    );

    // gossipsub's own score for the peer is exported, and a broken promise leaves it at 0. The
    // gauge refreshes every 2 s in unit tests.
    let score = loop {
        if let Some(score) = gossip_score(&metrics, &peer.id) {
            break score;
        }
        assert!(
            promised.elapsed() < Duration::from_secs(30),
            "no gossip_peer_scores series for the connected peer"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    };
    assert!(score == 0.0, "gossipsub score {score} after a broken promise, must stay 0");

    // once the peer is gone, its series is dropped
    let gone = peer.id;
    peer.close().await;
    let left = Instant::now();
    while gossip_score(&metrics, &gone).is_some() {
        assert!(
            left.elapsed() < Duration::from_secs(15),
            "gossip_peer_scores keeps a series for a disconnected peer"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }

    Ok(())
}

/// The exported `gossip_peer_scores` value for `peer` on the primary swarm, if any.
fn gossip_score(metrics: &NetworkMetrics, peer: &PeerId) -> Option<f64> {
    use prometheus::core::Collector as _;
    let peer = peer.to_string();
    metrics.gossip_peer_scores.collect().iter().flat_map(|family| family.get_metric()).find_map(
        |metric| {
            let label = |name: &str| {
                metric.get_label().iter().find(|l| l.get_name() == name).map(|l| l.get_value())
            };
            (label("peer_id") == Some(peer.as_str()) && label("kad_type") == Some("primary"))
                .then(|| metric.get_gauge().get_value())
        },
    )
}

// --- gossipsub RPC frames, hand-encoded (proto2, see libp2p-gossipsub rpc.proto) ---

fn put_varint(buf: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        buf.push((v as u8) | 0x80);
        v >>= 7;
    }
    buf.push(v as u8);
}

/// A length-delimited field.
fn put_field(buf: &mut Vec<u8>, field: u64, data: &[u8]) {
    put_varint(buf, (field << 3) | 2);
    put_varint(buf, data.len() as u64);
    buf.extend_from_slice(data);
}

/// `RPC { subscriptions: [SubOpts { subscribe: true, topic_id }] }`
fn rpc_subscribe() -> Vec<u8> {
    let mut sub = vec![];
    put_varint(&mut sub, 1 << 3);
    put_varint(&mut sub, 1);
    put_field(&mut sub, 2, TOPIC.as_bytes());
    let mut rpc = vec![];
    put_field(&mut rpc, 1, &sub);
    rpc
}

/// `RPC { control: ControlMessage { ihave: [ControlIHave { topic_id, message_ids: [id] }] } }`
fn rpc_ihave(id: &[u8]) -> Vec<u8> {
    let mut ihave = vec![];
    put_field(&mut ihave, 1, TOPIC.as_bytes());
    put_field(&mut ihave, 2, id);
    let mut control = vec![];
    put_field(&mut control, 1, &ihave);
    let mut rpc = vec![];
    put_field(&mut rpc, 3, &control);
    rpc
}

fn take_varint(buf: &mut &[u8]) -> Option<u64> {
    let mut v = 0;
    for shift in (0..64).step_by(7) {
        let (&byte, rest) = buf.split_first()?;
        *buf = rest;
        v |= u64::from(byte & 0x7f) << shift;
        if byte < 0x80 {
            return Some(v);
        }
    }
    None
}

/// The length-delimited fields of a message; other wire types are skipped.
fn fields(mut buf: &[u8]) -> Vec<(u64, &[u8])> {
    let mut out = vec![];
    while let Some(tag) = take_varint(&mut buf) {
        let skip = match tag & 7 {
            0 => {
                take_varint(&mut buf);
                0
            }
            1 => 8,
            5 => 4,
            2 => {
                let Some(len) = take_varint(&mut buf) else { break };
                let len = (len as usize).min(buf.len());
                out.push((tag >> 3, &buf[..len]));
                len
            }
            _ => break,
        };
        buf = &buf[skip.min(buf.len())..];
    }
    out
}

/// The ids of every `RPC.control.iwant[].message_ids` in a frame.
fn iwant_ids(rpc: &[u8]) -> Vec<Vec<u8>> {
    let mut ids = vec![];
    for (_, control) in fields(rpc).into_iter().filter(|(f, _)| *f == 3) {
        for (_, iwant) in fields(control).into_iter().filter(|(f, _)| *f == 2) {
            ids.extend(
                fields(iwant).into_iter().filter(|(f, _)| *f == 1).map(|(_, id)| id.to_vec()),
            );
        }
    }
    ids
}

// --- raw meshsub peer ---

/// Which side opened a negotiated meshsub stream.
#[derive(Debug)]
enum Side {
    Inbound,
    Outbound,
}

/// Opens one outbound meshsub stream and accepts inbound ones, handing both to the behaviour.
#[derive(Default)]
struct RawHandler {
    requested: bool,
    streams: VecDeque<(Side, Stream)>,
}

impl ConnectionHandler for RawHandler {
    type FromBehaviour = Infallible;
    type ToBehaviour = (Side, Stream);
    type InboundProtocol = ReadyUpgrade<StreamProtocol>;
    type OutboundProtocol = ReadyUpgrade<StreamProtocol>;
    type InboundOpenInfo = ();
    type OutboundOpenInfo = ();

    fn listen_protocol(&self) -> SubstreamProtocol<Self::InboundProtocol, ()> {
        SubstreamProtocol::new(ReadyUpgrade::new(MESHSUB), ())
    }

    fn connection_keep_alive(&self) -> bool {
        true
    }

    fn poll(
        &mut self,
        _: &mut Context<'_>,
    ) -> Poll<ConnectionHandlerEvent<Self::OutboundProtocol, (), Self::ToBehaviour>> {
        if !self.requested {
            self.requested = true;
            return Poll::Ready(ConnectionHandlerEvent::OutboundSubstreamRequest {
                protocol: SubstreamProtocol::new(ReadyUpgrade::new(MESHSUB), ()),
            });
        }
        match self.streams.pop_front() {
            Some(stream) => Poll::Ready(ConnectionHandlerEvent::NotifyBehaviour(stream)),
            None => Poll::Pending,
        }
    }

    fn on_behaviour_event(&mut self, event: Infallible) {
        match event {}
    }

    fn on_connection_event(
        &mut self,
        event: ConnectionEvent<'_, Self::InboundProtocol, Self::OutboundProtocol>,
    ) {
        match event {
            ConnectionEvent::FullyNegotiatedInbound(FullyNegotiatedInbound {
                protocol, ..
            }) => self.streams.push_back((Side::Inbound, protocol)),
            ConnectionEvent::FullyNegotiatedOutbound(FullyNegotiatedOutbound {
                protocol, ..
            }) => self.streams.push_back((Side::Outbound, protocol)),
            _ => {}
        }
    }
}

#[derive(Default)]
struct RawBehaviour {
    streams: VecDeque<(Side, Stream)>,
}

impl NetworkBehaviour for RawBehaviour {
    type ConnectionHandler = RawHandler;
    type ToSwarm = (Side, Stream);

    fn handle_established_inbound_connection(
        &mut self,
        _: ConnectionId,
        _: PeerId,
        _: &Multiaddr,
        _: &Multiaddr,
    ) -> Result<THandler<Self>, ConnectionDenied> {
        Ok(RawHandler::default())
    }

    fn handle_established_outbound_connection(
        &mut self,
        _: ConnectionId,
        _: PeerId,
        _: &Multiaddr,
        _: Endpoint,
        _: PortUse,
    ) -> Result<THandler<Self>, ConnectionDenied> {
        Ok(RawHandler::default())
    }

    fn on_swarm_event(&mut self, _: FromSwarm<'_>) {}

    fn on_connection_handler_event(
        &mut self,
        _: PeerId,
        _: ConnectionId,
        event: THandlerOutEvent<Self>,
    ) {
        self.streams.push_back(event);
    }

    fn poll(&mut self, _: &mut Context<'_>) -> Poll<ToSwarm<Self::ToSwarm, THandlerInEvent<Self>>> {
        match self.streams.pop_front() {
            Some(stream) => Poll::Ready(ToSwarm::GenerateEvent(stream)),
            None => Poll::Pending,
        }
    }
}

/// A peer that writes gossipsub frames by hand and reports the ids the node asks it for.
struct RawPeer {
    /// This peer's id.
    id: PeerId,
    /// The stream this peer opened: frames to the node.
    to_node: Stream,
    /// Ids from every IWANT the node sent.
    iwants: mpsc::UnboundedReceiver<Vec<Vec<u8>>>,
    /// The task driving this peer's swarm.
    swarm_task: tokio::task::JoinHandle<()>,
    /// Asks the swarm task to disconnect and end.
    close: oneshot::Sender<()>,
}

impl RawPeer {
    async fn connect(node: Multiaddr) -> Self {
        let keypair = Keypair::generate_ed25519();
        let id = keypair.public().to_peer_id();
        let mut swarm = SwarmBuilder::with_existing_identity(keypair)
            .with_tokio()
            .with_quic()
            .with_behaviour(|_| RawBehaviour::default())
            .expect("raw behaviour")
            .with_swarm_config(|c| c.with_idle_connection_timeout(Duration::from_secs(60)))
            .build();
        swarm.dial(node).expect("dial node");
        let (to_node_tx, to_node) = oneshot::channel();
        let (iwant_tx, iwants) = mpsc::unbounded_channel();
        let (close, mut close_rx) = oneshot::channel();
        let swarm_task = tokio::spawn(async move {
            let mut to_node_tx = Some(to_node_tx);
            loop {
                let event = tokio::select! {
                    event = swarm.select_next_some() => event,
                    _ = &mut close_rx => {
                        // close the connection so the node sees it go now, not at the QUIC idle
                        // timeout
                        let peers: Vec<PeerId> = swarm.connected_peers().copied().collect();
                        for peer in peers {
                            let _ = swarm.disconnect_peer_id(peer);
                        }
                        while swarm.connected_peers().next().is_some() {
                            swarm.select_next_some().await;
                        }
                        return;
                    }
                };
                let SwarmEvent::Behaviour((side, mut stream)) = event else {
                    continue;
                };
                match side {
                    Side::Outbound => {
                        if let Some(tx) = to_node_tx.take() {
                            let _ = tx.send(stream);
                        }
                    }
                    Side::Inbound => {
                        let tx = iwant_tx.clone();
                        tokio::spawn(async move {
                            while let Some(frame) = read_frame(&mut stream).await {
                                let ids = iwant_ids(&frame);
                                if !ids.is_empty() && tx.send(ids).is_err() {
                                    break;
                                }
                            }
                        });
                    }
                }
            }
        });
        let to_node = tokio::time::timeout(Duration::from_secs(10), to_node)
            .await
            .expect("meshsub stream to the node in time")
            .expect("swarm task alive");
        Self { id, to_node, iwants, swarm_task, close }
    }

    /// Closes the connection to the node and ends the swarm task.
    async fn close(self) {
        let _ = self.close.send(());
        tokio::time::timeout(Duration::from_secs(10), self.swarm_task)
            .await
            .expect("raw peer disconnects in time")
            .expect("raw peer swarm task");
    }

    async fn send(&mut self, rpc: &[u8]) {
        let mut frame = vec![];
        put_varint(&mut frame, rpc.len() as u64);
        frame.extend_from_slice(rpc);
        self.to_node.write_all(&frame).await.expect("write frame");
        self.to_node.flush().await.expect("flush frame");
    }

    /// Whether an IWANT naming `id` arrives within `wait`.
    async fn asked_for(&mut self, id: &[u8], wait: Duration) -> bool {
        let deadline = tokio::time::Instant::now() + wait;
        while let Ok(Some(ids)) = tokio::time::timeout_at(deadline, self.iwants.recv()).await {
            if ids.iter().any(|asked| asked == id) {
                return true;
            }
        }
        false
    }
}

/// One unsigned-varint length-prefixed frame.
async fn read_frame(stream: &mut Stream) -> Option<Vec<u8>> {
    let mut len = 0u64;
    for shift in (0..64).step_by(7) {
        let mut byte = [0u8];
        stream.read_exact(&mut byte).await.ok()?;
        len |= u64::from(byte[0] & 0x7f) << shift;
        if byte[0] < 0x80 {
            break;
        }
    }
    // a frame from the wire must not size an allocation past the node's 2 MiB transmit limit
    if len > MAX_FRAME {
        return None;
    }
    let mut frame = vec![0u8; len as usize];
    stream.read_exact(&mut frame).await.ok()?;
    Some(frame)
}
