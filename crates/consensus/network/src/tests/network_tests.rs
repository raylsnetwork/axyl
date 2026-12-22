//! Tests networking using libp2p between peers.

use super::*;
use crate::{
    admission::{AdmissionClass, ClassValues},
    common::{
        create_multiaddr, TestPrimaryRequest, TestPrimaryResponse, TestWorkerRequest,
        TestWorkerResponse, TEST_HEARTBEAT_INTERVAL,
    },
    consensus::types::GossipAcceptance,
    error::NetworkError,
    kad::KadStoreType,
    types::{NetworkHandle, NetworkInfo},
    NetworkMetrics, Penalty,
};
use assert_matches::assert_matches;
use eyre::eyre;
use futures::StreamExt as _;
use libp2p::{
    core::transport::ListenerId,
    gossipsub::{Message as GossipMessage, PublishError, TopicHash},
    kad::{self, store::RecordStore, ProviderRecord, RecordKey},
    multiaddr::Protocol,
    request_response::{OutboundFailure, ProtocolSupport},
    swarm::SwarmEvent,
    Multiaddr, PeerId, StreamProtocol,
};
use rayls_execution_evm::test_utils::fixture_batch_with_transactions;
use rayls_infrastructure_config::{ConsensusConfig, NetworkConfig, GOSSIP_TOPIC_TXN};
use rayls_infrastructure_storage::mem_db::MemDatabase;
use rayls_infrastructure_types::{encode, now, BlsSigner, Certificate, Header, TaskManager};
use rayls_testing_test_utils::CommitteeFixture;
use std::{num::NonZeroUsize, sync::Arc, time::Duration};
use tokio::{sync::mpsc, time::timeout};
use tracing::debug;

/// Test topic for gossip.
const TEST_TOPIC: &str = "test-topic";

/// Helper function to create peers.
fn create_test_peers<Req: RLMessage, Res: RLMessage>(
    num_peers: NonZeroUsize,
    network_config: Option<NetworkConfig>,
) -> (TestPeer<Req, Res>, Vec<TestPeer<Req, Res>>, TaskManager) {
    let network_config = network_config.unwrap_or_default();

    let all_nodes = CommitteeFixture::builder(MemDatabase::default)
        .committee_size(num_peers)
        .with_network_config(network_config)
        .build();
    let authorities = all_nodes.authorities();
    let task_manager = TaskManager::default();
    let mut peers: Vec<_> = authorities
        .map(|a| {
            let config = a.consensus_config();
            let (tx, network_events) = mpsc::channel(10);
            let network_key = config.key_config().primary_network_keypair().clone();
            let db = MemDatabase::default();
            let metrics = Arc::new(NetworkMetrics::default());
            let network = ConsensusNetwork::<
                Req,
                Res,
                MemDatabase,
                mpsc::Sender<NetworkEvent<Req, Res>>,
            >::new(
                config.network_config(),
                tx,
                config.key_config().clone(),
                network_key,
                db,
                task_manager.get_spawner(),
                KadStoreType::Primary,
                config.primary_address(),
                metrics.clone(),
                Vec::new(),
            )
            .expect("peer1 network created");

            let network_handle = network.network_handle();
            TestPeer {
                config,
                _network_events: network_events,
                network_handle,
                network: Some(network),
            }
        })
        .collect();

    let target = peers.remove(0);

    // return task manager to prevent drop
    (target, peers, task_manager)
}

/// A peer on RL.
struct TestPeer<Req, Res, DB = MemDatabase>
where
    Req: RLMessage,
    Res: RLMessage,
{
    /// Peer's node config.
    config: ConsensusConfig<DB>,
    /// Receiver for network events.
    _network_events: mpsc::Receiver<NetworkEvent<Req, Res>>,
    /// Network handle to send commands.
    network_handle: NetworkHandle<Req, Res>,
    /// The network task.
    #[allow(clippy::type_complexity)]
    network: Option<ConsensusNetwork<Req, Res, MemDatabase, mpsc::Sender<NetworkEvent<Req, Res>>>>,
}
/// A peer on RL.
struct NetworkPeer<Req, Res, DB = MemDatabase>
where
    Req: RLMessage,
    Res: RLMessage,
{
    /// Peer's node config.
    config: ConsensusConfig<DB>,
    /// Receiver for network events.
    network_events: mpsc::Receiver<NetworkEvent<Req, Res>>,
    /// Network handle to send commands.
    network_handle: NetworkHandle<Req, Res>,
    /// The network task.
    network: ConsensusNetwork<Req, Res, MemDatabase, mpsc::Sender<NetworkEvent<Req, Res>>>,
    /// Network metrics shared with the spawned task.
    network_metrics: Arc<NetworkMetrics>,
}

/// The type for holding testing components.
struct TestTypes<Req, Res, DB = MemDatabase>
where
    Req: RLMessage,
    Res: RLMessage,
{
    /// The first authority in the committee.
    peer1: NetworkPeer<Req, Res, DB>,
    /// The second authority in the committee.
    peer2: NetworkPeer<Req, Res, DB>,
    /// The owned task manager to prevent dropping.
    _task_manager: TaskManager,
}

/// Helper function to create an instance of [RequestHandler] for the first authority in the
/// committee.
fn create_test_types<Req, Res>() -> TestTypes<Req, Res>
where
    Req: RLMessage,
    Res: RLMessage,
{
    create_test_types_with_admission(roomy_admission())
}

/// Values for every class the test request types map, with room for any test: a swarm
/// refuses a mapped class it has no values for.
fn roomy_admission() -> Vec<(AdmissionClass, ClassValues)> {
    let roomy = NonZeroUsize::new(64).expect("non-zero");
    let values = ClassValues { jobs_per_peer: roomy, jobs_others: roomy };
    vec![
        (AdmissionClass::MissingCertificates, values),
        (AdmissionClass::MissingCertificateResponses, values),
    ]
}

/// Like [create_test_types], with peer2's swarm admitting `admission` and peer1 roomy values.
fn create_test_types_with_admission<Req, Res>(
    admission: Vec<(AdmissionClass, ClassValues)>,
) -> TestTypes<Req, Res>
where
    Req: RLMessage,
    Res: RLMessage,
{
    // custom network config with short heartbeat interval for peer manager
    let mut network_config = NetworkConfig::default();
    network_config.peer_config_mut().heartbeat_interval = TEST_HEARTBEAT_INTERVAL;
    create_test_types_with_config(admission, network_config)
}

/// Like [create_test_types_with_admission], with both peers built from `network_config`.
fn create_test_types_with_config<Req, Res>(
    admission: Vec<(AdmissionClass, ClassValues)>,
    network_config: NetworkConfig,
) -> TestTypes<Req, Res>
where
    Req: RLMessage,
    Res: RLMessage,
{
    let all_nodes =
        CommitteeFixture::builder(MemDatabase::default).with_network_config(network_config).build();
    let mut authorities = all_nodes.authorities();
    let authority_1 = authorities.next().expect("first authority");
    let authority_2 = authorities.next().expect("second authority");
    let config_1 = authority_1.consensus_config();
    let config_2 = authority_2.consensus_config();
    let (tx1, network_events_1) = mpsc::channel(10);
    let (tx2, network_events_2) = mpsc::channel(10);
    let task_manager = TaskManager::default();
    let metrics_1 = Arc::new(NetworkMetrics::default());
    let metrics_2 = Arc::new(NetworkMetrics::default());

    // peer1
    let network_key_1 = config_1.key_config().primary_network_keypair().clone();
    let peer1_network =
        ConsensusNetwork::<Req, Res, MemDatabase, mpsc::Sender<NetworkEvent<Req, Res>>>::new(
            config_1.network_config(),
            tx1,
            config_1.key_config().clone(),
            network_key_1,
            MemDatabase::default(),
            task_manager.get_spawner(),
            KadStoreType::Primary,
            config_1.primary_address(),
            metrics_1.clone(),
            roomy_admission(),
        )
        .expect("peer1 network created");
    let network_handle_1 = peer1_network.network_handle();
    let peer1 = NetworkPeer {
        config: config_1,
        network_events: network_events_1,
        network_handle: network_handle_1,
        network: peer1_network,
        network_metrics: metrics_1,
    };

    // peer2
    let network_key_2 = config_2.key_config().primary_network_keypair().clone();
    let peer2_network =
        ConsensusNetwork::<Req, Res, MemDatabase, mpsc::Sender<NetworkEvent<Req, Res>>>::new(
            config_2.network_config(),
            tx2,
            config_2.key_config().clone(),
            network_key_2,
            MemDatabase::default(),
            task_manager.get_spawner(),
            KadStoreType::Primary,
            config_2.primary_address(),
            metrics_2.clone(),
            admission,
        )
        .expect("peer2 network created");
    let network_handle_2 = peer2_network.network_handle();
    let peer2 = NetworkPeer {
        config: config_2,
        network_events: network_events_2,
        network_handle: network_handle_2,
        network: peer2_network,
        network_metrics: metrics_2,
    };

    TestTypes { peer1, peer2, _task_manager: task_manager }
}

#[tokio::test]
async fn test_valid_req_restt() -> eyre::Result<()> {
    // start honest peer1 network
    let TestTypes { peer1, peer2, .. } =
        create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let NetworkPeer { config: config_1, network_handle: peer1, network, .. } = peer1;
    tokio::spawn(async move {
        network.run().await.expect("network run failed!");
    });

    // start honest peer2 network
    let NetworkPeer {
        config: config_2,
        network_handle: peer2,
        network_events: mut network_events_2,
        network,
        ..
    } = peer2;
    tokio::spawn(async move {
        network.run().await.expect("network run failed!");
    });

    // start swarm listening on default any address
    peer1.start_listening(config_1.primary_address()).await?;
    peer2.start_listening(config_2.primary_address()).await?;

    let missing_block = fixture_batch_with_transactions(3).seal_slow();
    let digests = vec![missing_block.digest()];
    let batch_req = TestWorkerRequest::MissingBatches(digests);
    let batch_res = TestWorkerResponse::MissingBatches { batches: vec![missing_block] };

    // dial peer2
    peer1
        .add_explicit_peer(
            config_2.key_config().primary_public_key(),
            config_2.primary_networkkey(),
            config_2.primary_address(),
        )
        .await?;
    peer1.dial_by_bls(config_2.key_config().primary_public_key()).await?;

    // Wait a beat for peer2 to recieve peer1 bls key.
    tokio::time::sleep(Duration::from_millis(100)).await;

    // send request and wait for response
    let max_time = Duration::from_secs(5);
    let response_from_peer =
        peer1.send_request(batch_req.clone(), config_2.key_config().primary_public_key()).await?;
    let event =
        timeout(max_time, network_events_2.recv()).await?.expect("first network event received");

    // expect network event
    if let NetworkEvent::Request { request, channel, .. } = event {
        assert_eq!(request, batch_req);

        // send response
        peer2.send_response(batch_res.clone(), channel).await?;
    } else {
        panic!("unexpected network event received");
    }

    // expect response
    let response = timeout(max_time, response_from_peer).await?.expect("outbound id recv")?;
    assert_eq!(response, batch_res);

    Ok(())
}

/// A request of an admitted class takes a slot in the swarm loop, a request over the limit
/// is answered busy there, and the slot comes back when the application drops the permits.
#[tokio::test]
async fn test_admitted_request_is_refused_busy_at_the_swarm() -> eyre::Result<()> {
    let one = NonZeroUsize::MIN;
    let roomy = NonZeroUsize::new(64).expect("non-zero");
    // Peer2 admits one missing-batches job per outside peer, one in total, and has room for
    // the answers.
    let TestTypes { peer1, peer2, .. } = create_test_types_with_admission::<
        TestWorkerRequest,
        TestWorkerResponse,
    >(vec![
        (AdmissionClass::MissingCertificates, ClassValues { jobs_per_peer: one, jobs_others: one }),
        (
            AdmissionClass::MissingCertificateResponses,
            ClassValues { jobs_per_peer: roomy, jobs_others: roomy },
        ),
    ]);
    let NetworkPeer { config: config_1, network_handle: peer1, network, .. } = peer1;
    tokio::spawn(async move {
        network.run().await.expect("network run failed!");
    });
    let NetworkPeer {
        config: config_2,
        network_handle: peer2,
        network_events: mut network_events_2,
        network,
        network_metrics: metrics_2,
    } = peer2;
    tokio::spawn(async move {
        network.run().await.expect("network run failed!");
    });
    peer1.start_listening(config_1.primary_address()).await?;
    peer2.start_listening(config_2.primary_address()).await?;
    peer1
        .add_explicit_peer(
            config_2.key_config().primary_public_key(),
            config_2.primary_networkkey(),
            config_2.primary_address(),
        )
        .await?;
    peer1.dial_by_bls(config_2.key_config().primary_public_key()).await?;
    tokio::time::sleep(Duration::from_millis(100)).await;

    let max_time = Duration::from_secs(5);
    let missing_block = fixture_batch_with_transactions(3).seal_slow();
    let batch_req = TestWorkerRequest::MissingBatches(vec![missing_block.digest()]);
    let batch_res = TestWorkerResponse::MissingBatches { batches: vec![missing_block.clone()] };
    let peer2_bls = config_2.key_config().primary_public_key();

    // The first request is admitted, and reaches the application with its permits.
    let _first = peer1.send_request(batch_req.clone(), peer2_bls).await?;
    let first_event = timeout(max_time, network_events_2.recv()).await?.expect("first event");
    let NetworkEvent::Request { permits: Some(_), .. } = &first_event else {
        panic!("admitted request forwarded without permits: {first_event:?}");
    };

    // While the application holds that request, a second one is refused in the swarm loop. An
    // outside peer has one answer place, taken before its job permit, so the answer class
    // refuses it.
    let second = peer1.send_request(batch_req.clone(), peer2_bls).await?;
    let refused = timeout(max_time, second).await?.expect("outbound id recv")?;
    assert_eq!(refused, TestWorkerResponse::Busy);
    let refusals = |class: &str| {
        metrics_2.request_admission_busy.with_label_values(&[class, "outsider", "primary"]).get()
    };
    assert_eq!(refusals("missing_certificate_responses"), 1, "the refusal was not counted");
    assert_eq!(refusals("missing_certificates"), 0, "refused before taking a job permit");

    // A request of no admitted class is forwarded as it comes, without permits.
    let _new_batch =
        peer1.send_request(TestWorkerRequest::NewBatch(missing_block), peer2_bls).await?;
    let event = timeout(max_time, network_events_2.recv()).await?.expect("new batch event");
    let NetworkEvent::Request { permits: None, .. } = &event else {
        panic!("a request without a class carried permits: {event:?}");
    };

    // Once the application drops the first job, the slot is free again.
    drop(first_event);
    let third = peer1.send_request(batch_req.clone(), peer2_bls).await?;
    let event = timeout(max_time, network_events_2.recv()).await?.expect("third event");
    let NetworkEvent::Request { request, channel, permits: Some(_), .. } = event else {
        panic!("the request after the freed slot was not admitted: {event:?}");
    };
    assert_eq!(request, batch_req);
    peer2.send_response(batch_res.clone(), channel).await?;
    let response = timeout(max_time, third).await?.expect("outbound id recv")?;
    assert_eq!(response, batch_res);

    Ok(())
}

/// The job class still refuses at the swarm when the peer's answer place is free: a job that
/// outlives its channel (the application gave up answering but the scan still runs) keeps the
/// peer's job permit, so the next request is refused by the job class, and the answer place it
/// took on the way is given back.
#[tokio::test]
async fn test_running_job_refuses_busy_with_a_free_answer_place() -> eyre::Result<()> {
    let roomy = NonZeroUsize::new(64).expect("non-zero");
    // Peer2 has room for any number of jobs and answers in total; an outside peer runs one job
    // and holds one answer at a time.
    let TestTypes { peer1, peer2, .. } =
        create_test_types_with_admission::<TestWorkerRequest, TestWorkerResponse>(vec![
            (
                AdmissionClass::MissingCertificates,
                ClassValues { jobs_per_peer: roomy, jobs_others: roomy },
            ),
            (
                AdmissionClass::MissingCertificateResponses,
                ClassValues { jobs_per_peer: roomy, jobs_others: roomy },
            ),
        ]);
    let NetworkPeer { config: config_1, network_handle: peer1, network, .. } = peer1;
    tokio::spawn(async move {
        network.run().await.expect("network run failed!");
    });
    let NetworkPeer {
        config: config_2,
        network_handle: peer2,
        network_events: mut network_events_2,
        network,
        network_metrics: metrics_2,
    } = peer2;
    tokio::spawn(async move {
        network.run().await.expect("network run failed!");
    });
    peer1.start_listening(config_1.primary_address()).await?;
    peer2.start_listening(config_2.primary_address()).await?;
    peer1
        .add_explicit_peer(
            config_2.key_config().primary_public_key(),
            config_2.primary_networkkey(),
            config_2.primary_address(),
        )
        .await?;
    peer1.dial_by_bls(config_2.key_config().primary_public_key()).await?;
    tokio::time::sleep(Duration::from_millis(100)).await;

    let max_time = Duration::from_secs(5);
    let missing_block = fixture_batch_with_transactions(3).seal_slow();
    let batch_req = TestWorkerRequest::MissingBatches(vec![missing_block.digest()]);
    let peer2_bls = config_2.key_config().primary_public_key();
    let refusals = |class: &str| {
        metrics_2.request_admission_busy.with_label_values(&[class, "outsider", "primary"]).get()
    };

    // The first request is admitted. The application drops its channel, which gives the answer
    // place back, but keeps the job permits, as a scan that outlives its request does.
    let _first = peer1.send_request(batch_req.clone(), peer2_bls).await?;
    let event = timeout(max_time, network_events_2.recv()).await?.expect("first event");
    let NetworkEvent::Request { channel, permits: Some(job), .. } = event else {
        panic!("admitted request forwarded without permits: {event:?}");
    };
    drop(channel);

    // The next request finds the answer place free and the job permit taken: the job class
    // refuses it.
    let second = peer1.send_request(batch_req.clone(), peer2_bls).await?;
    let refused = timeout(max_time, second).await?.expect("outbound id recv")?;
    assert_eq!(refused, TestWorkerResponse::Busy);
    assert_eq!(refusals("missing_certificates"), 1, "the job class refused it");
    assert_eq!(refusals("missing_certificate_responses"), 0, "the answer place was free");

    // Once the job ends, the peer is admitted again: the refused request did not keep the
    // answer place it took before the job class refused it.
    drop(job);
    let _third = peer1.send_request(batch_req.clone(), peer2_bls).await?;
    let event = timeout(max_time, network_events_2.recv()).await?.expect("third event");
    let NetworkEvent::Request { request, permits: Some(_), .. } = event else {
        panic!("the request after the ended job was not admitted: {event:?}");
    };
    assert_eq!(request, batch_req);
    assert_eq!(refusals("missing_certificate_responses"), 0, "no answer place was leaked");

    Ok(())
}

/// A peer that already holds its share of connections is refused another one at the swarm, and
/// the refusal is counted under its tier. Two nodes sharing one identity each dial the target
/// once, so the target sees a second inbound connection from the same peer id.
#[tokio::test]
async fn test_inbound_connection_over_the_share_is_counted() -> eyre::Result<()> {
    // Every node allows one connection per ordinary peer.
    let mut network_config = NetworkConfig::default();
    network_config.peer_config_mut().heartbeat_interval = TEST_HEARTBEAT_INTERVAL;
    network_config.peer_config_mut().max_connections_per_peer = NonZeroUsize::MIN;
    let all_nodes =
        CommitteeFixture::builder(MemDatabase::default).with_network_config(network_config).build();
    let mut authorities = all_nodes.authorities();
    let config_1 = authorities.next().expect("first authority").consensus_config();
    let config_2 = authorities.next().expect("second authority").consensus_config();
    let task_manager = TaskManager::default();

    // Builds a node from `config`'s keys, spawns it, and returns its handle and metrics.
    let spawn_node = |config: &ConsensusConfig<MemDatabase>| {
        let (events, events_rx) = mpsc::channel(100);
        let metrics = Arc::new(NetworkMetrics::default());
        let network = ConsensusNetwork::<
            TestWorkerRequest,
            TestWorkerResponse,
            MemDatabase,
            mpsc::Sender<NetworkEvent<TestWorkerRequest, TestWorkerResponse>>,
        >::new(
            config.network_config(),
            events,
            config.key_config().clone(),
            config.key_config().primary_network_keypair().clone(),
            MemDatabase::default(),
            task_manager.get_spawner(),
            KadStoreType::Primary,
            config.primary_address(),
            metrics.clone(),
            roomy_admission(),
        )
        .expect("network created");
        let handle = network.network_handle();
        tokio::spawn(async move {
            network.run().await.expect("network run failed!");
        });
        (handle, metrics, events_rx)
    };
    let (target, target_metrics, _target_events) = spawn_node(&config_2);
    let (first, _, _first_events) = spawn_node(&config_1);
    let (twin, _, _twin_events) = spawn_node(&config_1);
    target.start_listening(config_2.primary_address()).await?;

    let target_bls = config_2.key_config().primary_public_key();
    let refusals = |tier: &str| {
        target_metrics.connections_refused_over_limit.with_label_values(&[tier, "primary"]).get()
    };

    // The first node's connection fills the peer id's share.
    first
        .add_explicit_peer(target_bls, config_2.primary_networkkey(), config_2.primary_address())
        .await?;
    // A heartbeat redial of the added peer can already be in flight, so a dial that finds it
    // dialing is fine: the test waits for the connection either way.
    let _ = first.dial_by_bls(target_bls).await;
    timeout(Duration::from_secs(5), async {
        while first.connected_peer_count().await.expect("connected peers") == 0 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the first node connected");
    assert_eq!(refusals("other"), 0, "the first connection is within the share");

    // The twin dials as the same peer id: the target refuses it and counts the refusal.
    twin.add_explicit_peer(target_bls, config_2.primary_networkkey(), config_2.primary_address())
        .await?;
    let _ = twin.dial_by_bls(target_bls).await;
    timeout(Duration::from_secs(5), async {
        while refusals("other") == 0 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the refusal was not counted");
    assert_eq!(refusals("other"), 1);
    assert_eq!(refusals("important"), 0, "the peer is not important to the target");

    Ok(())
}

/// An admitted request holds its answer-class permits until its answer is written, not only
/// while the work runs: with the job permits dropped and the answer not yet sent, the next
/// request is refused busy, and once the answer is written the peer is admitted again.
#[tokio::test]
async fn test_unwritten_answer_holds_the_peer_share() -> eyre::Result<()> {
    let roomy = NonZeroUsize::new(64).expect("non-zero");
    // Peer2 has room for any number of jobs and answers in total; an outside peer holds one
    // answer at a time.
    let TestTypes { peer1, peer2, .. } =
        create_test_types_with_admission::<TestWorkerRequest, TestWorkerResponse>(vec![
            (
                AdmissionClass::MissingCertificates,
                ClassValues { jobs_per_peer: roomy, jobs_others: roomy },
            ),
            (
                AdmissionClass::MissingCertificateResponses,
                ClassValues { jobs_per_peer: roomy, jobs_others: roomy },
            ),
        ]);
    let NetworkPeer { config: config_1, network_handle: peer1, network, .. } = peer1;
    tokio::spawn(async move {
        network.run().await.expect("network run failed!");
    });
    let NetworkPeer {
        config: config_2,
        network_handle: peer2,
        network_events: mut network_events_2,
        network,
        network_metrics: metrics_2,
    } = peer2;
    tokio::spawn(async move {
        network.run().await.expect("network run failed!");
    });
    peer1.start_listening(config_1.primary_address()).await?;
    peer2.start_listening(config_2.primary_address()).await?;
    peer1
        .add_explicit_peer(
            config_2.key_config().primary_public_key(),
            config_2.primary_networkkey(),
            config_2.primary_address(),
        )
        .await?;
    peer1.dial_by_bls(config_2.key_config().primary_public_key()).await?;
    tokio::time::sleep(Duration::from_millis(100)).await;

    let max_time = Duration::from_secs(5);
    let missing_block = fixture_batch_with_transactions(3).seal_slow();
    let batch_req = TestWorkerRequest::MissingBatches(vec![missing_block.digest()]);
    let batch_res = TestWorkerResponse::MissingBatches { batches: vec![missing_block] };
    let peer2_bls = config_2.key_config().primary_public_key();

    // The first request is admitted. Its work ends (the permits are dropped), but its answer is
    // not written yet.
    let first = peer1.send_request(batch_req.clone(), peer2_bls).await?;
    let event = timeout(max_time, network_events_2.recv()).await?.expect("first event");
    let NetworkEvent::Request { channel, permits: Some(permits), .. } = event else {
        panic!("admitted request forwarded without permits: {event:?}");
    };
    drop(permits);

    // The unwritten answer still holds the peer's share, so the next request is refused.
    let second = peer1.send_request(batch_req.clone(), peer2_bls).await?;
    let refused = timeout(max_time, second).await?.expect("outbound id recv")?;
    assert_eq!(refused, TestWorkerResponse::Busy);
    let refusals = metrics_2
        .request_admission_busy
        .with_label_values(&["missing_certificate_responses", "outsider", "primary"])
        .get();
    assert_eq!(refusals, 1, "the refusal was not counted under its limit");

    // Writing the answer frees the share.
    peer2.send_response(batch_res.clone(), channel).await?;
    let response = timeout(max_time, first).await?.expect("outbound id recv")?;
    assert_eq!(response, batch_res);

    // The place is back before the requester can see the answer: the guard drops when
    // `write_response` returns, and only then does libp2p close the stream, which is what ends
    // the requester's read. So the next request is admitted at once, never refused busy.
    let next = peer1.send_request(batch_req.clone(), peer2_bls).await?;
    let (admitted, channel) = timeout(max_time, async {
        tokio::select! {
            event = network_events_2.recv() => {
                let event = event.expect("network events open");
                let NetworkEvent::Request { request, channel, .. } = event else {
                    panic!("unexpected network event: {event:?}");
                };
                eyre::Ok((request, channel))
            }
            answer = next => panic!("the request after the written answer was refused: {answer:?}"),
        }
    })
    .await??;
    assert_eq!(admitted, batch_req);

    // Answering moves the channel's permits into the answer libp2p writes: none are dropped on
    // the way, so while that answer is held the peer is still refused.
    let (_libp2p_channel, answer) = channel.into_parts(batch_res);
    assert!(answer.guard.is_some(), "the answer carries the channel's permits");
    let next = peer1.send_request(batch_req.clone(), peer2_bls).await?;
    let refused = timeout(max_time, next).await?.expect("outbound id recv")?;
    assert_eq!(refused, TestWorkerResponse::Busy, "the held answer keeps the peer's place");

    // Dropping the answer, as libp2p does when its write ends, gives the place back.
    drop(answer);
    let next = peer1.send_request(batch_req.clone(), peer2_bls).await?;
    let event = timeout(max_time, network_events_2.recv()).await?.expect("next event");
    let NetworkEvent::Request { request, .. } = event else {
        panic!("the request after the dropped answer was not admitted: {event:?}");
    };
    assert_eq!(request, batch_req);
    drop(next);

    Ok(())
}

#[tokio::test]
async fn test_valid_req_res_connection_closed_cleanup() -> eyre::Result<()> {
    // start honest peer1 network
    let TestTypes { peer1, peer2, .. } =
        create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let NetworkPeer { config: config_1, network_handle: peer1, network, .. } = peer1;
    tokio::spawn(async move {
        network.run().await.expect("network run failed!");
    });

    // start honest peer2 network
    let NetworkPeer { config: config_2, network_handle: peer2, network, .. } = peer2;
    let peer2_network_task = tokio::spawn(async move {
        network.run().await.expect("network run failed!");
    });

    // start swarm listening on default any address
    peer1.start_listening(config_1.primary_address()).await?;
    peer2.start_listening(config_2.primary_address()).await?;
    let peer2_id = peer2.local_peer_id().await?;

    let missing_block = fixture_batch_with_transactions(3).seal_slow();
    let digests = vec![missing_block.digest()];
    let batch_req = TestWorkerRequest::MissingBatches(digests);

    // dial peer2
    peer1
        .add_explicit_peer(
            config_2.key_config().primary_public_key(),
            config_2.primary_networkkey(),
            config_2.primary_address(),
        )
        .await?;
    peer1.dial_by_bls(config_2.key_config().primary_public_key()).await?;

    // expect no pending requests yet
    let count = peer1.get_pending_request_count().await?;
    assert_eq!(count, 0);

    // send request and wait for response
    let _reply = peer1.send_request_direct(batch_req.clone(), peer2_id).await?;

    // peer1 has a pending_request now
    let count = peer1.get_pending_request_count().await?;
    assert_eq!(count, 1);

    // another sanity check
    let connected_peers = peer1.connected_peer_ids().await?;
    assert_eq!(connected_peers.len(), 1);

    // simulate crashed peer 2
    peer2_network_task.abort();
    assert!(peer2_network_task.await.unwrap_err().is_cancelled());

    // allow peer1 to process disconnect
    tokio::time::sleep(Duration::from_millis(500)).await;

    // peer1 removes pending requests
    let count = peer1.get_pending_request_count().await?;
    assert_eq!(count, 0);

    Ok(())
}

#[tokio::test]
async fn test_valid_req_res_inbound_failure() -> eyre::Result<()> {
    // start honest peer1 network
    let TestTypes { peer1, peer2, .. } =
        create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let NetworkPeer { config: config_1, network_handle: peer1, network, .. } = peer1;
    let peer1_network_task = tokio::spawn(async move {
        network.run().await.expect("network run failed!");
    });

    // start honest peer2 network
    let NetworkPeer {
        config: config_2,
        network_handle: peer2,
        network_events: mut network_events_2,
        network,
        ..
    } = peer2;
    tokio::spawn(async move {
        network.run().await.expect("network run failed!");
    });

    // start swarm listening on default any address
    peer1.start_listening(config_1.primary_address()).await?;
    peer2.start_listening(config_2.primary_address()).await?;
    let peer2_id = peer2.local_peer_id().await?;

    let missing_block = fixture_batch_with_transactions(3).seal_slow();
    let digests = vec![missing_block.digest()];
    let batch_req = TestWorkerRequest::MissingBatches(digests);

    // dial peer2
    peer1
        .add_explicit_peer(
            config_2.key_config().primary_public_key(),
            config_2.primary_networkkey(),
            config_2.primary_address(),
        )
        .await?;
    peer1.dial_by_bls(config_2.key_config().primary_public_key()).await?;

    // expect no pending requests yet
    let count = peer1.get_pending_request_count().await?;
    assert_eq!(count, 0);

    // send request and wait for response
    let max_time = Duration::from_secs(5);
    let _response = peer1.send_request_direct(batch_req.clone(), peer2_id).await?;

    // peer1 has a pending_request now
    let count = peer1.get_pending_request_count().await?;
    assert_eq!(count, 1);

    // another sanity check
    let connected_peers = peer1.connected_peer_ids().await?;
    assert_eq!(connected_peers.len(), 1);

    // wait for peer2 to receive req
    let event =
        timeout(max_time, network_events_2.recv()).await?.expect("first network event received");

    // expect network event
    if let NetworkEvent::Request { request, cancel, .. } = event {
        assert_eq!(request, batch_req);

        // peer 1 crashes after making request
        peer1_network_task.abort();
        assert!(peer1_network_task.await.unwrap_err().is_cancelled());

        tokio::task::yield_now().await;
        timeout(Duration::from_secs(2), cancel).await?.expect("first network event received");
        assert_matches!((), ());
    } else {
        panic!("unexpected network event received");
    }

    // InboundFailure::Io(Kind(UnexpectedEof))
    Ok(())
}

#[tokio::test]
async fn test_outbound_failure_malicious_request() -> eyre::Result<()> {
    // start malicious peer1 network
    //
    // although these are valid req/res types, they are incorrect for the honest peer's
    // "worker" network
    let TestTypes { peer1, .. } = create_test_types::<TestPrimaryRequest, TestPrimaryResponse>();
    let NetworkPeer { config: config_1, network_handle: malicious_peer, network, .. } = peer1;
    tokio::spawn(async move {
        network.run().await.expect("network run failed!");
    });

    // start honest peer2 network
    let TestTypes { peer2, .. } = create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let NetworkPeer { config: config_2, network_handle: honest_peer, network, .. } = peer2;
    tokio::spawn(async move {
        network.run().await.expect("network run failed!");
    });

    // start swarm listening on default any address
    malicious_peer.start_listening(config_1.primary_address()).await?;
    honest_peer.start_listening(config_2.primary_address()).await?;

    let malicious_peer_id = malicious_peer.local_peer_id().await?;
    let honest_peer_id = honest_peer.local_peer_id().await?;
    let honest_peer_addr = config_2.primary_address();
    let honest_peer_net = config_2.primary_networkkey();

    // this type already impl `RLMessage` but this could be incorrect message type
    let malicious_msg = TestPrimaryRequest::Vote {
        header: Header::default(),
        parents: vec![Certificate::default()],
    };

    // dial honest peer
    let honest_bls = config_2.key_config().primary_public_key();
    malicious_peer.add_explicit_peer(honest_bls, honest_peer_net, honest_peer_addr.clone()).await?;
    malicious_peer.dial_by_bls(honest_bls).await?;

    // sleep for heartbeat
    tokio::time::sleep(Duration::from_secs(TEST_HEARTBEAT_INTERVAL)).await;

    let honest_score_before = malicious_peer.peer_score(honest_peer_id).await?.unwrap();
    let _malicious_score_before = honest_peer.peer_score(malicious_peer_id).await?.unwrap();

    // honest peer cannot decode the request and closes the stream, which the requester sees as
    // an `OutboundFailure::Io`
    let response_from_peer = malicious_peer.send_request(malicious_msg, honest_bls).await?;
    let res = timeout(Duration::from_secs(2), response_from_peer)
        .await?
        .expect("first network event received");

    assert_matches!(res, Err(NetworkError::Outbound(_)));

    // Allow time for any penalty to be applied
    tokio::time::sleep(Duration::from_millis(500)).await;

    // The requester must not score the honest responder for its own bad request: an outbound
    // `Io` failure is indistinguishable from a reset link and is not the target's fault. This
    // assertion used to be inverted (the requester lowered the honest peer's score), which is the
    // misattribution that let a lagging validator disconnect innocent observers.
    let honest_score_after = malicious_peer.peer_score(honest_peer_id).await?.unwrap();
    assert_eq!(
        honest_score_before, honest_score_after,
        "an outbound Io failure must not lower the target's score"
    );

    // TODO: the honest peer should penalize the malicious requester for the undecodable request.
    // See Issue #250. Not asserted here: an inbound `Io` is also not scored today because it is
    // ambiguous with this node's own failure to write a response.

    Ok(())
}

/// Streams open with `V1Lazy` (#482): the request goes out together with the protocol name, so
/// a peer that does not speak the req/res protocol is only found on the first read. The request
/// must still fail fast with an `Io` error, the target must not be scored for it, no request
/// may reach the target's application, and the connection must stay usable.
#[tokio::test]
async fn test_request_to_peer_without_the_protocol_fails_fast() -> eyre::Result<()> {
    // peer1 speaks the default req/res protocol
    let TestTypes { peer1, .. } = create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let NetworkPeer { config: config_1, network_handle: requester, network, .. } = peer1;
    tokio::spawn(async move {
        network.run().await.expect("network run failed!");
    });

    // peer2 only speaks another req/res protocol name
    let mut other_config = NetworkConfig::default();
    other_config.peer_config_mut().heartbeat_interval = TEST_HEARTBEAT_INTERVAL;
    other_config.libp2p_config_mut().supported_req_res_protocols =
        vec![(StreamProtocol::new("/rayls-network/other/0.0.0"), ProtocolSupport::Full)];
    let TestTypes { peer2, .. } = create_test_types_with_config::<
        TestWorkerRequest,
        TestWorkerResponse,
    >(roomy_admission(), other_config);
    let NetworkPeer {
        config: config_2,
        network_handle: target,
        network_events: mut target_events,
        network,
        ..
    } = peer2;
    tokio::spawn(async move {
        network.run().await.expect("network run failed!");
    });

    requester.start_listening(config_1.primary_address()).await?;
    target.start_listening(config_2.primary_address()).await?;

    let target_peer_id = target.local_peer_id().await?;
    let target_bls = config_2.key_config().primary_public_key();
    requester
        .add_explicit_peer(target_bls, config_2.primary_networkkey(), config_2.primary_address())
        .await?;
    requester.dial_by_bls(target_bls).await?;

    // sleep for heartbeat
    tokio::time::sleep(Duration::from_secs(TEST_HEARTBEAT_INTERVAL)).await;
    let score_before = requester.peer_score(target_peer_id).await?.unwrap();
    let requester_peer_id = requester.local_peer_id().await?;
    let target_score_before = target.peer_score(requester_peer_id).await?.unwrap();

    // two requests in a row: the first failure must not break the connection for the second
    for _ in 0..2 {
        let request = TestWorkerRequest::MissingBatches(vec![]);
        let response = requester.send_request(request, target_bls).await?;
        let res = timeout(Duration::from_secs(2), response).await?.expect("reply channel open");
        assert_matches!(res, Err(NetworkError::Outbound(OutboundFailure::Io(_))));
    }

    // Allow time for any penalty to be applied
    tokio::time::sleep(Duration::from_millis(500)).await;

    let score_after = requester.peer_score(target_peer_id).await?.unwrap();
    assert_eq!(score_before, score_after, "the target must not be scored for our request");
    assert_eq!(
        target_score_before,
        target.peer_score(requester_peer_id).await?.unwrap(),
        "the target must not score the requester for a lazy proposal it rejected"
    );
    assert_eq!(requester.connected_peer_count().await?, 1, "the connection must stay open");

    // the request bytes were sent, but the target must not hand them to its application
    while let Ok(event) = target_events.try_recv() {
        assert!(
            !matches!(event, NetworkEvent::Request { .. }),
            "a peer without the protocol must not see the request"
        );
    }

    Ok(())
}

#[tokio::test]
async fn test_outbound_failure_malicious_response() -> eyre::Result<()> {
    // honest peer 1
    let TestTypes { peer1, .. } = create_test_types::<TestPrimaryRequest, TestPrimaryResponse>();
    let NetworkPeer { config: config_1, network_handle: honest_peer, network, .. } = peer1;
    tokio::spawn(async move {
        network.run().await.expect("network run failed!");
    });

    // malicious peer2
    //
    // although these are honest req/res types, they are incorrect for the honest peer's
    // "primary" network this allows the network to receive "correct" messages and
    // respond with bad messages
    let TestTypes { peer2, .. } = create_test_types::<TestPrimaryRequest, TestWorkerResponse>();
    let NetworkPeer {
        config: config_2,
        network_handle: malicious_peer,
        network,
        network_events: mut network_events_2,
        ..
    } = peer2;
    tokio::spawn(async move {
        network.run().await.expect("network run failed!");
    });

    // start swarm listening on default any address
    honest_peer.start_listening(config_1.primary_address()).await?;
    malicious_peer.start_listening(config_2.primary_address()).await?;
    let malicious_peer_id = malicious_peer.local_peer_id().await?;
    let malicious_peer_addr =
        malicious_peer.listeners().await?.first().expect("malicious_peer listen addr").clone();

    // dial malicious_peer
    let mal_bls = config_2.key_config().primary_public_key();
    honest_peer
        .add_explicit_peer(mal_bls, config_2.primary_networkkey(), malicious_peer_addr.clone())
        .await?;
    honest_peer.dial_by_bls(mal_bls).await?;
    // Wait a beat for malicious to recieve honest's bls key.
    tokio::time::sleep(Duration::from_millis(100)).await;

    // send request and wait for malicious response
    let max_time = Duration::from_secs(2);
    let honest_req = TestPrimaryRequest::Vote {
        header: Header::default(),
        parents: vec![Certificate::default()],
    };
    let response_from_peer =
        honest_peer.send_request_direct(honest_req.clone(), malicious_peer_id).await?;
    let event =
        timeout(max_time, network_events_2.recv()).await?.expect("first network event received");

    // expect network event
    if let NetworkEvent::Request { request, channel, .. } = event {
        assert_eq!(request, honest_req);
        // send response
        let block = fixture_batch_with_transactions(1).seal_slow();
        let malicious_reply = TestWorkerResponse::MissingBatches { batches: vec![block] };
        malicious_peer.send_response(malicious_reply, channel).await?;
    } else {
        panic!("unexpected network event received");
    }

    // expect response
    let res = timeout(max_time, response_from_peer).await?.expect("response received within time");

    // OutboundFailure::Io(Custom { kind: Other, error: Custom("Invalid value was given to the
    // function") })
    assert_matches!(res, Err(NetworkError::Outbound(_)));

    Ok(())
}

#[tokio::test]
async fn test_publish_to_one_peer() -> eyre::Result<()> {
    // start honest cvv network
    let TestTypes { peer1, peer2, .. } =
        create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let NetworkPeer { config: config_1, network_handle: cvv, network, .. } = peer1;
    tokio::spawn(async move {
        network.run().await.expect("network run failed!");
    });

    // start honest nvv network
    let NetworkPeer {
        config: config_2,
        network_handle: nvv,
        network_events: mut nvv_network_events,
        network,
        ..
    } = peer2;
    tokio::spawn(async move {
        network.run().await.expect("network run failed!");
    });

    // start swarm listening on default any address
    cvv.start_listening(config_1.primary_address()).await?;
    nvv.start_listening(config_2.primary_address()).await?;
    let cvv_addr = cvv.listeners().await?.first().expect("peer2 listen addr").clone();

    // subscribe
    nvv.subscribe_with_publishers(TEST_TOPIC.into(), config_1.committee_pub_keys()).await?;

    // dial cvv
    nvv.add_trusted_peer_and_dial(
        config_1.key_config().primary_public_key(),
        config_1.key_config().primary_network_public_key(),
        cvv_addr,
    )
    .await?;

    // publish random block
    let random_block = fixture_batch_with_transactions(10);
    let sealed_block = random_block.seal_slow();
    let expected_result = Vec::from(&sealed_block);

    // sleep for gossip connection time lapse
    tokio::time::sleep(Duration::from_millis(500)).await;

    // publish on wrong topic - no peers
    let expected_failure = cvv.publish("WRONG_TOPIC".into(), expected_result.clone()).await;
    assert!(expected_failure.is_err());

    // publish correct message and wait to receive
    let _message_id = cvv.publish(TEST_TOPIC.into(), expected_result.clone()).await?;
    let event =
        timeout(Duration::from_secs(2), nvv_network_events.recv()).await?.expect("batch received");

    // assert gossip message
    if let NetworkEvent::Gossip(msg, _) = event {
        assert_eq!(msg.data, expected_result);
    } else {
        panic!("unexpected network event received");
    }

    Ok(())
}

#[tokio::test]
async fn test_msg_verification_ignores_unauthorized_publisher() -> eyre::Result<()> {
    // start honest cvv network
    let TestTypes { peer1, peer2, .. } =
        create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let NetworkPeer { config: config_1, network_handle: cvv, network, .. } = peer1;
    tokio::spawn(async move {
        network.run().await.expect("network run failed!");
    });

    // start honest nvv network
    let NetworkPeer {
        config: config_2,
        network_handle: nvv,
        network_events: mut nvv_network_events,
        network,
        network_metrics: nvv_metrics,
        ..
    } = peer2;
    tokio::spawn(async move {
        network.run().await.expect("network run failed!");
    });

    // start swarm listening on default any address
    cvv.start_listening(config_1.primary_address()).await?;
    nvv.start_listening(config_2.primary_address()).await?;

    let target_peer_bls = config_1.key_config().primary_public_key();
    let target_peer_net = config_1.primary_networkkey();
    let cvv_id: PeerId = target_peer_net.clone().into();
    let target_addr = config_1.primary_address();
    nvv.add_explicit_peer(target_peer_bls, target_peer_net, target_addr).await?;
    // subscribe
    nvv.subscribe_with_publishers(TEST_TOPIC.into(), config_1.committee_pub_keys()).await?;

    // dial cvv
    nvv.dial_by_bls(target_peer_bls).await?;

    // publish random block
    let random_block = fixture_batch_with_transactions(10);
    let sealed_block = random_block.seal_slow();
    let expected_result = Vec::from(&sealed_block);

    // sleep for gossip connection time lapse
    tokio::time::sleep(Duration::from_millis(500)).await;

    // publish correct message and wait to receive
    let _message_id = cvv.publish(TEST_TOPIC.into(), expected_result.clone()).await?;
    let event =
        timeout(Duration::from_secs(2), nvv_network_events.recv()).await?.expect("batch received");

    // assert gossip message
    if let NetworkEvent::Gossip(msg, _) = event {
        assert_eq!(msg.data, expected_result);
    } else {
        panic!("unexpected network event received");
    }

    // remove cvv from whitelist and try to publish again
    nvv.update_authorized_publishers(HashMap::new()).await?;

    let random_block = fixture_batch_with_transactions(10);
    let sealed_block = random_block.seal_slow();
    let expected_result = Vec::from(&sealed_block);
    let _message_id = cvv.publish(TEST_TOPIC.into(), expected_result.clone()).await?;

    // message should never be forwarded
    let timeout = timeout(Duration::from_secs(2), nvv_network_events.recv()).await;
    assert!(timeout.is_err());

    // The publisher is ignored, not penalized: the lists are built from this node's own epoch
    // state, so an unlisted publisher may be an honest validator this node is behind on, and a
    // rejection banned it. The score stays above the disconnect threshold (not asserted equal to
    // the default: an unrelated Mild penalty during the wait must not fail this) and the peer
    // stays connected.
    let score = nvv.peer_score(cvv_id).await?.expect("cvv is a known peer");
    let disconnect =
        config_2.network_config().peer_config().score_config.min_score_before_disconnect;
    assert!(
        score > disconnect,
        "score {score} must stay above the disconnect threshold {disconnect}"
    );
    assert!(nvv.connected_peer_ids().await?.contains(&cvv_id), "ignored publisher stays connected");
    // and it was the ignore path that dropped it, not a penalty that stayed under the threshold
    assert_eq!(
        nvv_metrics.gossip_ignored.with_label_values(&[TEST_TOPIC, "primary"]).get(),
        1,
        "the second publish was counted as ignored"
    );

    Ok(())
}

/// A node with no connection to a registered validator still accepts that validator's gossip
/// relayed by a peer, attributed from the validator's record. Only `relay` listens, so `follower`
/// learns the `publisher`'s record through `relay` but neither can connect to the other; before
/// record attribution `follower` ignored every message the validator published.
///
/// To `follower` the publisher is registered but not seated, so it is not an important peer and
/// the `peer_is_important` fallback in `verify_gossip` cannot admit it: both the publisher-list
/// check and the forwarding lookup have to attribute it from the record.
#[tokio::test]
async fn test_relayed_gossip_from_unconnected_registered_validator_is_accepted() -> eyre::Result<()>
{
    let mut network_config = NetworkConfig::default();
    network_config.peer_config_mut().heartbeat_interval = TEST_HEARTBEAT_INTERVAL;
    // the relay hands the follower's record query the publisher's outbound address, which never
    // answers; a short handshake fails that dial fast, so the query closes and admits the record
    // in seconds instead of at the kad query timeout
    network_config.quic_config_mut().handshake_timeout = Duration::from_secs(1);
    let (mut relay, mut others, _task_manager) =
        create_test_peers::<TestWorkerRequest, TestWorkerResponse>(
            NonZeroUsize::new(3).expect("non-zero"),
            Some(network_config),
        );
    let mut follower = others.pop().expect("follower");
    let mut publisher = others.pop().expect("publisher");
    let registered = relay.config.committee_pub_keys();
    let publisher_bls = publisher.config.key_config().primary_public_key();
    let publisher_id: PeerId = publisher.config.primary_networkkey().into();
    let follower_committee: HashSet<_> =
        registered.iter().filter(|key| **key != publisher_bls).copied().collect();
    for peer in [&mut relay, &mut publisher, &mut follower] {
        let network = peer.network.take().expect("network is some");
        tokio::spawn(async move {
            let _ = network.run().await;
        });
    }

    // only the relay listens, so the other two can reach each other through it alone. Every key
    // is registered: the relay stores the publisher's record when it connects, and the follower
    // may attribute from it. The others run the epoch after connecting, since the epoch dials
    // the committee and would race the dial below.
    relay.network_handle.start_listening(relay.config.primary_address()).await?;
    let relay_addr =
        relay.network_handle.listeners().await?.first().expect("relay listens").clone();
    relay
        .network_handle
        .new_epoch(registered.clone(), Default::default(), registered.clone())
        .await?;
    let relay_bls = relay.config.key_config().primary_public_key();
    let relay_net = relay.config.primary_networkkey();
    for (peer, committee) in [(&publisher, &registered), (&follower, &follower_committee)] {
        peer.network_handle
            .add_trusted_peer_and_dial(relay_bls, relay_net.clone(), relay_addr.clone())
            .await?;
        peer.network_handle
            .new_epoch(committee.clone(), Default::default(), registered.clone())
            .await?;
    }
    // the topic is open to the registered set, as the consensus-output and epoch-vote topics are
    for peer in [&relay, &publisher, &follower] {
        peer.network_handle
            .subscribe_with_publishers(TEST_TOPIC.into(), registered.clone())
            .await?;
    }

    // the follower learns the publisher's record from the relay, a third party. The explicit
    // lookup stands in for the one a node makes for the upcoming committees at each epoch, which
    // is how it already holds the records of members it does not count as committee yet or any
    // more. The record is admitted when the query closes. Neither the mesh nor the query is ready
    // on a schedule, so query and publish until a message gets through; an early query or
    // publish that finds no peers yet is retried on the next round. Every round also checks the
    // follower never reached the publisher: a direct connection would bind it through its own
    // record and pass the test without the record path.
    let data = Vec::from("relayed from a registered validator".as_bytes());
    let (msg, bls) = timeout(Duration::from_secs(20), async {
        loop {
            if follower.network_handle.connected_peer_ids().await?.contains(&publisher_id) {
                return Err(eyre!("the follower reached the publisher directly"));
            }
            let _ = follower.network_handle.find_authorities(vec![publisher_bls]).await;
            let _ = publisher.network_handle.publish(TEST_TOPIC.into(), data.clone()).await;
            let round = tokio::time::sleep(Duration::from_secs(1));
            tokio::pin!(round);
            loop {
                tokio::select! {
                    _ = &mut round => break,
                    event = follower._network_events.recv() => match event {
                        Some(NetworkEvent::Gossip(msg, bls)) => return eyre::Ok((msg, bls)),
                        Some(_) => continue,
                        None => return Err(eyre!("follower event stream closed")),
                    },
                }
            }
        }
    })
    .await??;
    assert_eq!(msg.source, Some(publisher_id));
    assert_eq!(msg.data, data);
    assert_eq!(bls, publisher_bls, "attributed to the publisher's key");
    assert!(
        !follower.network_handle.connected_peer_ids().await?.contains(&publisher_id),
        "the follower must not have reached the publisher directly"
    );

    Ok(())
}

/// Test peer exchanges when too many peers connect
// #[tokio::test]
// async fn test_peer_exchange_with_excess_peers() -> eyre::Result<()> {
//     rayls_infrastructure_types::test_utils::init_test_tracing();
//     // Create a custom config with very low peer limits for testing
//     let target = NonZeroUsize::new(5).unwrap();
//     let mut network_config = NetworkConfig::default();
//     network_config.peer_config_mut().target_num_peers = 5; // entire committee + 1
//     network_config.peer_config_mut().peer_excess_factor = 0.1;
//     network_config.peer_config_mut().excess_peers_reconnection_timeout = Duration::from_secs(10);
//     network_config.peer_config_mut().heartbeat_interval = TEST_HEARTBEAT_INTERVAL;
//     network_config.libp2p_config_mut().k_bucket_size = target;

//     // Set up peers with the custom config
//     let (mut target_peer, mut other_peers, _) = create_test_peers::<
//         TestWorkerRequest,
//         TestWorkerResponse,
//     >(target, Some(network_config.clone()));

//     // spawn target network
//     let target_network = target_peer.network.take().expect("target network is some");
//     let target_id = target_peer.config.authority().as_ref().expect("authority").id();
//     tokio::spawn(async move {
//         let res = target_network.run().await;
//         debug!(target: "network", ?target_id, ?res, "target network shutdown");
//     });

//     // Start target peer listening
//     target_peer.network_handle.start_listening(target_peer.config.primary_address()).await?;
//     let target_addr = target_peer.config.primary_address();
//     let target_peer_id = target_peer.network_handle.local_peer_id().await?;
//     let target_peer_bls = target_peer.config.key_config().primary_public_key();
//     let target_peer_net = target_peer.config.primary_networkkey();

//     debug!(target: "network", ?target_peer_id, ?target_peer_bls, "target peer started");

//     // start and connect the first few peers (more than target_num_peers)
//     for peer in other_peers.iter_mut() {
//         // spawn peer network
//         let peer_network = peer.network.take().expect("peer network is some");
//         let id = peer.config.authority().as_ref().expect("authority").id();
//         tokio::spawn(async move {
//             let res = peer_network.run().await;
//             debug!(target: "network", ?id, ?res, "network shutdown");
//         });

//         peer.network_handle.start_listening(peer.config.primary_address()).await?;

//         // No kademilia so need to add peers on both side explicitly.
//         peer.network_handle
//             .add_explicit_peer(target_peer_bls, target_peer_net.clone(), target_addr.clone())
//             .await?;
//         target_peer
//             .network_handle
//             .add_explicit_peer(
//                 peer.config.key_config().primary_public_key(),
//                 peer.config.primary_networkkey(),
//                 peer.config.primary_address(),
//             )
//             .await?;

//         // subscribe to topic
//         peer.network_handle
//             .subscribe_with_publishers(TEST_TOPIC.into(), peer.config.committee_pub_keys())
//             .await?;

//         // connect to target
//         peer.network_handle.dial_by_bls(target_peer_bls).await?;

//         // give time for connection to establish
//         tokio::time::sleep(Duration::from_secs(TEST_HEARTBEAT_INTERVAL * 2)).await;
//     }

//     // allow heartbeat to trigger peer pruning
//     tokio::time::sleep(Duration::from_secs(TEST_HEARTBEAT_INTERVAL)).await;

//     // check that target has limited peers
//     let connected_peers = target_peer.network_handle.connected_peer_ids().await?;
//     debug!(target: "network", count=connected_peers.len(), "target connected peers after
// pruning");

//     // Should have at most max_peers connected
//     let max_peers = network_config.peer_config().max_peers();
//     assert!(
//         connected_peers.len() <= max_peers,
//         "Target should have at most {} peers, has {}",
//         max_peers,
//         connected_peers.len()
//     );

//     // create a new non-validator peer
//     let TestTypes { peer1: nvv_peer, peer2, .. } =
//         create_test_types::<TestWorkerRequest, TestWorkerResponse>();

//     let NetworkPeer {
//         config: peer2_config,
//         network_handle: peer2,
//         network: peer2_network,
//         network_events: _,
//     } = peer2;

//     // connect peer2
//     tokio::spawn(async move {
//         peer2_network.run().await.expect("nvv network run failed!");
//     });

//     peer2.start_listening(peer2_config.primary_address()).await?;

//     // add peers to each other's known peers
//     // add target as a bootstrap nodes
//     peer2.add_explicit_peer(target_peer_bls, target_peer_net.clone(),
// target_addr.clone()).await?;

//     // subscribe to topic for gossip
//     peer2
//         .subscribe_with_publishers(TEST_TOPIC.into(),
// vec![target_peer_bls].into_iter().collect())         .await?;

//     // connect to target
//     peer2.dial_by_bls(target_peer_bls).await?;

//     // give time for connection to establish
//     // target should be at max capacity
//     tokio::time::sleep(Duration::from_millis(200)).await;

//     // spawn nvv that goes through px
//     let NetworkPeer {
//         config: nvv_config,
//         network_handle: nvv,
//         network,
//         network_events: mut nvv_events,
//     } = nvv_peer;

//     tokio::spawn(async move {
//         network.run().await.expect("nvv network run failed!");
//     });

//     nvv.start_listening(nvv_config.primary_address()).await?;
//     let nvv_peer_id = nvv.local_peer_id().await?;
//     let nvv_peer_bls = nvv_config.key_config().primary_public_key();

//     debug!(target: "network", ?nvv_peer_id, ?nvv_peer_bls, "nvv peer started");

//     // add target as bootstrap peer
//     nvv.add_explicit_peer(target_peer_bls, target_peer_net, target_addr.clone()).await?;
//     // subscribe with target as authorized publisher

//     nvv.subscribe_with_publishers(TEST_TOPIC.into(), vec![target_peer_bls].into_iter().collect())
//         .await?;

//     // connect nvv to target (which already has too many peers)
//     nvv.dial_by_bls(target_peer_bls).await?;

//     // allow time for kademlia records to propagate
//     tokio::time::sleep(Duration::from_secs(TEST_HEARTBEAT_INTERVAL * 10)).await;

//     // assert target is disconnected from nvv
//     assert!(!target_peer
//         .network_handle
//         .connected_peers()
//         .await?
//         .contains(nvv_config.config().primary_bls_key()));

//     // assert nvv is disconnected from target
//     let connected = nvv.connected_peer_ids().await?;
//     error!(target: "network", ?connected, "nvv connected peers");
//     assert!(!connected.contains(&target_peer_id));

//     // publish from target
//     let random_block = fixture_batch_with_transactions(10);
//     let sealed_block = random_block.seal_slow();
//     let expected_msg = Vec::from(&sealed_block);

//     target_peer.network_handle.publish(TEST_TOPIC.into(), expected_msg.clone()).await?;

//     // check if nvv receives the gossip (either directly or through mesh)
//     let mut received = false;
//     let timeout = Duration::from_secs(10);
//     let start = tokio::time::Instant::now();

//     while !received && start.elapsed() < timeout {
//         match tokio::time::timeout(Duration::from_millis(2500), nvv_events.recv()).await {
//             Ok(Some(NetworkEvent::Gossip(msg, from))) => {
//                 assert_eq!(msg.data, expected_msg, "Gossip message data mismatch");
//                 debug!(target: "network", ?from, "nvv received gossip from peer");
//                 received = true;
//             }
//             Ok(Some(NetworkEvent::Request {
//                 request: TestWorkerRequest::PeerExchange(_), ..
//             })) => {
//                 // Ignore additional peer exchanges
//                 continue;
//             }
//             Ok(Some(other)) => {
//                 debug!(target: "network", ?other, "nvv received other event");
//             }
//             _ => {}
//         }
//     }

//     assert!(received, "nvv MUST receive gossip message through mesh propagation");

//     Ok(())
// }

#[tokio::test(flavor = "multi_thread")]
async fn test_score_decay_and_reconnection() -> eyre::Result<()> {
    // Create a custom config with short halflife for quicker testing
    let mut network_config = NetworkConfig::default();
    network_config.peer_config_mut().score_config.score_halflife = 0.1;
    network_config.peer_config_mut().heartbeat_interval = TEST_HEARTBEAT_INTERVAL;
    let default_score = network_config.peer_config_mut().score_config.default_score;

    // Set up multiple peers with the custom config
    let (peer1, mut other_peers, _) = create_test_peers::<TestWorkerRequest, TestWorkerResponse>(
        NonZeroUsize::new(4).unwrap(),
        Some(network_config.clone()),
    );

    let peer2 = other_peers.remove(0);
    let TestPeer { config: config_1, network_handle: peer1, network, .. } = peer1;
    tokio::spawn(async move {
        network.expect("peer1 network available").run().await.expect("network run failed!");
    });

    let TestPeer { config: config_2, network_handle: peer2, network, .. } = peer2;
    tokio::spawn(async move {
        network.expect("peer2 network available").run().await.expect("network run failed!");
    });

    // Start listeners and establish connection
    peer1.start_listening(config_1.primary_address()).await?;
    peer2.start_listening(config_2.primary_address()).await?;

    let peer2_id: PeerId = config_2.primary_networkkey().into();
    let peer2_bls = config_2.key_config().primary_public_key();

    peer1
        .add_explicit_peer(peer2_bls, config_2.primary_networkkey(), config_2.primary_address())
        .await?;

    // Connect peers
    peer1.dial_by_bls(peer2_bls).await?;

    // Wait a beat for peer2 to recieve peer1 bls key.
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Verify connection established
    let connected_peers = peer1.connected_peer_ids().await?;
    assert!(connected_peers.contains(&peer2_id), "Peer2 should be connected");

    // Apply medium penalties to lower score but not ban
    for _ in 0..3 {
        peer1.report_penalty(peer2_bls, Penalty::Medium).await;
    }

    // Check peer2's score is lower but still connected
    let score_after_penalty = peer1.peer_score(peer2_id).await?.unwrap();
    assert!(
        score_after_penalty < default_score,
        "{score_after_penalty} not less than {default_score}"
    );

    // Wait for scores to recover through heartbeats
    tokio::time::sleep(Duration::from_secs(5 * TEST_HEARTBEAT_INTERVAL)).await;

    // Check score improved
    let score_after_decay = peer1.peer_score(peer2_id).await?.unwrap();
    assert!(score_after_decay > score_after_penalty);

    // Peer should still be connected
    let connected_peers = peer1.connected_peer_ids().await?;
    assert!(
        connected_peers.contains(&peer2_id),
        "Peer2 should still be connected after score recovery"
    );

    Ok(())
}

#[tokio::test]
async fn test_banned_peer_reconnection_attempt() -> eyre::Result<()> {
    let TestTypes { peer1, peer2, .. } =
        create_test_types::<TestWorkerRequest, TestWorkerResponse>();

    let NetworkPeer { config: config_1, network_handle: honest_peer, network, .. } = peer1;
    tokio::spawn(async move {
        network.run().await.expect("network run failed!");
    });

    let NetworkPeer { config: config_2, network_handle: malicious_peer, network, .. } = peer2;
    tokio::spawn(async move {
        network.run().await.expect("network run failed!");
    });

    // Start listeners
    honest_peer.start_listening(config_1.primary_address()).await?;
    malicious_peer.start_listening(config_2.primary_address()).await?;

    let malicious_id: PeerId = config_2.primary_networkkey().into();
    let malicious_bls = config_2.key_config().primary_public_key();

    let malicious_addr = config_2.primary_address();

    // Connect malicious to honest
    malicious_peer
        .add_explicit_peer(
            config_1.key_config().primary_public_key(),
            config_1.primary_networkkey(),
            config_1.primary_address(),
        )
        .await?;
    malicious_peer.dial_by_bls(config_1.key_config().primary_public_key()).await?;

    // Wait for connection to establish
    tokio::time::sleep(Duration::from_millis(100)).await;

    debug!(target: "peer-manager", ?malicious_id, ?malicious_bls, "assessing fatal penalty!!");
    // Report fatal penalty for malicious peer
    honest_peer.report_penalty(malicious_bls, Penalty::Fatal).await;

    // Wait for ban to take effect and disconnect
    tokio::time::sleep(Duration::from_secs(TEST_HEARTBEAT_INTERVAL)).await;

    // Verify malicious peer is disconnected
    let connected_peers = honest_peer.connected_peer_ids().await?;
    assert!(!connected_peers.contains(&malicious_id), "Malicious peer should be disconnected");

    // Verify peer is banned
    let score = honest_peer.peer_score(malicious_id).await?.unwrap();
    let min_score = config_1.network_config().peer_config().score_config.min_score_before_ban;
    assert!(score <= min_score, "Peer should have ban-level score");

    // Now try to reconnect from malicious peer
    let honest_bls = config_1.key_config().primary_public_key();
    malicious_peer
        .add_explicit_peer(honest_bls, config_1.primary_networkkey(), config_1.primary_address())
        .await?;
    let dial_result = malicious_peer.dial_by_bls(honest_bls).await;

    // The dial command should succeed at the API level (the swarm will try to dial)
    assert!(dial_result.is_ok());

    // Wait a moment to see if connection is rejected
    tokio::time::sleep(Duration::from_millis(500)).await;

    // Verify connection is rejected
    let connected_peers = honest_peer.connected_peer_ids().await?;
    assert!(
        !connected_peers.contains(&malicious_id),
        "Banned peer should not be allowed to reconnect"
    );

    // Try direct connection from honest to malicious (should also be refused due to banned state)
    assert!(honest_peer.dial(malicious_id, malicious_addr).await.is_err());

    // Wait a moment
    tokio::time::sleep(Duration::from_millis(500)).await;

    // Verify connection still not established
    let connected_peers = honest_peer.connected_peer_ids().await?;
    assert!(
        !connected_peers.contains(&malicious_id),
        "Honest peer should not connect to banned peer"
    );

    Ok(())
}

#[tokio::test]
async fn test_dial_timeout_behavior() -> eyre::Result<()> {
    let mut network_config = NetworkConfig::default();
    network_config.peer_config_mut().dial_timeout = Duration::from_millis(100);

    let (mut peer1, _others, _) = create_test_peers::<TestWorkerRequest, TestWorkerResponse>(
        NonZeroUsize::new(4).unwrap(),
        None,
    );
    let network = peer1.network.take().unwrap();
    tokio::spawn(async move {
        network.run().await.expect("network run failed!");
    });

    // Start listener
    peer1.network_handle.start_listening(peer1.config.primary_address()).await?;

    // Create a peer ID that doesn't exist
    let nonexistent_peer = PeerId::random();

    // Create a valid but unreachable multiaddr (use a random high port)
    let unreachable_addr = create_multiaddr(None);

    let (tx, rx) = oneshot::channel();
    let handle = peer1.network_handle.clone();
    tokio::spawn(async move {
        // Start dial attempt
        let dial_result = handle.dial(nonexistent_peer, unreachable_addr).await;
        let _ = tx.send(dial_result);
    });

    // Wait for dial timeout
    tokio::time::sleep(Duration::from_secs(TEST_HEARTBEAT_INTERVAL * 2)).await;

    assert!(rx.await.unwrap().is_err());

    // Verify dialing peer has been cleaned up
    let connected_peers = peer1.network_handle.connected_peer_ids().await?;
    assert!(!connected_peers.contains(&nonexistent_peer), "Failed dial should be cleaned up");

    Ok(())
}

#[tokio::test]
async fn test_multi_peer_mesh_formation() -> eyre::Result<()> {
    // Create multiple peers but with more realistic constraints
    let num_peers = NonZeroUsize::new(4).unwrap();
    let mut network_config = NetworkConfig::default();

    // Use default peer limits but with a faster heartbeat for testing
    network_config.peer_config_mut().heartbeat_interval = TEST_HEARTBEAT_INTERVAL;

    // committee network
    let (mut target_peer, _committee, _) = create_test_peers::<TestWorkerRequest, TestWorkerResponse>(
        num_peers,
        Some(network_config.clone()),
    );
    // create other nvvs
    let (_, mut other_peers, _) =
        create_test_peers::<TestWorkerRequest, TestWorkerResponse>(num_peers, Some(network_config));

    // Start target peer
    let target_network = target_peer.network.take().expect("target network is some");
    tokio::spawn(async move {
        let _ = target_network.run().await;
    });

    // Start target peer listening
    target_peer.network_handle.start_listening(target_peer.config.primary_address()).await?;

    let target_bls = *target_peer.config.config().primary_bls_key();
    let target_addr = target_peer.config.primary_address();
    let target_net_key = target_peer.config.primary_networkkey();

    // Subscribe target to test topic
    target_peer
        .network_handle
        .subscribe_with_publishers(
            TEST_TOPIC.into(),
            other_peers.first().unwrap().config.committee_pub_keys(),
        )
        .await?;

    // Start other peers and connect them all to the target (star topology)
    for peer in other_peers.iter_mut() {
        // Start peer network
        let peer_network = peer.network.take().expect("peer network is some");
        tokio::spawn(async move {
            let _ = peer_network.run().await;
        });

        // Start listener
        peer.network_handle.start_listening(peer.config.primary_address()).await?;

        // Connect to target peer
        peer.network_handle
            .add_explicit_peer(target_bls, target_net_key.clone(), target_addr.clone())
            .await?;
        peer.network_handle.dial_by_bls(target_bls).await?;

        // Give time for connection to establish
        tokio::time::sleep(Duration::from_millis(50)).await;

        // subscribe to test topic with target peer as authorized publisher
        peer.network_handle
            .subscribe_with_publishers(TEST_TOPIC.into(), vec![target_bls].into_iter().collect())
            .await?;
    }

    // Wait for connections to stabilize
    tokio::time::sleep(Duration::from_secs(TEST_HEARTBEAT_INTERVAL * 2)).await;

    // Verify all peers are connected to target
    let connected_peers = target_peer.network_handle.connected_peer_ids().await?;
    assert_eq!(connected_peers.len(), other_peers.len(), "All peers should be connected to target");

    // Check gossipsub mesh formation
    let mesh_peers = target_peer.network_handle.mesh_peers(TEST_TOPIC.into()).await?;
    debug!(target: "network", "Target has {} peers in its gossipsub mesh", mesh_peers.len());

    // Mesh formation takes time, we should have at least some peers in the mesh
    // Note: We can't guarantee all peers will be in the mesh due to gossipsub's internal behavior
    assert!(!mesh_peers.is_empty(), "Target should have at least some peers in its gossipsub mesh");

    // Test message propagation
    let test_data = Vec::from("test data for propagation".as_bytes());
    target_peer.network_handle.publish(TEST_TOPIC.into(), test_data.clone()).await?;

    // Wait for message propagation
    tokio::time::sleep(Duration::from_secs(1)).await;

    // Check mesh connectivity through gossipsub stats
    let gossip_peers = target_peer.network_handle.all_peers().await?;
    debug!(target: "network", "Gossipsub knows about {} peers", gossip_peers.len());
    assert!(!gossip_peers.is_empty(), "Target's gossipsub should know about its peers");

    // For each peer, check if they're subscribed to the topic
    for (peer_id, topics) in gossip_peers {
        assert!(
            topics.iter().any(|t| *t == TopicHash::from_raw(TEST_TOPIC)),
            "Peer {peer_id:?} should be subscribed to test topic"
        );
    }

    Ok(())
}

#[tokio::test]
async fn test_new_epoch_unbans_committee_members() -> eyre::Result<()> {
    // Start with two peers
    let TestTypes { peer1, peer2, .. } =
        create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let NetworkPeer { config: config_1, network_handle: peer1, network, .. } = peer1;
    tokio::spawn(async move {
        network.run().await.expect("network run failed!");
    });

    let NetworkPeer { config: config_2, network_handle: peer2, network, .. } = peer2;
    tokio::spawn(async move {
        network.run().await.expect("network run failed!");
    });

    // Start swarm listening
    peer1.start_listening(config_1.primary_address()).await?;
    peer2.start_listening(config_2.primary_address()).await?;

    let peer2_id = peer2.local_peer_id().await?;
    let peer2_addr = peer2.listeners().await?.first().expect("peer2 listen addr").clone();

    // Connect peers
    peer1
        .add_explicit_peer(
            config_2.key_config().primary_public_key(),
            config_2.key_config().primary_network_public_key(),
            peer2_addr.clone(),
        )
        .await?;
    peer1.dial_by_bls(config_2.key_config().primary_public_key()).await?;

    // Wait for connection to establish
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Verify connection established
    let connected_peers = peer1.connected_peer_ids().await?;
    assert!(connected_peers.contains(&peer2_id), "Peer2 should be connected initially");

    // Apply fatal penalty to peer2 - should ban it
    peer1.report_penalty(config_2.key_config().primary_public_key(), Penalty::Fatal).await;

    // Wait for ban to take effect
    tokio::time::sleep(Duration::from_secs(TEST_HEARTBEAT_INTERVAL)).await;

    // Verify peer2 is disconnected and banned
    let connected_peers = peer1.connected_peer_ids().await?;
    assert!(!connected_peers.contains(&peer2_id), "Peer2 should be disconnected after ban");

    let score = peer1.peer_score(peer2_id).await?.unwrap();
    let min_score = config_1.network_config().peer_config().score_config.min_score;
    assert_eq!(score, min_score, "Peer2 should have ban-level score");

    // Now simulate a new epoch where peer2 is in the committee
    let committee: std::collections::HashSet<rayls_infrastructure_types::BlsPublicKey> =
        vec![*config_2.authority().as_ref().expect("authority").protocol_key()]
            .into_iter()
            .collect();

    // Send NewEpoch command to peer1
    let handle = peer1.clone();
    tokio::spawn(async move {
        handle
            .new_epoch(committee.clone(), Default::default(), committee)
            .await
            .expect("Failed to send NewEpoch command");
    })
    .await?;

    // Wait for unban to take effect
    tokio::time::sleep(Duration::from_secs(TEST_HEARTBEAT_INTERVAL)).await;

    // Verify peer2's score has improved and is no longer banned
    let score_after_epoch = peer1.peer_score(peer2_id).await?.unwrap();
    assert_eq!(
        score_after_epoch,
        config_1.network_config().peer_config().score_config.max_score,
        "Peer2 should have improved score after new epoch"
    );

    // peer2 should dial peer1 - but try dial to reconnecting peer2 and ignore `AlreadyConnectedErr`
    let _ = peer1.dial_by_bls(config_2.key_config().primary_public_key()).await;

    // Wait for connection to reestablish
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Verify connection reestablished
    let connected_peers_after = peer1.connected_peer_ids().await?;
    assert!(connected_peers_after.contains(&peer2_id), "Peer2 should be reconnected after unban");

    Ok(())
}

#[tokio::test]
async fn test_new_epoch_unbans_committee_member_ip() -> eyre::Result<()> {
    // Create multiple peers for this test
    let num_peers = NonZeroUsize::new(4).unwrap();
    let (mut target_peer, _, _) =
        create_test_peers::<TestWorkerRequest, TestWorkerResponse>(num_peers, None);

    // create new committee
    let (_, mut other_peers, _) =
        create_test_peers::<TestWorkerRequest, TestWorkerResponse>(num_peers, None);

    // Start target peer network
    let target_network = target_peer.network.take().expect("target network is some");
    tokio::spawn(async move {
        target_network.run().await.expect("network run failed!");
    });

    // Start listening
    target_peer.network_handle.start_listening(target_peer.config.primary_address()).await?;

    // Take peer1 and peer2 from other_peers
    let mut peer1 = other_peers.remove(0);
    let mut peer2 = other_peers.remove(0);

    // Start peer1 network
    let peer1_network = peer1.network.take().expect("peer1 network is some");
    let peer1_network_task = tokio::spawn(async move {
        peer1_network.run().await.expect("network run failed!");
    });

    peer1.network_handle.start_listening(peer1.config.primary_address()).await?;
    let peer1_id = peer1.network_handle.local_peer_id().await?;
    let peer1_addr = peer1.config.primary_address();

    // Start peer2 network - this will be our future committee member
    // Use the SAME multiaddr as peer1 to simulate same IP
    let peer2_network = peer2.network.take().expect("peer2 network is some");
    tokio::spawn(async move {
        peer2_network.run().await.expect("network run failed!");
    });

    // For peer2, multiaddr has the same IP as peer1 (127.0.0.1)
    let peer2_addr = peer2.config.primary_address();
    let peer2_id = peer2.network_handle.local_peer_id().await?;
    // join network so kad record is available
    peer2.network_handle.start_listening(peer2_addr.clone()).await?;
    peer2.network_handle.dial(peer1_id, peer1_addr.clone()).await?;

    // Connect target to peer1
    target_peer
        .network_handle
        .add_explicit_peer(
            peer1.config.key_config().primary_public_key(),
            peer1.config.primary_networkkey(),
            peer1.config.primary_address(),
        )
        .await?;
    target_peer.network_handle.dial_by_bls(peer1.config.key_config().primary_public_key()).await?;

    // Wait for connection to establish
    tokio::time::sleep(Duration::from_millis(TEST_HEARTBEAT_INTERVAL)).await;

    // Apply fatal penalty to peer1 - should ban it and its IP
    target_peer
        .network_handle
        .report_penalty(peer1.config.key_config().primary_public_key(), Penalty::Fatal)
        .await;

    // Wait for ban to take effect
    tokio::time::sleep(Duration::from_secs(TEST_HEARTBEAT_INTERVAL)).await;

    // Verify peer1 is disconnected and banned
    let connected_peers = target_peer.network_handle.connected_peer_ids().await?;
    assert!(!connected_peers.contains(&peer1_id), "Peer1 should be disconnected after ban");

    // shutdown peer1 network
    peer1_network_task.abort();

    // allow os to make port available again
    tokio::time::sleep(Duration::from_secs(TEST_HEARTBEAT_INTERVAL)).await;

    // Now simulate a new epoch where peer2 is in the committee with the same IP as banned peer1
    let committee: std::collections::HashSet<rayls_infrastructure_types::BlsPublicKey> =
        vec![*peer2.config.authority().as_ref().expect("authority").protocol_key()]
            .into_iter()
            .collect();

    target_peer.network_handle.new_epoch(committee.clone(), Default::default(), committee).await?;

    // wait for connection to establish
    tokio::time::sleep(Duration::from_secs(TEST_HEARTBEAT_INTERVAL)).await;

    // verify connection established with peer2
    let connected_peers_after = target_peer.network_handle.connected_peer_ids().await?;
    assert!(
        connected_peers_after.contains(&peer2_id),
        "Peer2 should be connected despite sharing IP with banned peer1"
    );

    Ok(())
}

#[tokio::test]
async fn test_new_epoch_handles_disconnecting_pending_ban() -> eyre::Result<()> {
    // Start with two peers
    let TestTypes { peer1, peer2, .. } =
        create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let NetworkPeer { config: config_1, network_handle: peer1, network, .. } = peer1;
    tokio::spawn(async move {
        network.run().await.expect("network run failed!");
    });

    let NetworkPeer { config: config_2, network_handle: peer2, network, .. } = peer2;
    tokio::spawn(async move {
        network.run().await.expect("network run failed!");
    });

    // Start swarm listening
    peer1.start_listening(config_1.primary_address()).await?;
    peer2.start_listening(config_2.primary_address()).await?;

    let peer2_id = peer2.local_peer_id().await?;

    let peer2_bls = config_2.key_config().primary_public_key();
    peer1
        .add_explicit_peer(
            peer2_bls,
            config_2.key_config().primary_network_public_key(),
            config_2.primary_address(),
        )
        .await?;
    // Connect peers
    peer1.dial_by_bls(peer2_bls).await?;

    // Wait for connection to establish
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Verify connection established
    let connected_peers = peer1.connected_peer_ids().await?;
    assert!(connected_peers.contains(&peer2_id), "Peer2 should be connected initially");

    // Apply severe penalties to put peer in a disconnecting state pending ban
    // We need to apply penalties but not enough to cause immediate ban
    // First apply medium penalties
    for _ in 0..3 {
        peer1.report_penalty(peer2_bls, Penalty::Medium).await;
    }

    // Then apply a severe penalty - should trigger disconnect pending ban
    peer1.report_penalty(peer2_bls, Penalty::Severe).await;

    // Wait for disconnect to begin but not complete
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Now simulate a new epoch where peer2 is in the committee
    let committee: std::collections::HashSet<rayls_infrastructure_types::BlsPublicKey> =
        vec![*config_2.authority().as_ref().expect("authority").protocol_key()]
            .into_iter()
            .collect();

    // Send NewEpoch command to peer1
    let handle = peer1.clone();
    tokio::spawn(async move {
        handle
            .new_epoch(committee.clone(), Default::default(), committee)
            .await
            .expect("Failed to send NewEpoch command");
    })
    .await?;

    // Wait for epoch processing
    tokio::time::sleep(Duration::from_secs(TEST_HEARTBEAT_INTERVAL)).await;

    // Verify peer2's score has improved and is trusted
    let score_after_epoch = peer1.peer_score(peer2_id).await?.unwrap();
    assert!(score_after_epoch > 0.0, "Peer2 should have a positive score after new epoch");

    // Try reconnecting peer2 if it was disconnected during the process
    if !peer1.connected_peer_ids().await?.contains(&peer2_id) {
        let dial_result = peer1.dial_by_bls(peer2_bls).await;
        assert!(dial_result.is_ok(), "Should be able to reconnect to peer2 after new epoch");

        // Wait for connection to reestablish
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // Verify connection is established
    let connected_peers_after = peer1.connected_peer_ids().await?;
    assert!(connected_peers_after.contains(&peer2_id), "Peer2 should be connected after new epoch");

    Ok(())
}

/// Test kad records available to new node joining the network.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn test_get_kad_records() -> eyre::Result<()> {
    // used later
    let num_network_peers = 5;

    // Set up multiple peers with the custom config
    let (mut target_peer, mut committee, _) =
        create_test_peers::<TestWorkerRequest, TestWorkerResponse>(
            NonZeroUsize::new(num_network_peers).unwrap(),
            None,
        );

    // spawn target network
    let target_network = target_peer.network.take().expect("target network is some");
    let id = target_peer.config.authority().as_ref().expect("authority").id();
    let target_peer_bls = target_peer.config.key_config().primary_public_key();
    let target_peer_net = target_peer.config.primary_networkkey();
    tokio::spawn(async move {
        let res = target_network.run().await;
        debug!(target: "network", ?id, ?res, "network shutdown");
    });

    // Start target peer listening
    let target_addr = target_peer.config.primary_address();
    target_peer.network_handle.start_listening(target_addr.clone()).await?;
    let target_peer_id: PeerId =
        target_peer.config.config().node_info.primary_network_key().clone().into();

    let mut peer_mapping = vec![(target_peer_bls, target_peer_net.clone(), target_addr.clone())];
    // Start other peers and connect them one by one to the target
    for peer in committee.iter_mut() {
        // spawn peer network
        let peer_network = peer.network.take().expect("peer network is some");
        let id = peer.config.authority().as_ref().expect("authority").id();
        tokio::spawn(async move {
            let res = peer_network.run().await;
            debug!(target: "network", ?id, ?res, "network shutdown");
        });

        let peer_addr = peer.config.primary_address();
        peer.network_handle.start_listening(peer_addr).await?;

        peer_mapping.push((
            peer.config.key_config().primary_public_key(),
            peer.config.key_config().primary_network_public_key(),
            peer.config.config().node_info.primary_network_address().clone(),
        ));

        // Connect to target
        peer.network_handle
            .add_trusted_peer_and_dial(
                target_peer_bls,
                target_peer_net.clone(),
                target_addr.clone(),
            )
            .await?;

        // Give time for connection to establish
        tokio::time::sleep(Duration::from_millis(100)).await;

        peer.network_handle
            .subscribe_with_publishers(TEST_TOPIC.into(), peer.config.committee_pub_keys())
            .await?;
    }

    // Allow time for heartbeats to happen
    tokio::time::sleep(Duration::from_secs(TEST_HEARTBEAT_INTERVAL)).await;

    // Check connected peers on target - should be limited based on config
    let connected_peers = target_peer.network_handle.connected_peer_ids().await?;

    // assert all peers connected (minus this node)
    assert_eq!(connected_peers.len(), num_network_peers - 1);

    // create non-validator peer
    let TestTypes { peer1, .. } = create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let NetworkPeer {
        config: nvv_config,
        network_handle: nvv,
        network,
        network_events: mut nvv_events,
        ..
    } = peer1;
    tokio::spawn(async move {
        network.run().await.expect("network run failed!");
    });

    nvv.start_listening(nvv_config.primary_address()).await?;
    // give time for listener to start
    tokio::time::sleep(Duration::from_millis(100)).await;

    // connect to target
    nvv.add_trusted_peer_and_dial(target_peer_bls, target_peer_net.clone(), target_addr.clone())
        .await?;
    // subscribe to topic
    // add target peer as authorized publisher
    nvv.subscribe_with_publishers(
        TEST_TOPIC.into(),
        vec![*target_peer.config.authority().as_ref().expect("authority").protocol_key()]
            .into_iter()
            .collect(),
    )
    .await?;

    // give time for connection to establish
    tokio::time::sleep(Duration::from_secs(TEST_HEARTBEAT_INTERVAL)).await;

    // find other committee members through kad
    let authorities: Vec<BlsPublicKey> =
        committee.iter().map(|peer| peer.config.key_config().primary_public_key()).collect();
    nvv.find_authorities(authorities.clone()).await?;

    // allow dial attempts to be made
    tokio::time::sleep(Duration::from_secs(TEST_HEARTBEAT_INTERVAL * 5)).await;

    // assert nvv is connected with other peers
    let connected = nvv.connected_peer_ids().await?;
    debug!(target: "network", ?connected, "nvv connected peers");
    assert!(connected.contains(&target_peer_id));
    for peer in committee.iter() {
        let id = peer.network_handle.local_peer_id().await?;
        debug!(target: "network", ?id, "checking connection for peer");
        assert!(connected.contains(&id));
    }

    // publish random batch
    let random_block = fixture_batch_with_transactions(10);
    let sealed_block = random_block.seal_slow();
    let expected_msg = Vec::from(&sealed_block);

    // assert gossip from disconnected target peer is received by nvv
    target_peer.network_handle.publish(TEST_TOPIC.into(), expected_msg.clone()).await?;

    // wait for gossip from disconnected peer
    match timeout(Duration::from_secs(5), nvv_events.recv()).await {
        Ok(Some(NetworkEvent::Gossip(msg, _))) => {
            let GossipMessage { source, data, .. } = msg;
            assert_eq!(source, Some(target_peer_id));
            assert_eq!(data, expected_msg);
        }
        Ok(None) => return Err(eyre!("Channel closed without receiving event")),
        Err(_) => return Err(eyre!("Timeout waiting for peer exchange event")),
        e => return Err(eyre!("wrong event type: {:?}", e)),
    }

    Ok(())
}

#[tokio::test]
async fn test_node_record_validation() {
    let TestTypes { peer1, peer2, .. } =
        create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let network = peer1.network;

    // Create a kad::Record with correct publisher
    let mut peer_record = network.get_peer_record();
    assert!(network.peer_record_valid(&peer_record).is_some());
    assert!(peer2.network.peer_record_valid(&peer_record).is_some());

    // assert no publisher fails
    peer_record.publisher = None;
    // assert invalid peer record rejected with no publisher
    assert!(network.peer_record_valid(&peer_record).is_none());

    // assert publisher mismatch fails
    peer_record.publisher = Some(*peer2.network.swarm.local_peer_id());
    assert!(network.peer_record_valid(&peer_record).is_none());
}

#[tokio::test]
async fn test_newer_kad_record_replaced() -> eyre::Result<()> {
    let TestTypes { peer1, mut peer2, .. } =
        create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let mut network = peer1.network;
    // peer2 is a registered validator, so its records are stored
    network.swarm.behaviour_mut().peer_manager.set_registered_validators(
        std::collections::HashSet::from([peer2.config.key_config().primary_public_key()]),
    );
    let peer2_new_record = peer2.network.get_peer_record();
    // create valid peer2 record with old timestamp
    let mut peer2_info = peer2.network.node_record.info.clone();
    // timestamp in the past
    peer2_info.timestamp = now() - 10_000;
    // sign record
    let signature = peer2.config.key_config().request_signature_direct(&encode(&peer2_info));
    let old_record = NodeRecord { info: peer2_info, signature };
    // assert old record is valid
    let peer2_pubkey = peer2.config.key_config().primary_public_key();
    assert!(old_record.clone().verify(&peer2_pubkey).is_ok());
    // store with peer2 to generate old kad record
    peer2.network.node_record = old_record;
    let old_kad_record = peer2.network.get_peer_record();
    // put old record in store
    network.swarm.behaviour_mut().kademlia.store_mut().put(old_kad_record.clone())?;
    // assert kad store is old
    let store_record = network
        .swarm
        .behaviour_mut()
        .kademlia
        .store_mut()
        .get(&peer2_new_record.key)
        .expect("peer2 record in local kad store");
    assert_eq!(old_kad_record, *store_record);

    // process new put request with newer record
    network.process_kad_put_request(*peer2.network.swarm.local_peer_id(), peer2_new_record.clone());
    // assert kad store is updated
    let store_record = network
        .swarm
        .behaviour_mut()
        .kademlia
        .store_mut()
        .get(&peer2_new_record.key)
        .expect("peer2 record in local kad store");
    assert_eq!(*store_record, peer2_new_record);

    Ok(())
}

/// `verify_gossip` accepts only a bound publisher on the topic's list, ignores (no forward, no
/// penalty) a publisher that is unbound or off the list, and still rejects an oversize message.
#[tokio::test]
async fn test_verify_gossip_ignores_unlisted_publisher_and_rejects_oversize() -> eyre::Result<()> {
    let TestTypes { peer1, peer2, .. } =
        create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let mut network = peer1.network;
    let topic = TopicHash::from_raw(TEST_TOPIC);
    let message = |source: Option<PeerId>, data: Vec<u8>| GossipMessage {
        source,
        data,
        sequence_number: Some(1),
        topic: topic.clone(),
    };

    // peer2 is bound (its record arrived over its own connection) but not on the list yet
    let peer2_bls = peer2.config.key_config().primary_public_key();
    let peer2_net = peer2.config.primary_networkkey();
    let peer2_id: PeerId = peer2_net.clone().into();
    network.swarm.behaviour_mut().peer_manager.add_known_peer(
        peer2_bls,
        NetworkInfo { pubkey: peer2_net, multiaddrs: vec![], timestamp: now() },
    );
    network.authorized_publishers.insert(TEST_TOPIC.into(), Some(HashSet::new()));
    assert_eq!(
        network.verify_gossip(&message(Some(peer2_id), vec![1])),
        GossipAcceptance::Ignore,
        "a bound publisher off the list is ignored, not rejected"
    );

    // an unbound peer id, whatever the list says
    network.authorized_publishers.insert(TEST_TOPIC.into(), Some([peer2_bls].into()));
    assert_eq!(
        network.verify_gossip(&message(Some(PeerId::random()), vec![1])),
        GossipAcceptance::Ignore,
        "an unbound publisher is ignored"
    );

    // bound and listed
    assert_eq!(network.verify_gossip(&message(Some(peer2_id), vec![1])), GossipAcceptance::Accept);

    // an open topic (subscribed, no list) accepts an unbound publisher: the node-level
    // consensus-output subscribe relies on this until the first epoch installs its list
    network.authorized_publishers.insert(TEST_TOPIC.into(), None);
    assert_eq!(
        network.verify_gossip(&message(Some(PeerId::random()), vec![1])),
        GossipAcceptance::Accept
    );

    // a topic this node has no entry for at all: ignored unless the source is a known validator
    network.authorized_publishers.remove(TEST_TOPIC);
    assert_eq!(
        network.verify_gossip(&message(Some(peer2_id), vec![1])),
        GossipAcceptance::Ignore,
        "no entry for the topic and the source is not a committee peer"
    );
    network.authorized_publishers.insert(TEST_TOPIC.into(), Some([peer2_bls].into()));

    // an oversize message is the message's own fault and is still rejected
    let oversize = vec![0u8; network.config.max_gossip_message_size + 1];
    assert_eq!(network.verify_gossip(&message(Some(peer2_id), oversize)), GossipAcceptance::Reject);

    Ok(())
}

/// A replayed or stale record must be deduped before the signature verify: an invalid
/// signature on a duplicate is never examined, so it must not earn a penalty. A verify-first
/// ordering would trip the invalid-record penalty and ban an honest peer for a stale replay.
#[tokio::test]
async fn test_kad_put_stale_duplicate_deduped_before_signature_verify() -> eyre::Result<()> {
    let TestTypes { peer1, mut peer2, .. } =
        create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let mut network = peer1.network;

    // store peer2's valid record
    let valid_record = peer2.network.get_peer_record();
    network.swarm.behaviour_mut().kademlia.store_mut().put(valid_record.clone())?;

    // craft a stale duplicate (older timestamp) with a garbage signature
    let mut stale_info = peer2.network.node_record.info.clone();
    stale_info.timestamp = now() - 10_000;
    let garbage_signature = peer2.config.key_config().request_signature_direct(&encode(&"garbage"));
    peer2.network.node_record = NodeRecord { info: stale_info, signature: garbage_signature };
    let stale_record = peer2.network.get_peer_record();

    let peer2_id = *peer2.network.swarm.local_peer_id();
    network.process_kad_put_request(peer2_id, stale_record);

    // the stored record is untouched and the sender is not penalized for a signature
    // that was never checked
    let store_record = network
        .swarm
        .behaviour_mut()
        .kademlia
        .store_mut()
        .get(&valid_record.key)
        .expect("peer2 record in local kad store");
    assert_eq!(*store_record, valid_record);
    assert!(
        !network.swarm.behaviour().peer_manager.peer_banned(&peer2_id),
        "stale duplicate must be dropped by the dedup, not verified and penalized"
    );

    Ok(())
}

/// Puts beyond the per-peer fixed-window budget are dropped before any per-record work,
/// so a flood cannot push a fresh record into the store once the window is exhausted.
#[tokio::test]
async fn test_kad_put_budget_drops_flood() -> eyre::Result<()> {
    let TestTypes { peer1, mut peer2, .. } =
        create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let mut network = peer1.network;
    let peer2_id = *peer2.network.swarm.local_peer_id();

    // store an old-but-valid record for peer2
    let mut old_info = peer2.network.node_record.info.clone();
    old_info.timestamp = now() - 10_000;
    let signature = peer2.config.key_config().request_signature_direct(&encode(&old_info));
    peer2.network.node_record = NodeRecord { info: old_info, signature };
    let old_record = peer2.network.get_peer_record();
    network.swarm.behaviour_mut().kademlia.store_mut().put(old_record.clone())?;

    // exhaust the budget with duplicate puts (each is deduped but still counted)
    for _ in 0..crate::consensus::kad::kad_put_budget_max() {
        network.process_kad_put_request(peer2_id, old_record.clone());
    }

    // a genuinely newer, validly signed record now arrives - over budget, so it is dropped
    let mut fresh_info = peer2.network.node_record.info.clone();
    fresh_info.timestamp = now();
    let signature = peer2.config.key_config().request_signature_direct(&encode(&fresh_info));
    peer2.network.node_record = NodeRecord { info: fresh_info, signature };
    let fresh_record = peer2.network.get_peer_record();
    network.process_kad_put_request(peer2_id, fresh_record.clone());

    let store_record = network
        .swarm
        .behaviour_mut()
        .kademlia
        .store_mut()
        .get(&old_record.key)
        .expect("peer2 record in local kad store");
    assert_eq!(*store_record, old_record, "over-budget put must not reach the store");
    assert!(
        !network.swarm.behaviour().peer_manager.peer_banned(&peer2_id),
        "over-budget puts are dropped, never penalized"
    );

    Ok(())
}

/// FIND-025 Path A: AddProvider store exhaustion must not propagate a fatal error.
///
/// Pre-fill the provider table to capacity, then verify that an overflow AddProvider
/// event returns Ok, does not store the record, and does not crash the node.
#[tokio::test]
async fn test_kad_provider_store_exhaustion_does_not_propagate_error() -> eyre::Result<()> {
    use libp2p::kad::store::MemoryStoreConfig;

    let TestTypes { peer1, .. } = create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let mut network = peer1.network;

    let max_provided_keys = MemoryStoreConfig::default().max_provided_keys;

    // fill provider store to capacity with unique keys
    let store = network.swarm.behaviour_mut().kademlia.store_mut();
    for i in 0..max_provided_keys {
        let key = RecordKey::new(&i.to_be_bytes());
        let record =
            ProviderRecord { key, provider: PeerId::random(), expires: None, addresses: vec![] };
        store.add_provider(record)?;
    }

    // build an overflow AddProvider event
    let overflow_key = RecordKey::new(&max_provided_keys.to_be_bytes());
    let overflow_peer = PeerId::random();
    let overflow_record = ProviderRecord {
        key: overflow_key.clone(),
        provider: overflow_peer,
        expires: None,
        addresses: vec![],
    };
    let event = kad::Event::InboundRequest {
        request: kad::InboundRequest::AddProvider { record: Some(overflow_record) },
    };

    // before the fix this returned Err(StoreKademliaRecord) causing node shutdown.
    // the fix catches the store error locally - must return Ok.
    let result = network.process_kad_event(event);
    assert!(result.is_ok(), "provider store overflow must not propagate fatal error");

    // verify the overflow record was not added
    let providers = network.swarm.behaviour_mut().kademlia.store_mut().providers(&overflow_key);
    assert!(providers.is_empty(), "overflow provider record must not be stored");

    Ok(())
}

/// A foreign inbound AddProvider record must not be stored.
///
/// Rayls discovers peers with `get_record` on the BLS key and never calls `get_providers`, so a
/// stored provider record is never read - it only grows an unbounded, never-queried table that
/// takes unsigned writes from any non-banned peer. The handler drops foreign provider records
/// rather than persist them.
#[tokio::test]
async fn test_kad_foreign_provider_record_is_not_stored() -> eyre::Result<()> {
    let TestTypes { peer1, .. } = create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let mut network = peer1.network;

    let key = RecordKey::new(b"foreign-provided-key");
    let record = ProviderRecord {
        key: key.clone(),
        provider: PeerId::random(),
        expires: None,
        addresses: vec![],
    };

    let event = kad::Event::InboundRequest {
        request: kad::InboundRequest::AddProvider { record: Some(record) },
    };

    let result = network.process_kad_event(event);
    assert!(result.is_ok(), "processing an inbound provider record must not error");

    let providers = network.swarm.behaviour_mut().kademlia.store_mut().providers(&key);
    assert!(providers.is_empty(), "foreign provider record must not be stored");

    Ok(())
}

/// A peer-exchange disconnect whose request fails must not orphan its tracked ack.
///
/// A PX disconnect is recorded in both `pending_px_disconnects` and `outbound_requests`. The
/// expected outcome is an `OutboundFailure` (the node is dropping the peer), and that arm must
/// clear the entry from BOTH maps - otherwise the `outbound_requests` ack lingers until the
/// periodic sweep, one leaked entry per PX-disconnect.
#[tokio::test]
async fn test_px_disconnect_failure_clears_outbound_request() -> eyre::Result<()> {
    use crate::peers::{PeerEvent, PeerExchangeMap};
    use libp2p::{
        request_response::{Event as ReqResEvent, OutboundFailure},
        swarm::ConnectionId,
    };

    let TestTypes { peer1, .. } = create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let mut network = peer1.network;

    let peer_id = PeerId::random();

    // drive a PX disconnect: inserts into pending_px_disconnects AND outbound_requests
    network.process_peer_manager_event(PeerEvent::DisconnectPeerX(
        peer_id,
        PeerExchangeMap(std::collections::HashMap::new()),
    ))?;

    let request_id = *network
        .pending_px_disconnects
        .keys()
        .next()
        .expect("px disconnect registered a pending request");
    assert!(
        network.outbound_requests.contains_key(&(peer_id, request_id)),
        "precondition: px request is tracked in outbound_requests"
    );

    // the px request fails - the expected path, since the node is dropping the peer
    let event = ReqResEvent::OutboundFailure {
        peer: peer_id,
        request_id,
        error: OutboundFailure::ConnectionClosed,
        connection_id: ConnectionId::new_unchecked(0),
    };
    network.process_reqres_event(event)?;

    assert!(
        !network.outbound_requests.contains_key(&(peer_id, request_id)),
        "px outbound failure must clear the tracked ack, not orphan it"
    );

    Ok(())
}

/// Streams open with `V1Lazy` (#482), so gossipsub no longer reports a peer without a gossip
/// protocol. The protocol list from identify does that job: a peer that lists the relay hop
/// protocol, or no `/meshsub/` name, is taken out of kad. A node of ours stays. The claim gives
/// no relay status.
#[tokio::test]
async fn test_identify_keeps_relays_and_peers_without_gossip_out_of_kad() -> eyre::Result<()> {
    use libp2p::{identify, identity::Keypair, swarm::ConnectionId, StreamProtocol};

    let TestTypes { peer1, .. } = create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let mut network = peer1.network;

    let in_kad = |network: &mut ConsensusNetwork<_, _, _, _>, peer: PeerId| {
        network
            .swarm
            .behaviour_mut()
            .kademlia
            .kbuckets()
            .any(|bucket| bucket.iter().any(|entry| *entry.node.key.preimage() == peer))
    };
    let received = |key: &Keypair, protocols: &[&'static str]| identify::Event::Received {
        connection_id: ConnectionId::new_unchecked(0),
        peer_id: key.public().to_peer_id(),
        info: identify::Info {
            public_key: key.public(),
            protocol_version: "test".to_string(),
            agent_version: "test".to_string(),
            listen_addrs: vec![],
            protocols: protocols.iter().map(|p| StreamProtocol::new(p)).collect(),
            observed_addr: "/ip4/127.0.0.1/udp/1/quic-v1".parse().expect("multiaddr"),
            signed_peer_record: None,
        },
    };

    // a relay server: hop protocol and identify, no gossip
    let relay_key = Keypair::generate_ed25519();
    let relay = relay_key.public().to_peer_id();
    // says it is a relay and also lists gossip: the hop protocol alone decides
    let relay_with_gossip_key = Keypair::generate_ed25519();
    let relay_with_gossip = relay_with_gossip_key.public().to_peer_id();
    // neither a relay nor a node of ours
    let stranger_key = Keypair::generate_ed25519();
    let stranger = stranger_key.public().to_peer_id();
    // a node of ours: gossip, and the relay client's stop protocol (not hop)
    let node_key = Keypair::generate_ed25519();
    let node = node_key.public().to_peer_id();

    for peer in [relay, relay_with_gossip, stranger, node] {
        let addr: Multiaddr = "/ip4/127.0.0.1/udp/9000/quic-v1".parse()?;
        network.swarm.behaviour_mut().kademlia.add_address(&peer, addr);
        assert!(in_kad(&mut network, peer), "precondition: peer is in kad");
    }

    let hop = "/libp2p/circuit/relay/0.2.0/hop";
    let stop = "/libp2p/circuit/relay/0.2.0/stop";
    network.process_identify_event(received(&relay_key, &[hop, "/ipfs/id/1.0.0"]));
    network.process_identify_event(received(&relay_with_gossip_key, &[hop, "/meshsub/1.3.0"]));
    network.process_identify_event(received(&stranger_key, &["/ipfs/id/1.0.0"]));
    network.process_identify_event(received(
        &node_key,
        &["/meshsub/1.3.0", "/rayls-network/0.0.0", stop, "/ipfs/id/1.0.0"],
    ));

    assert!(!in_kad(&mut network, relay), "a relay must leave kad");
    assert!(!in_kad(&mut network, relay_with_gossip), "the hop protocol alone must decide");
    assert!(!in_kad(&mut network, stranger), "a peer without a gossip protocol must leave kad");
    assert!(in_kad(&mut network, node), "a node of ours must stay in kad");

    // the claim is not evidence: none of them became a relay for the peer manager
    for peer in [relay, relay_with_gossip, stranger, node] {
        assert!(
            !network.swarm.behaviour().peer_manager.is_relay(&peer),
            "identify must not grant relay status"
        );
    }

    Ok(())
}

/// FIND-025 Path B: PutRecord store exhaustion must not propagate a fatal error.
///
/// Pre-fill the record store to capacity, then submit a valid BLS-signed PutRecord for a
/// registered key. The event returns Ok and the record is not stored. A third party's copy
/// still yields dial hints for the registered key (this node dials it, and a successful store
/// would have admitted the same hints) but binds no peer id; the peer's own put over its own
/// connection binds it: the handshake is the proof, and a full store must never cost a
/// validator its reachability.
#[tokio::test]
async fn test_kad_record_store_exhaustion_does_not_propagate_error() -> eyre::Result<()> {
    use libp2p::kad::store::MemoryStoreConfig;

    let TestTypes { peer1, peer2, .. } =
        create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let mut network = peer1.network;
    network.swarm.behaviour_mut().peer_manager.set_registered_validators(
        std::collections::HashSet::from([peer2.config.key_config().primary_public_key()]),
    );

    let max_records = MemoryStoreConfig::default().max_records;

    // fill record store to capacity with unique records
    let store = network.swarm.behaviour_mut().kademlia.store_mut();
    for i in 0..max_records {
        let record = kad::Record {
            key: RecordKey::new(&i.to_be_bytes()),
            value: vec![0u8; 8],
            publisher: Some(PeerId::random()),
            expires: None,
        };
        store.put(record)?;
    }

    // create a valid BLS-signed record from peer2
    let peer2_record = peer2.network.get_peer_record();
    let peer2_peer_id = *peer2.network.swarm.local_peer_id();
    let peer2_bls_key = peer2.config.key_config().primary_public_key();

    // a third node replicates peer2's record while the store is full
    // (process_kad_event wraps this but requires a ConnectionId we can't construct)
    let relayer = PeerId::random();
    network.process_kad_put_request(relayer, peer2_record.clone());

    // verify the overflow record was not stored
    let stored = network.swarm.behaviour_mut().kademlia.store_mut().get(&peer2_record.key);
    assert!(stored.is_none(), "overflow record must not be stored");

    // the registered key gets dial hints from the relayed copy, but no binding: the relayer
    // proved who delivered the record, not who owns the network key inside
    let known = network.swarm.behaviour().peer_manager.auth_to_peer(peer2_bls_key);
    assert!(known.is_some(), "a registered key's addresses are hints even when not stored");
    assert_eq!(network.swarm.behaviour().peer_manager.peer_to_bls(&peer2_peer_id), None);
    assert!(
        !network.swarm.behaviour().peer_manager.peer_banned(&relayer),
        "a full store is this node's capacity, not the deliverer's fault"
    );

    // peer2's own put over its own connection: still not stored, but bound
    network.process_kad_put_request(peer2_peer_id, peer2_record.clone());
    let stored = network.swarm.behaviour_mut().kademlia.store_mut().get(&peer2_record.key);
    assert!(stored.is_none(), "overflow record must not be stored");
    assert_eq!(
        network.swarm.behaviour().peer_manager.peer_to_bls(&peer2_peer_id),
        Some(peer2_bls_key),
        "an owner-delivered record binds regardless of store capacity"
    );

    Ok(())
}

/// `load_known_peers_from_kad_store` rehydrates the in-memory BLS map from persistent
/// records at startup, so a restarted node does not need to wait for peer re-PUTs to
/// route gossip.
#[tokio::test]
async fn test_load_known_peers_from_kad_store_rehydrates_after_restart() -> eyre::Result<()> {
    let TestTypes { peer1, peer2, .. } =
        create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let mut network = peer1.network;

    let peer2_record = peer2.network.get_peer_record();
    let peer2_bls_key = peer2.config.key_config().primary_public_key();

    // seed peer2's signed record directly into the kad store, simulating the persistent
    // state inherited from a prior boot. Bypass process_kad_put_request so peer_manager
    // never learns the mapping.
    network.swarm.behaviour_mut().kademlia.store_mut().put(peer2_record.clone())?;
    assert!(
        network.swarm.behaviour().peer_manager.auth_to_peer(peer2_bls_key).is_none(),
        "peer2 should be cold in known_peers before rehydration"
    );

    network.load_known_peers_from_kad_store();

    let known = network.swarm.behaviour().peer_manager.auth_to_peer(peer2_bls_key);
    assert!(known.is_some(), "peer2 mapping must be present after rehydration");

    Ok(())
}

/// `load_known_peers_from_kad_store` must skip the local node's own record so the node
/// never registers itself as a peer.
#[tokio::test]
async fn test_load_known_peers_from_kad_store_skips_self() -> eyre::Result<()> {
    let TestTypes { peer1, .. } = create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let mut network = peer1.network;

    let self_record = network.get_peer_record();
    let self_bls_key = peer1.config.key_config().primary_public_key();
    network.swarm.behaviour_mut().kademlia.store_mut().put(self_record)?;

    network.load_known_peers_from_kad_store();

    let known = network.swarm.behaviour().peer_manager.auth_to_peer(self_bls_key);
    assert!(known.is_none(), "rehydration must not add the local node to its own known_peers");

    Ok(())
}

/// The isolated-observer case end to end: the persisted store holds a validator's signed record
/// advertising `/ip4/0.0.0.0`, the preload puts it in `known_peers` with its real timestamp, and
/// the committee.yaml entry (timestamp 0) arrives after it. The record stays the newest entry,
/// yet the node dials the configured address: the unspecified one is dropped, and the configured
/// address is dialed alongside whatever the record says.
#[tokio::test]
async fn test_preloaded_unspecified_record_dials_configured_addr() -> eyre::Result<()> {
    let TestTypes { peer1, peer2, .. } =
        create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let mut network = peer1.network;

    let peer2_bls = peer2.config.key_config().primary_public_key();
    let peer2_netkey = peer2.network.node_record.info.pubkey.clone();
    let peer2_id: PeerId = peer2_netkey.clone().into();

    // peer2 published its listen address: a valid, signed record naming 0.0.0.0
    let unspecified: Multiaddr = "/ip4/0.0.0.0/udp/49101/quic-v1".parse()?;
    let record = NodeRecord::build(peer2_netkey.clone(), unspecified, |data| {
        peer2.config.key_config().request_signature_direct(data)
    });
    let record_ts = record.info.timestamp;
    network.swarm.behaviour_mut().kademlia.store_mut().put(kad::Record {
        key: kad::RecordKey::new(&peer2_bls),
        value: encode(&record),
        publisher: Some(peer2_id),
        expires: None,
    })?;

    // restart: the preload lands first, then the committee.yaml bootstrap entry
    network.load_known_peers_from_kad_store();
    let configured: Multiaddr = "/ip4/184.32.201.190/udp/49101/quic-v1".parse()?;
    network.swarm.behaviour_mut().peer_manager.add_configured_peer(
        peer2_bls,
        NetworkInfo { pubkey: peer2_netkey, multiaddrs: vec![configured.clone()], timestamp: 0 },
    );

    let peer_manager = &network.swarm.behaviour().peer_manager;
    assert_eq!(
        peer_manager.known_peer_timestamp(&peer2_bls),
        Some(record_ts),
        "the signed record still outranks the configured entry"
    );
    assert_eq!(
        peer_manager.auth_to_peer(peer2_bls),
        Some((peer2_id, vec![configured])),
        "the node dials the configured address, never 0.0.0.0"
    );

    Ok(())
}

/// A re-PUT of an already-stored record (same or older timestamp) is classified as
/// `OldRecord` by the freshness check; the refresh branch must still populate
/// `known_peerids` so a restarted node recovers BLS routing without waiting for peers
/// to bump their timestamps.
#[tokio::test]
async fn test_kad_put_request_refreshes_known_peers_on_duplicate() -> eyre::Result<()> {
    let TestTypes { peer1, peer2, .. } =
        create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let mut network = peer1.network;

    let peer2_record = peer2.network.get_peer_record();
    let peer2_peer_id = *peer2.network.swarm.local_peer_id();
    let peer2_bls_key = peer2.config.key_config().primary_public_key();

    // simulate a restart: kad store carries peer2's record from a prior boot,
    // but known_peerids is cold (process_kad_put_request was never called).
    network.swarm.behaviour_mut().kademlia.store_mut().put(peer2_record.clone())?;
    assert!(
        network.swarm.behaviour().peer_manager.auth_to_peer(peer2_bls_key).is_none(),
        "known_peers must be cold before the OldRecord refresh"
    );

    // peer2 re-publishes the record. Same timestamp -> freshness check fails -> the
    // OldRecord refresh branch is the only path that can repopulate the mapping.
    network.process_kad_put_request(peer2_peer_id, peer2_record.clone());

    let known = network.swarm.behaviour().peer_manager.auth_to_peer(peer2_bls_key);
    assert!(known.is_some(), "OldRecord branch must refresh known_peers after restart");

    Ok(())
}

/// Only registered validators' records enter the kad store. An unregistered key (an observer,
/// or an attacker minting keys) is never stored: delivered by its owner it binds the peer id
/// for the life of the connection and nothing more, delivered by anyone else it is dropped.
/// So the store cannot be filled by signing keys, and an observer is reachable without costing
/// the store a slot.
#[tokio::test]
async fn test_kad_put_unregistered_key_binds_owner_without_storing() -> eyre::Result<()> {
    let TestTypes { peer1, mut peer2, .. } =
        create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let mut network = peer1.network;
    assert!(
        !network
            .swarm
            .behaviour()
            .peer_manager
            .is_registered(&peer2.config.key_config().primary_public_key()),
        "peer2 must start unregistered"
    );

    let peer2_record = peer2.network.get_peer_record();
    let peer2_id = *peer2.network.swarm.local_peer_id();
    let peer2_bls = peer2.config.key_config().primary_public_key();

    // replicated by a third node: not stored, not known
    network.process_kad_put_request(PeerId::random(), peer2_record.clone());
    assert!(network.swarm.behaviour_mut().kademlia.store_mut().get(&peer2_record.key).is_none());
    assert!(network.swarm.behaviour().peer_manager.auth_to_peer(peer2_bls).is_none());

    // delivered by peer2 itself: still not stored, but bound
    network.process_kad_put_request(peer2_id, peer2_record.clone());
    assert!(network.swarm.behaviour_mut().kademlia.store_mut().get(&peer2_record.key).is_none());
    assert_eq!(network.swarm.behaviour().peer_manager.peer_to_bls(&peer2_id), Some(peer2_bls));
    assert_eq!(
        network.swarm.behaviour().peer_manager.bound_auth_to_peer(peer2_bls),
        Some(peer2_id)
    );

    // once registered (the next epoch's `NewEpoch`), the same record is stored
    network
        .swarm
        .behaviour_mut()
        .peer_manager
        .set_registered_validators(std::collections::HashSet::from([peer2_bls]));
    let mut newer_info = peer2.network.node_record.info.clone();
    newer_info.timestamp = now() + 1;
    let signature = peer2.config.key_config().request_signature_direct(&encode(&newer_info));
    peer2.network.node_record = NodeRecord { info: newer_info, signature };
    let newer_record = peer2.network.get_peer_record();
    network.process_kad_put_request(peer2_id, newer_record.clone());
    assert_eq!(
        network.swarm.behaviour_mut().kademlia.store_mut().get(&newer_record.key).as_deref(),
        Some(&newer_record)
    );

    Ok(())
}

/// A record put by anyone other than the peer it is about is stored and yields dial addresses,
/// but binds no peer id: the put's connection proves who delivered it, not who owns the network
/// key inside. The peer's own put over its own connection is what binds. Against the re-mapping
/// attack this means an attacker's record naming the victim's network key, however valid, can
/// neither bind the victim's peer id to the attacker's BLS key nor make the victim the target of
/// the attacker's penalties.
#[tokio::test]
async fn test_kad_put_binds_peer_id_only_when_delivered_by_its_owner() -> eyre::Result<()> {
    let TestTypes { peer1, peer2, .. } =
        create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let mut network = peer1.network;

    let peer2_record = peer2.network.get_peer_record();
    let peer2_id = *peer2.network.swarm.local_peer_id();
    let peer2_bls = peer2.config.key_config().primary_public_key();
    let relayer = PeerId::random();
    // peer2 is a registered validator, so third-party copies of its record are stored
    network
        .swarm
        .behaviour_mut()
        .peer_manager
        .set_registered_validators(std::collections::HashSet::from([peer2_bls]));

    // peer2's genuine record, replicated by a third node: addresses yes, binding no
    network.process_kad_put_request(relayer, peer2_record.clone());
    assert!(network.swarm.behaviour().peer_manager.auth_to_peer(peer2_bls).is_some());
    assert_eq!(network.swarm.behaviour().peer_manager.peer_to_bls(&peer2_id), None);
    assert_eq!(network.swarm.behaviour().peer_manager.bound_auth_to_peer(peer2_bls), None);

    // the same record pushed by peer2 itself (a duplicate, so via the refresh branch): bound
    network.process_kad_put_request(peer2_id, peer2_record);
    assert_eq!(network.swarm.behaviour().peer_manager.peer_to_bls(&peer2_id), Some(peer2_bls));
    assert_eq!(
        network.swarm.behaviour().peer_manager.bound_auth_to_peer(peer2_bls),
        Some(peer2_id)
    );

    // the attack: a record under the attacker's BLS key naming peer2's network key, delivered
    // by the attacker with the publisher field set to peer2 (libp2p does not authenticate it)
    let attacker = rayls_infrastructure_config::KeyConfig::new_with_testing_key(
        rayls_infrastructure_types::BlsKeypair::generate(&mut rand::rng()),
    );
    let attacker_id: PeerId = attacker.primary_network_public_key().into();
    let mut forged_info = peer2.network.node_record.info.clone();
    forged_info.timestamp = now() + 1;
    let signature = attacker.request_signature_direct(&encode(&forged_info));
    let forged = kad::Record {
        key: RecordKey::new(&attacker.primary_public_key()),
        value: encode(&NodeRecord { info: forged_info, signature }),
        publisher: Some(peer2_id),
        expires: None,
    };
    network.process_kad_put_request(attacker_id, forged);
    assert_eq!(
        network.swarm.behaviour().peer_manager.peer_to_bls(&peer2_id),
        Some(peer2_bls),
        "peer2's binding must survive a third-party record naming its network key"
    );
    // the attacker never connected as itself, so nothing of its was ever attributed to its key
    // and there is no connection to punish; it certainly must not resolve to peer2
    assert_eq!(
        network.swarm.behaviour().peer_manager.bound_auth_to_peer(attacker.primary_public_key()),
        None,
    );

    // once the attacker has pushed its genuine record over its own connection, a penalty for
    // its key lands there, however many records it publishes naming other peers. It has to be
    // newer than the forgery: the attacker's own newer forged record shadows an older genuine
    // one in the store, which is the attacker's problem, not ours.
    let genuine_info = NetworkInfo {
        pubkey: attacker.primary_network_public_key(),
        multiaddrs: vec![create_multiaddr(None)],
        timestamp: now() + 2,
    };
    let signature = attacker.request_signature_direct(&encode(&genuine_info));
    let genuine = NodeRecord { info: genuine_info, signature };
    network.process_kad_put_request(
        attacker_id,
        kad::Record {
            key: RecordKey::new(&attacker.primary_public_key()),
            value: encode(&genuine),
            publisher: Some(attacker_id),
            expires: None,
        },
    );
    assert_eq!(
        network.swarm.behaviour().peer_manager.bound_auth_to_peer(attacker.primary_public_key()),
        Some(attacker_id),
        "a penalty for the attacker's key must land on the attacker's own connection"
    );
    Ok(())
}

#[tokio::test]
async fn test_connected_peers_count_double_decrement() -> eyre::Result<()> {
    // Demonstrates the connected_peers_count gauge double-decrement bug:
    //
    // When the peer manager initiates a disconnect (via DisconnectPeer/DisconnectPeerX event),
    // the gauge is decremented in the event handler. Then the swarm closes the connection,
    // which triggers PeerDisconnected, decrementing the gauge again. For fatal penalties,
    // a third Banned event also decrements the gauge.
    //
    // Expected (symmetric): inc on connect, dec on disconnect -> gauge returns to 0.
    // Actual (buggy):       inc on connect, 2-3 decs on disconnect -> gauge goes negative.

    let TestTypes { peer1, peer2, .. } =
        create_test_types::<TestPrimaryRequest, TestPrimaryResponse>();

    let peer1_metrics = peer1.network_metrics.clone();
    let NetworkPeer {
        config: config_1, network_handle: peer1_handle, network: peer1_network, ..
    } = peer1;
    tokio::spawn(async move {
        peer1_network.run().await.expect("peer1 network run failed!");
    });

    let NetworkPeer {
        config: config_2, network_handle: peer2_handle, network: peer2_network, ..
    } = peer2;
    tokio::spawn(async move {
        peer2_network.run().await.expect("peer2 network run failed!");
    });

    // Start listening
    peer1_handle.start_listening(config_1.primary_address()).await?;
    peer2_handle.start_listening(config_2.primary_address()).await?;

    let peer2_id = peer2_handle.local_peer_id().await?;
    let peer2_addr = peer2_handle.listeners().await?.first().expect("peer2 listen addr").clone();

    // Connect peer1 -> peer2
    peer1_handle
        .add_explicit_peer(
            config_2.key_config().primary_public_key(),
            config_2.key_config().primary_network_public_key(),
            peer2_addr.clone(),
        )
        .await?;
    peer1_handle.dial_by_bls(config_2.key_config().primary_public_key()).await?;

    // Wait for connection to establish
    tokio::time::sleep(Duration::from_millis(200)).await;

    // Verify connection
    let connected = peer1_handle.connected_peer_ids().await?;
    assert!(connected.contains(&peer2_id), "peer2 should be connected to peer1");

    // Check gauge after connection: should be 1
    let gauge = peer1_metrics.connected_peers_count.with_label_values(&["primary"]);
    assert_eq!(gauge.get(), 1, "gauge should be 1 after one peer connects");

    // Apply fatal penalty - this triggers:
    //   PeerManager -> DisconnectPeer event
    //   ConnectionClosed -> PeerDisconnected event
    //   AllPeers.register_disconnected -> Ban -> Banned event
    peer1_handle.report_penalty(config_2.key_config().primary_public_key(), Penalty::Fatal).await;

    // Wait for all disconnect events to propagate
    tokio::time::sleep(Duration::from_secs(TEST_HEARTBEAT_INTERVAL * 2)).await;

    // Verify peer is disconnected
    let connected = peer1_handle.connected_peer_ids().await?;
    assert!(!connected.contains(&peer2_id), "peer2 should be disconnected after fatal penalty");

    // The gauge should be 0 - exactly one peer disconnected.
    assert_eq!(
        gauge.get(),
        0,
        "connected_peers_count should be 0 after one peer disconnects, \
         but asymmetric inc/dec in DisconnectPeer/PeerDisconnected/Banned handlers \
         causes the gauge to drift negative"
    );

    Ok(())
}

/// A swarm with zero listeners must shut down only when nothing can re-create a listener: with
/// relay reservations desired, `retry_relay_reservations` re-issues them, so an all-relays-down
/// window (a boot race, a simultaneous relay outage) is retried instead of shutting the network
/// down.
#[tokio::test]
async fn test_zero_listeners_retried_when_relay_reservations_desired() -> eyre::Result<()> {
    let TestTypes { peer1, .. } = create_test_types::<TestPrimaryRequest, TestPrimaryResponse>();
    let mut network = peer1.network;

    // no listeners were started: a closed listener with no desired relay reservations is fatal
    assert_matches!(
        network.handle_listener_closed(ListenerId::next(), &[]),
        Err(NetworkError::AllListenersClosed)
    );

    // with a desired relay reservation the same state is a retried outage, not a shutdown
    let circuit: Multiaddr =
        "/ip4/127.0.0.1/udp/4001/quic-v1/p2p/12D3KooWK99VoVxNE7XzyBwXEzW7xhK7Gpv85r9F3V3fyKSUKPH5/p2p-circuit/p2p/12D3KooWJWoaqZhDaoEFshF7Rh1bpY9ohihFhzcW6d69Lr2NASuq"
            .parse()
            .expect("valid circuit multiaddr");
    network.relay_reservations.insert(circuit, None);
    assert!(network.handle_listener_closed(ListenerId::next(), &[]).is_ok());

    Ok(())
}

/// Spawns an in-process circuit-relay-v2 server on localhost QUIC, returning its dialable
/// `/ip4/127.0.0.1/udp/<port>/quic-v1/p2p/<relay-id>` address.
async fn spawn_relay_server() -> eyre::Result<Multiaddr> {
    let mut relay_swarm = libp2p::SwarmBuilder::with_new_identity()
        .with_tokio()
        .with_quic()
        .with_behaviour(|keypair| {
            libp2p::relay::Behaviour::new(keypair.public().to_peer_id(), Default::default())
        })?
        .with_swarm_config(|c| c.with_idle_connection_timeout(Duration::from_secs(60)))
        .build();
    let relay_id = *relay_swarm.local_peer_id();
    relay_swarm.listen_on("/ip4/127.0.0.1/udp/0/quic-v1".parse()?)?;
    let listen_addr = timeout(Duration::from_secs(5), async {
        loop {
            if let SwarmEvent::NewListenAddr { address, .. } = relay_swarm.select_next_some().await
            {
                break address;
            }
        }
    })
    .await?;
    let relay_addr = listen_addr.with(Protocol::P2p(relay_id));
    // reservation vouchers advertise the relay's external addresses
    relay_swarm.add_external_address(relay_addr.clone());
    tokio::spawn(async move {
        loop {
            relay_swarm.select_next_some().await;
        }
    });
    Ok(relay_addr)
}

/// A request-response round trip between two nodes whose only path to each other is a
/// circuit-relay-v2 server, on a host where direct connectivity IS physically possible. Every
/// connection either end establishes must classify as a relay leg or a circuit - the
/// `direct_nonrelay` count stays 0 - proving the relayed-only topology is a property of the
/// node's dial/listen behavior, not of the network isolation (firewalls, VPC routing) around it.
#[tokio::test]
async fn test_reqres_via_relay_classifies_every_connection_relayed() -> eyre::Result<()> {
    let relay_addr = spawn_relay_server().await?;

    let TestTypes { peer1, peer2, .. } =
        create_test_types::<TestWorkerRequest, TestWorkerResponse>();

    // peer1 is the destination behind the relay
    let NetworkPeer {
        config: config_1,
        network_handle: peer1,
        network_events: mut network_events_1,
        network,
        network_metrics: metrics_1,
    } = peer1;
    tokio::spawn(async move {
        network.run().await.expect("network run failed!");
    });

    // peer2 reaches peer1 through the relay
    let NetworkPeer {
        config: config_2,
        network_handle: peer2,
        network,
        network_metrics: metrics_2,
        ..
    } = peer2;
    tokio::spawn(async move {
        network.run().await.expect("network run failed!");
    });

    // peer1's ONLY listener is a reservation on the relay - it never listens on a direct address
    let circuit_listen = relay_addr.clone().with(Protocol::P2pCircuit);
    peer1.start_listening(circuit_listen.clone()).await?;
    // the circuit address is reported as a listener once the relay accepts the reservation
    timeout(Duration::from_secs(10), async {
        loop {
            let listeners = peer1.listeners().await.unwrap_or_default();
            if listeners.iter().any(|a| a.iter().any(|p| matches!(p, Protocol::P2pCircuit))) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await?;

    // peer2 knows peer1 ONLY by its circuit address
    let peer1_bls = config_1.key_config().primary_public_key();
    let peer1_id: PeerId = config_1.primary_networkkey().into();
    let peer1_circuit = circuit_listen.with(Protocol::P2p(peer1_id));
    peer2.add_explicit_peer(peer1_bls, config_1.primary_networkkey(), peer1_circuit).await?;
    peer2.dial_by_bls(peer1_bls).await?;

    // peer1 must learn peer2's bls key (kad record published on connect) to accept its request
    let peer2_bls = config_2.key_config().primary_public_key();
    timeout(Duration::from_secs(10), async {
        loop {
            if peer1.connected_peers().await.unwrap_or_default().contains(&peer2_bls) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await?;

    // full request-response round trip through the circuit
    let missing_block = fixture_batch_with_transactions(3).seal_slow();
    let digests = vec![missing_block.digest()];
    let batch_req = TestWorkerRequest::MissingBatches(digests);
    let batch_res = TestWorkerResponse::MissingBatches { batches: vec![missing_block] };
    let response = peer2.send_request(batch_req.clone(), peer1_bls).await?;
    let event = timeout(Duration::from_secs(5), network_events_1.recv())
        .await?
        .expect("network event received");
    let NetworkEvent::Request { request, channel, .. } = event else {
        panic!("unexpected network event received");
    };
    assert_eq!(request, batch_req);
    peer1.send_response(batch_res.clone(), channel).await?;
    assert_eq!(
        timeout(Duration::from_secs(5), response).await?.expect("response received")?,
        batch_res
    );

    // the topology proof: messages flowed, yet neither node ever established a direct connection
    // to anything but the relay
    for (label, metrics) in [("peer1", &metrics_1), ("peer2", &metrics_2)] {
        let count =
            |path: &str| metrics.connections_by_path.with_label_values(&[path, "primary"]).get();
        assert_eq!(
            count("direct_nonrelay"),
            0,
            "{label} opened a direct connection to a non-relay peer"
        );
        assert!(count("circuit") >= 1, "{label} should hold at least one circuit");
        assert!(count("relay_direct") >= 1, "{label} should hold its relay leg");
    }

    Ok(())
}

/// The path classifier is not vacuously green: two nodes connected directly, with no relay
/// involved, classify their connections as `direct_nonrelay` on both ends and never as circuits.
#[tokio::test]
async fn test_direct_connection_classifies_direct_nonrelay() -> eyre::Result<()> {
    let TestTypes { peer1, peer2, .. } =
        create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let NetworkPeer {
        config: config_1,
        network_handle: peer1,
        network,
        network_metrics: metrics_1,
        ..
    } = peer1;
    tokio::spawn(async move {
        network.run().await.expect("network run failed!");
    });
    let NetworkPeer {
        config: config_2,
        network_handle: peer2,
        network,
        network_metrics: metrics_2,
        ..
    } = peer2;
    tokio::spawn(async move {
        network.run().await.expect("network run failed!");
    });

    peer1.start_listening(config_1.primary_address()).await?;
    peer2.start_listening(config_2.primary_address()).await?;

    peer1
        .add_explicit_peer(
            config_2.key_config().primary_public_key(),
            config_2.primary_networkkey(),
            config_2.primary_address(),
        )
        .await?;
    peer1.dial_by_bls(config_2.key_config().primary_public_key()).await?;

    // the dial reply can resolve before the network task processes the establishment event, so
    // poll the counters instead of asserting immediately
    let direct = |m: &Arc<NetworkMetrics>| {
        m.connections_by_path.with_label_values(&["direct_nonrelay", "primary"]).get()
    };
    timeout(Duration::from_secs(10), async {
        loop {
            if direct(&metrics_1) >= 1 && direct(&metrics_2) >= 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await?;

    for (label, metrics) in [("peer1", &metrics_1), ("peer2", &metrics_2)] {
        let count =
            |path: &str| metrics.connections_by_path.with_label_values(&[path, "primary"]).get();
        assert_eq!(count("circuit"), 0, "{label} has no relay, so no circuit connections");
        assert_eq!(count("relay_direct"), 0, "{label} has no relay, so no relay legs");
    }

    Ok(())
}

/// A record keyed by a non-canonical encoding of a BLS key is rejected. blst also parses the
/// 192-byte uncompressed form, and the store slot is the raw key bytes, so accepting it would
/// give a registered validator a second slot that no lookup reads and double the store bound.
#[tokio::test]
async fn test_kad_put_rejects_non_canonical_key_encoding() -> eyre::Result<()> {
    let TestTypes { peer1, peer2, .. } =
        create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let mut network = peer1.network;
    let peer2_bls = peer2.config.key_config().primary_public_key();
    let peer2_id = *peer2.network.swarm.local_peer_id();
    network
        .swarm
        .behaviour_mut()
        .peer_manager
        .set_registered_validators(std::collections::HashSet::from([peer2_bls]));

    // the same valid record, keyed by the uncompressed encoding of the same key
    let canonical = peer2.network.get_peer_record();
    let uncompressed = peer2_bls.serialize();
    assert_ne!(uncompressed.len(), canonical.key.as_ref().len());
    assert!(BlsPublicKey::from_literal_bytes(&uncompressed).is_ok(), "blst parses both forms");
    let non_canonical = kad::Record {
        key: RecordKey::new(&uncompressed),
        value: canonical.value.clone(),
        publisher: canonical.publisher,
        expires: None,
    };

    network.process_kad_put_request(peer2_id, non_canonical.clone());
    assert!(
        network.swarm.behaviour_mut().kademlia.store_mut().get(&non_canonical.key).is_none(),
        "a non-canonical key must not get a store slot"
    );
    assert_eq!(network.swarm.behaviour().peer_manager.peer_to_bls(&peer2_id), None);
    // dropped, not punished: such records were stored before this rule and honest peers
    // replicate them until they expire
    assert!(
        !network.swarm.behaviour().peer_manager.peer_banned(&peer2_id),
        "a non-canonical key must not earn the deliverer a penalty"
    );

    // the canonical key is stored as usual
    network.process_kad_put_request(peer2_id, canonical.clone());
    assert!(network.swarm.behaviour_mut().kademlia.store_mut().get(&canonical.key).is_some());
    Ok(())
}

/// A record can be bound without being stored, so the newest info for a key may live only in
/// `known_peers`. A replayed older record, however validly signed, must not roll that binding
/// back: not into the store, and not into the dial table.
#[tokio::test]
async fn test_kad_put_older_record_cannot_roll_back_an_unstored_binding() -> eyre::Result<()> {
    let TestTypes { peer1, mut peer2, .. } =
        create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let mut network = peer1.network;
    let peer2_id = *peer2.network.swarm.local_peer_id();
    let peer2_bls = peer2.config.key_config().primary_public_key();

    // peer2's older record, from before its last restart, kept by a third party
    let mut old_info = peer2.network.node_record.info.clone();
    old_info.timestamp = now() - 10_000;
    old_info.multiaddrs = vec![create_multiaddr(None)];
    let signature = peer2.config.key_config().request_signature_direct(&encode(&old_info));
    let old_record = NodeRecord { info: old_info.clone(), signature };
    assert!(old_record.clone().verify(&peer2_bls).is_ok());
    let current_record = peer2.network.get_peer_record();
    peer2.network.node_record = old_record;
    let old_kad_record = peer2.network.get_peer_record();

    // peer2 pushes its current record while unregistered: bound, not stored
    network.process_kad_put_request(peer2_id, current_record.clone());
    assert!(network.swarm.behaviour_mut().kademlia.store_mut().get(&current_record.key).is_none());
    let (_, current_addrs) =
        network.swarm.behaviour().peer_manager.auth_to_peer(peer2_bls).expect("bound");

    // peer2 becomes registered; a relayer replays the older record
    network
        .swarm
        .behaviour_mut()
        .peer_manager
        .set_registered_validators(std::collections::HashSet::from([peer2_bls]));
    network.process_kad_put_request(PeerId::random(), old_kad_record.clone());
    assert!(
        network.swarm.behaviour_mut().kademlia.store_mut().get(&old_kad_record.key).is_none(),
        "an older record must not be stored over a newer binding"
    );
    let (_, addrs) = network.swarm.behaviour().peer_manager.auth_to_peer(peer2_bls).expect("bound");
    assert_eq!(addrs, current_addrs, "the dial table must keep the newer addresses");
    assert_ne!(addrs, old_info.multiaddrs);

    // the current record pushed again, same timestamp, is now stored
    network.process_kad_put_request(peer2_id, current_record.clone());
    assert!(network.swarm.behaviour_mut().kademlia.store_mut().get(&current_record.key).is_some());
    Ok(())
}

/// After a restart the kad store preload fills `known_peers` with each stored record's real
/// timestamp and no binding, then `AddBootstrapPeers` (timestamp 0) binds the configured
/// committee. The rollback guard must let that binding through, or a restarted node stays
/// unbound for its committee until every member's own put arrives; the preloaded addresses are
/// kept over the configured one.
#[tokio::test]
async fn test_configured_committee_binds_over_preloaded_records_after_restart() -> eyre::Result<()>
{
    let TestTypes { peer1, peer2, .. } =
        create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let mut network = peer1.network;
    let peer2_record = peer2.network.get_peer_record();
    let peer2_id = *peer2.network.swarm.local_peer_id();
    let peer2_bls = peer2.config.key_config().primary_public_key();
    let peer2_netkey = peer2.network.node_record.info.pubkey.clone();
    let record_addrs = peer2.network.node_record.info.multiaddrs.clone();

    // the persisted record from a prior boot, rehydrated: addresses, real timestamp, no binding
    network.swarm.behaviour_mut().kademlia.store_mut().put(peer2_record)?;
    network.load_known_peers_from_kad_store();
    assert_eq!(network.swarm.behaviour().peer_manager.peer_to_bls(&peer2_id), None);

    // the configured committee entry, as AddBootstrapPeers inserts it
    let configured_addr = create_multiaddr(None);
    network.swarm.behaviour_mut().peer_manager.add_known_peer(
        peer2_bls,
        NetworkInfo { pubkey: peer2_netkey, multiaddrs: vec![configured_addr], timestamp: 0 },
    );

    assert_eq!(
        network.swarm.behaviour().peer_manager.peer_to_bls(&peer2_id),
        Some(peer2_bls),
        "the configured identity must bind the preloaded entry"
    );
    let (_, addrs) = network.swarm.behaviour().peer_manager.auth_to_peer(peer2_bls).expect("known");
    assert_eq!(addrs, record_addrs, "the record's addresses are kept over the configured one");
    Ok(())
}

/// A registered key can have a newer binding than its stored copy: the record was bound from
/// the owner's own push while the key was not yet registered (so not stored), and an older copy
/// from before that sits in the store. When a third party then replicates that older stored
/// copy, the duplicate path must not hand its stale addresses to the dial table.
#[tokio::test]
async fn test_replicated_stale_stored_copy_cannot_roll_back_a_newer_binding() -> eyre::Result<()> {
    let TestTypes { peer1, mut peer2, .. } =
        create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let mut network = peer1.network;
    let peer2_id = *peer2.network.swarm.local_peer_id();
    let peer2_bls = peer2.config.key_config().primary_public_key();

    // an older copy, in the store from before (e.g. admitted before the registered-only rule)
    let mut old_info = peer2.network.node_record.info.clone();
    old_info.timestamp = now() - 10_000;
    old_info.multiaddrs = vec![create_multiaddr(None)];
    let signature = peer2.config.key_config().request_signature_direct(&encode(&old_info));
    let current_record = peer2.network.get_peer_record();
    let current_addrs = peer2.network.node_record.info.multiaddrs.clone();
    peer2.network.node_record = NodeRecord { info: old_info.clone(), signature };
    let old_record = peer2.network.get_peer_record();
    network.swarm.behaviour_mut().kademlia.store_mut().put(old_record.clone())?;

    // the owner pushes its current record while unregistered: bound with the current
    // addresses, not stored, so the store keeps the older copy
    network.process_kad_put_request(peer2_id, current_record.clone());
    let (_, addrs) = network.swarm.behaviour().peer_manager.auth_to_peer(peer2_bls).expect("bound");
    assert_eq!(addrs, current_addrs);
    assert_eq!(
        network.swarm.behaviour_mut().kademlia.store_mut().get(&old_record.key).as_deref(),
        Some(&old_record),
        "the store still holds the older copy"
    );

    // the key becomes registered; a third party replicates the older stored copy. It is a
    // duplicate, and it must not roll the dial table back to the stale addresses.
    network
        .swarm
        .behaviour_mut()
        .peer_manager
        .set_registered_validators(std::collections::HashSet::from([peer2_bls]));
    network.process_kad_put_request(PeerId::random(), old_record.clone());
    let (_, addrs) = network.swarm.behaviour().peer_manager.auth_to_peer(peer2_bls).expect("bound");
    assert_eq!(addrs, current_addrs, "a replicated stale copy must not roll the dial table back");
    assert_ne!(addrs, old_info.multiaddrs);
    assert_eq!(network.swarm.behaviour().peer_manager.peer_to_bls(&peer2_id), Some(peer2_bls));

    // the owner's current record, pushed again now that the key is registered, replaces the
    // stored copy
    network.process_kad_put_request(peer2_id, current_record.clone());
    assert_eq!(
        network.swarm.behaviour_mut().kademlia.store_mut().get(&current_record.key).as_deref(),
        Some(&current_record)
    );
    Ok(())
}

/// While the transaction topic is open to any publisher (before sender affinity) it is exempt
/// from `max_gossip_message_size`, because an honest forwarder publishes a transaction too large
/// for the cap on its own. So a roughly 2 MiB message from a peer that is neither seated nor
/// trusted is accepted with no penalty, while any other topic rejects 12_001 bytes.
#[tokio::test]
async fn test_open_txn_topic_accepts_oversized_gossip_from_any_publisher() -> eyre::Result<()> {
    let TestTypes { peer1, peer2, .. } =
        create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    // publisher: never seated in the receiver's committee, never trusted
    let NetworkPeer { config: config_1, network_handle: publisher, network, .. } = peer1;
    tokio::spawn(async move { network.run().await.expect("network run failed!") });
    let NetworkPeer {
        config: config_2,
        network_handle: receiver,
        network_events: mut receiver_events,
        network,
        ..
    } = peer2;
    tokio::spawn(async move { network.run().await.expect("network run failed!") });

    publisher.start_listening(config_1.primary_address()).await?;
    receiver.start_listening(config_2.primary_address()).await?;

    let publisher_bls = config_1.key_config().primary_public_key();
    let publisher_net = config_1.primary_networkkey();
    let publisher_id: PeerId = publisher_net.clone().into();
    receiver.add_explicit_peer(publisher_bls, publisher_net, config_1.primary_address()).await?;

    // the subscription before sender affinity: no publisher set on the txn topic
    receiver.subscribe(GOSSIP_TOPIC_TXN.into()).await?;
    // control: a publisher-restricted topic (the publisher IS allowed, so only size can reject)
    receiver.subscribe_with_publishers(TEST_TOPIC.into(), config_1.committee_pub_keys()).await?;
    receiver.dial_by_bls(publisher_bls).await?;
    tokio::time::sleep(Duration::from_millis(500)).await;

    let score_before = receiver.peer_score(publisher_id).await?.expect("tracked");

    // ~2 MiB payload, just under gossipsub's max_transmit_size (frame overhead < 1 KiB)
    let max_gossip = config_2.network_config().libp2p_config().max_gossip_message_size;
    let big = vec![0xAB_u8; 2 * 1024 * 1024 - 1024];
    assert!(big.len() > 170 * max_gossip, "payload must dwarf the 12 KB gossip cap");
    publisher.publish(GOSSIP_TOPIC_TXN.into(), big.clone()).await?;

    let event = timeout(Duration::from_secs(5), receiver_events.recv()).await?.expect("event");
    let NetworkEvent::Gossip(msg, source) = event else { panic!("unexpected event") };
    assert_eq!(msg.data.len(), big.len(), "oversized txn gossip was not delivered");
    assert_eq!(source, publisher_bls);
    assert_eq!(
        receiver.peer_score(publisher_id).await?,
        Some(score_before),
        "accepted oversized txn gossip was penalized"
    );

    // control: one byte over the cap on any other topic is rejected and Fatal-penalized
    publisher.publish(TEST_TOPIC.into(), vec![0xCD_u8; max_gossip + 1]).await?;
    assert!(timeout(Duration::from_secs(2), receiver_events.recv()).await.is_err());
    assert_eq!(
        receiver.peer_score(publisher_id).await?,
        Some(config_2.network_config().peer_config().score_config.min_score)
    );
    Ok(())
}

/// Once a node unsubscribes from the transaction topic (under sender affinity) its peers learn it
/// has left, so a publisher with no other subscriber has nobody to send to: its publish fails,
/// whatever the size, nothing reaches the node, and the publisher is not penalized. The same
/// message was delivered while the node was subscribed. A modified client that pushes frames
/// anyway is dropped inside gossipsub, neither delivered nor forwarded; not covered here.
#[tokio::test]
async fn test_unsubscribed_txn_topic_delivers_nothing() -> eyre::Result<()> {
    let TestTypes { peer1, peer2, .. } =
        create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let NetworkPeer {
        config: config_1,
        network_handle: publisher,
        network_events: mut publisher_events,
        network,
        ..
    } = peer1;
    tokio::spawn(async move { network.run().await.expect("network run failed!") });
    let NetworkPeer {
        config: config_2,
        network_handle: receiver,
        network_events: mut receiver_events,
        network,
        ..
    } = peer2;
    tokio::spawn(async move { network.run().await.expect("network run failed!") });

    publisher.start_listening(config_1.primary_address()).await?;
    receiver.start_listening(config_2.primary_address()).await?;

    let publisher_bls = config_1.key_config().primary_public_key();
    let publisher_net = config_1.primary_networkkey();
    let publisher_id: PeerId = publisher_net.clone().into();
    receiver.add_explicit_peer(publisher_bls, publisher_net, config_1.primary_address()).await?;

    // control: while subscribed (before sender affinity) the message is delivered
    assert!(receiver.subscribe(GOSSIP_TOPIC_TXN.into()).await?);
    // a second topic that stays subscribed, to show the connection still carries gossip
    receiver.subscribe_with_publishers(TEST_TOPIC.into(), config_1.committee_pub_keys()).await?;
    // the publisher listens too, to see when the UNSUBSCRIBE lands
    assert!(publisher.subscribe(TEST_TOPIC.into()).await?);
    receiver.dial_by_bls(publisher_bls).await?;
    tokio::time::sleep(Duration::from_millis(500)).await;
    let score_before = receiver.peer_score(publisher_id).await?.expect("tracked");

    let max_gossip = config_2.network_config().libp2p_config().max_gossip_message_size;
    let in_cap = vec![0xCD_u8; max_gossip];
    publisher.publish(GOSSIP_TOPIC_TXN.into(), in_cap.clone()).await?;
    let event = timeout(Duration::from_secs(5), receiver_events.recv()).await?.expect("event");
    let NetworkEvent::Gossip(msg, _) = event else { panic!("unexpected event") };
    assert_eq!(msg.topic, TopicHash::from_raw(GOSSIP_TOPIC_TXN));

    // the node leaves the topic; a second unsubscribe reports it was already gone
    assert!(receiver.unsubscribe(GOSSIP_TOPIC_TXN.into()).await?);
    assert!(!receiver.unsubscribe(GOSSIP_TOPIC_TXN.into()).await?);
    // queued after the UNSUBSCRIBE, so its arrival means the UNSUBSCRIBE landed
    let left = vec![0xBE_u8; 32];
    receiver.publish(TEST_TOPIC.into(), left.clone()).await?;
    let event = timeout(Duration::from_secs(5), publisher_events.recv()).await?.expect("event");
    let NetworkEvent::Gossip(msg, _) = event else { panic!("unexpected event") };
    assert_eq!(msg.data, left, "the publisher got something other than the receiver's marker");

    // INVARIANT: once the node has left, the publisher has no subscriber on the txn topic, so its
    // publish fails whatever the size and nothing goes out
    for data in [vec![0xAB_u8; 2 * 1024 * 1024 - 1024], in_cap] {
        assert_matches!(
            publisher.publish(GOSSIP_TOPIC_TXN.into(), data).await,
            Err(NetworkError::Publish(PublishError::NoPeersSubscribedToTopic)),
            "the publisher still sees a subscriber on the txn topic"
        );
    }
    // published last on the same connection, so it arrives after anything the txn topic let in
    let marker = vec![0xEF_u8; 32];
    publisher.publish(TEST_TOPIC.into(), marker.clone()).await?;
    let event = timeout(Duration::from_secs(5), receiver_events.recv()).await?.expect("event");
    let NetworkEvent::Gossip(msg, _) = event else { panic!("unexpected event") };
    assert_eq!(msg.topic, TopicHash::from_raw(TEST_TOPIC), "txn gossip was delivered");
    assert_eq!(msg.data, marker);
    assert_eq!(
        receiver.peer_score(publisher_id).await?,
        Some(score_before),
        "publishing on a topic the node left was penalized"
    );
    Ok(())
}
