//! The receiver's limits on inbound direct submits ([`WorkerRequest::SubmitTxns`]).
//!
//! Two real worker swarms: the target runs the production [`WorkerNetwork`] handler, and the
//! sender submits through the production [`WorkerNetworkHandle::submit_txns`]. The validator under
//! the handler records what it is asked to recover and, like the production validator, does that
//! work on a blocking thread that keeps running when the request is dropped.

use super::*;
use rayls_consensus_network::{types::NetworkCommand, ConsensusNetwork, NetworkMetrics};
use rayls_infrastructure_storage::mem_db::MemDatabase;
use rayls_infrastructure_types::{
    BatchValidationError, CommitteeSlots, SubmitBatchError, TaskManager,
};
use rayls_testing_test_utils::CommitteeFixture;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::sync::{mpsc, watch};

/// A forged legacy transaction: every field empty, v=27, r=1, s=1. It needs no key, and signer
/// recovery of it succeeds, so each copy costs the receiver a full recovery.
const FORGED_TX: [u8; 10] = [0xc9, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x1b, 0x01, 0x01];

/// What the validator was asked to recover.
#[derive(Debug)]
struct Recoveries {
    /// The most entries handed over in one submit.
    largest: AtomicUsize,
    /// Recoveries running now.
    running: AtomicUsize,
    /// The most recoveries seen running at once.
    peak: watch::Sender<usize>,
}

/// A validator that records each forwarded submit and holds its recovery until released.
#[derive(Debug)]
struct RecordingValidator {
    recoveries: Arc<Recoveries>,
    /// Recoveries finish once this is `true`.
    release: watch::Receiver<bool>,
}

#[async_trait::async_trait]
impl BatchValidation for RecordingValidator {
    async fn validate_batch(&self, _batch: &SealedBatch) -> Result<(), BatchValidationError> {
        Ok(())
    }

    fn submit_batch_if_mine(
        &self,
        _tx_bytes: &[Bytes],
        _slots: &CommitteeSlots,
    ) -> Result<(), SubmitBatchError> {
        Ok(())
    }

    async fn submit_forwarded_txns(&self, tx_bytes: Vec<Bytes>) -> Vec<BlockHash> {
        self.recoveries.largest.fetch_max(tx_bytes.len(), Ordering::SeqCst);
        let recoveries = self.recoveries.clone();
        let mut release = self.release.clone();
        let runtime = tokio::runtime::Handle::current();
        // Like the production validator, recover on a blocking thread: dropping this future
        // leaves that thread running.
        let _ = tokio::task::spawn_blocking(move || {
            let running = recoveries.running.fetch_add(1, Ordering::SeqCst) + 1;
            recoveries.peak.send_if_modified(|peak| {
                let higher = running > *peak;
                *peak = (*peak).max(running);
                higher
            });
            let _ = runtime.block_on(release.wait_for(|released| *released));
            recoveries.running.fetch_sub(1, Ordering::SeqCst);
        })
        .await;
        Vec::new()
    }
}

/// A target node running the production submit handler, and a peer connected to it.
struct Setup {
    /// The sending peer's worker handle.
    sender: WorkerNetworkHandle,
    /// The sender's BLS key.
    sender_key: BlsPublicKey,
    /// Penalties the target's handler reported, with the peer they were reported against.
    penalties: mpsc::UnboundedReceiver<(BlsPublicKey, Penalty)>,
    /// The target's BLS key.
    target: BlsPublicKey,
    /// The target's message size cap.
    max_rpc_message_size: usize,
    recoveries: Arc<Recoveries>,
    /// Set to `true` to let held recoveries finish.
    release: watch::Sender<bool>,
    /// Keeps the sender's inbound event stream open.
    _sender_events: mpsc::Receiver<NetworkEvent<Req, Res>>,
    _task_manager: TaskManager,
}

/// Build and run one worker swarm for `config`.
fn worker_swarm(
    config: &ConsensusConfig<MemDatabase>,
    task_spawner: TaskSpawner,
) -> (NetworkHandle<Req, Res>, mpsc::Receiver<NetworkEvent<Req, Res>>) {
    let (event_stream, events) = mpsc::channel(1_000);
    let network = ConsensusNetwork::<Req, Res, MemDatabase, _>::new_for_worker(
        config.network_config(),
        event_stream,
        config.key_config().clone(),
        MemDatabase::default(),
        task_spawner,
        config.worker_address(),
        Arc::new(NetworkMetrics::default()),
        admission_classes(config.network_config().sync_config()),
    )
    .expect("worker network created");
    let handle = network.network_handle();
    tokio::spawn(async move {
        let _ = network.run().await;
    });
    (handle, events)
}

/// Start the target and the sender, connect them, and wait until the target serves the sender's
/// submits. Recoveries are released until a test holds them.
async fn setup() -> Setup {
    let fixture = CommitteeFixture::builder(MemDatabase::default).randomize_ports(true).build();
    let mut authorities = fixture.authorities();
    let target_config = authorities.next().expect("target").consensus_config();
    let sender_config = authorities.next().expect("sender").consensus_config();
    let task_manager = TaskManager::default();

    let (target_handle, target_events) = worker_swarm(&target_config, task_manager.get_spawner());
    let (sender_handle, sender_events) = worker_swarm(&sender_config, task_manager.get_spawner());
    target_handle.start_listening(target_config.worker_address()).await.expect("target listens");
    sender_handle.start_listening(sender_config.worker_address()).await.expect("sender listens");

    let (release, release_rx) = watch::channel(true);
    let recoveries = Arc::new(Recoveries {
        largest: AtomicUsize::new(0),
        running: AtomicUsize::new(0),
        peak: watch::channel(0).0,
    });
    let validator =
        Arc::new(RecordingValidator { recoveries: recoveries.clone(), release: release_rx });
    // The handler's commands pass through a proxy that records penalties and forwards replies.
    let (commands, mut proxied) = mpsc::channel(1_000);
    let (record, penalties) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        while let Some(command) = proxied.recv().await {
            match command {
                NetworkCommand::SendResponse { response, channel, reply } => {
                    let _ = target_handle.send_response(response, channel).await;
                    let _ = reply.send(Ok(()));
                }
                NetworkCommand::ReportPenalty { peer, penalty } => {
                    let _ = record.send((peer, penalty));
                }
                other => panic!("the submit handler sent an unexpected command: {other:?}"),
            }
        }
    });
    let max_rpc_message_size = target_config.network_config().libp2p_config().max_rpc_message_size;
    let target_worker = WorkerNetworkHandle::new(
        NetworkHandle::new(commands),
        task_manager.get_spawner(),
        max_rpc_message_size,
    );
    WorkerNetwork::new(target_events, target_worker, target_config.clone(), 0, validator)
        .spawn(&task_manager.get_spawner());

    let target = target_config.key_config().primary_public_key();
    let sender_key = sender_config.key_config().primary_public_key();
    let sender =
        WorkerNetworkHandle::new(sender_handle, task_manager.get_spawner(), max_rpc_message_size);
    sender
        .inner_handle()
        .add_explicit_peer(
            target,
            target_config.worker_networkkey(),
            target_config.worker_address(),
        )
        .await
        .expect("explicit peer added");
    sender.inner_handle().dial_by_bls(target).await.expect("dialed target");

    // The target learns the sender's key shortly after the connection opens; until then it
    // answers with an error.
    tokio::time::timeout(Duration::from_secs(10), async {
        let probe = vec![Bytes::from_static(&FORGED_TX)];
        while sender.submit_txns(target, probe.clone(), Duration::from_secs(5)).await.is_err() {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("target serves the sender's submits");

    Setup {
        sender,
        sender_key,
        penalties,
        target,
        max_rpc_message_size,
        recoveries,
        release,
        _sender_events: sender_events,
        _task_manager: task_manager,
    }
}

/// An honest forwarder never puts more than 2,000 transactions in one submit. One request of
/// 190,000 forged 10-byte entries fits the 2 MiB message cap and would cost the receiver about 7
/// core-seconds of recovery, so the receiver must refuse it before recovery and penalize the
/// sender.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn submit_txns_over_the_forwarder_cap_is_refused_before_recovery() {
    let mut setup = setup().await;
    let entries = vec![Bytes::from_static(&FORGED_TX); 190_000];
    // the request fits the message cap, so the codec delivers it
    let request_len = encode(&WorkerRequest::SubmitTxns { transactions: entries.clone() }).len();
    assert!(
        request_len <= setup.max_rpc_message_size,
        "request of {request_len} bytes is over the {} byte cap",
        setup.max_rpc_message_size
    );

    let reply = setup.sender.submit_txns(setup.target, entries, Duration::from_secs(10)).await;

    let largest = setup.recoveries.largest.load(Ordering::SeqCst);
    assert!(
        largest <= MAX_SUBMIT_TXNS_ENTRIES,
        "the receiver handed {largest} entries of one submit to signer recovery; an honest \
         forwarder sends at most {MAX_SUBMIT_TXNS_ENTRIES}"
    );
    assert!(
        matches!(&reply, Err(NetworkError::RPCError(reason)) if reason == "submit too large"),
        "expected the submit too large reply, got {reply:?}"
    );
    // The handler reports the penalty right after the reply; the timeout only guards a hang.
    let penalty = tokio::time::timeout(Duration::from_secs(5), setup.penalties.recv()).await;
    assert!(
        matches!(penalty, Ok(Some((peer, Penalty::Severe))) if peer == setup.sender_key),
        "expected a Severe penalty against the sender, got {penalty:?}"
    );
}

/// The receiver admits at most 16 submits at once. A request ends on libp2p's 10 s request timeout
/// or a closed connection, but the recovery it started keeps running on its blocking thread. If
/// the permit were freed when the request ends, a peer that lets its requests time out would keep
/// starting new recoveries on top of the abandoned ones, so the permit must be held until recovery
/// ends. A submit shed for backlog is not the sender's fault, so it costs no penalty.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn timed_out_submits_keep_their_permit_until_recovery_ends() {
    let mut setup = setup().await;
    setup.release.send_replace(false);

    // Twice the permits in flight. One entry per request, so size plays no part.
    let mut submitters = Vec::new();
    for _ in 0..(2 * MAX_CONCURRENT_SUBMIT_TXNS) {
        let (sender, target) = (setup.sender.clone(), setup.target);
        submitters.push(tokio::spawn(async move {
            let entry = vec![Bytes::from_static(&FORGED_TX)];
            loop {
                if sender.submit_txns(target, entry.clone(), Duration::from_secs(30)).await.is_err()
                {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            }
        }));
    }

    // Wait on the cap filling, not a blind deadline; then give a build that frees the permit on the
    // libp2p request timeout its window to admit a 17th recovery, returning as soon as one appears.
    let mut peak = setup.recoveries.peak.subscribe();
    let _ = tokio::time::timeout(
        Duration::from_secs(15),
        peak.wait_for(|peak| *peak >= MAX_CONCURRENT_SUBMIT_TXNS),
    )
    .await;
    let _ = tokio::time::timeout(
        Duration::from_secs(12),
        peak.wait_for(|peak| *peak > MAX_CONCURRENT_SUBMIT_TXNS),
    )
    .await;

    // Stop the submitters before releasing, so none starts a new recovery while the held ones
    // drain.
    for submitter in &submitters {
        submitter.abort();
    }
    let peak = *setup.recoveries.peak.borrow();
    setup.release.send_replace(true);

    assert!(peak > 0, "no submit reached recovery");
    assert!(
        peak <= MAX_CONCURRENT_SUBMIT_TXNS,
        "{peak} recoveries ran at once, past the {MAX_CONCURRENT_SUBMIT_TXNS}-permit cap: a \
         timed-out submit freed its permit while its recovery kept running"
    );
    assert!(
        matches!(setup.penalties.try_recv(), Err(mpsc::error::TryRecvError::Empty)),
        "a submit shed for backlog penalized its sender"
    );
}
