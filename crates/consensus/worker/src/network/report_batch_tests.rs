//! The receiver's limits on batches reported by committee members ([`WorkerRequest::ReportBatch`]).
//!
//! Real worker swarms: the target runs the production [`WorkerNetwork`] handler with every fixture
//! authority in its committee, and members report through the production
//! [`WorkerNetworkHandle::report_batch`]. The validator under the handler records each validation
//! and holds it on a blocking thread that keeps running when the request is dropped, as CPU work
//! moved off the async runtime does.

use super::*;
use rayls_consensus_network::{ConsensusNetwork, NetworkMetrics};
use rayls_infrastructure_storage::mem_db::MemDatabase;
use rayls_infrastructure_types::{
    Address, BatchValidationError, CommitteeSlots, SubmitBatchError, TaskManager,
};
use rayls_testing_test_utils::CommitteeFixture;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use tokio::sync::{mpsc, watch};

/// A forged legacy transaction: every field empty, v=27, r=1, s=1. It needs no key, and signer
/// recovery of it succeeds.
const FORGED_TX: [u8; 10] = [0xc9, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x1b, 0x01, 0x01];

/// The most reports of one member a receiver should validate at once. An honest member has one
/// batch in flight per receiver, plus a few still waiting out the 10 s vote timeout.
const MEMBER_BOUND: usize = 16;

/// Sequence numbers for reported batches, so every report has its own digest.
static NEXT_SEQ: AtomicU64 = AtomicU64::new(0);

/// A one-entry batch with sequence number `seq`.
fn report(seq: u64) -> SealedBatch {
    Batch {
        transactions: vec![Bytes::from_static(&FORGED_TX)],
        epoch: 0,
        beneficiary: Address::ZERO,
        base_fee_per_gas: 0,
        worker_id: 0,
        seq,
        received_at: None,
    }
    .seal_slow()
}

/// The next one-entry batch with a digest of its own.
fn next_report() -> SealedBatch {
    report(NEXT_SEQ.fetch_add(1, Ordering::Relaxed))
}

/// What the validator was asked to validate.
#[derive(Debug)]
struct Validations {
    /// Validations running now.
    running: AtomicUsize,
    /// The most validations seen running at once.
    peak: watch::Sender<usize>,
    /// Digests of every batch that reached validation.
    started: watch::Sender<B256Set>,
}

/// A validator that records each reported batch and holds its validation until released.
#[derive(Debug)]
struct RecordingValidator {
    validations: Arc<Validations>,
    /// Validations finish once this is `true`.
    release: watch::Receiver<bool>,
}

#[async_trait::async_trait]
impl BatchValidation for RecordingValidator {
    async fn validate_batch(&self, batch: &SealedBatch) -> Result<(), BatchValidationError> {
        let digest = batch.digest();
        let validations = self.validations.clone();
        let mut release = self.release.clone();
        let runtime = tokio::runtime::Handle::current();
        // Validate on a blocking thread: dropping this future leaves that thread running.
        let _ = tokio::task::spawn_blocking(move || {
            let running = validations.running.fetch_add(1, Ordering::SeqCst) + 1;
            validations.peak.send_if_modified(|peak| {
                let higher = running > *peak;
                *peak = (*peak).max(running);
                higher
            });
            validations.started.send_modify(|started| {
                started.insert(digest);
            });
            let _ = runtime.block_on(release.wait_for(|released| *released));
            validations.running.fetch_sub(1, Ordering::SeqCst);
        })
        .await;
        Ok(())
    }

    fn submit_batch_if_mine(
        &self,
        _tx_bytes: &[Bytes],
        _slots: &CommitteeSlots,
    ) -> Result<(), SubmitBatchError> {
        Ok(())
    }

    async fn submit_forwarded_txns(&self, _tx_bytes: Vec<Bytes>) -> Vec<BlockHash> {
        Vec::new()
    }
}

/// A target node running the production report handler, and committee members connected to it.
struct Setup {
    /// The members' worker handles.
    members: Vec<WorkerNetworkHandle>,
    /// The target's BLS key.
    target: BlsPublicKey,
    validations: Arc<Validations>,
    /// Set to `true` to let held validations finish.
    release: watch::Sender<bool>,
    /// Keeps the members' inbound event streams open.
    _member_events: Vec<mpsc::Receiver<NetworkEvent<Req, Res>>>,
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

/// Start the target and `members` other committee members, connect each to the target, and wait
/// until the target validates each member's reports. Validations are released until a test holds
/// them.
async fn setup(members: usize) -> Setup {
    let fixture = CommitteeFixture::builder(MemDatabase::default).randomize_ports(true).build();
    let committee: HashSet<BlsPublicKey> =
        fixture.authorities().map(|authority| authority.primary_public_key()).collect();
    let mut authorities = fixture.authorities();
    let target_config = authorities.next().expect("target").consensus_config();
    let task_manager = TaskManager::default();

    let (target_handle, target_events) = worker_swarm(&target_config, task_manager.get_spawner());
    // as in production, the committee is set before the swarm listens
    target_handle
        .new_epoch(committee.clone(), HashSet::new(), committee)
        .await
        .expect("target epoch set");
    target_handle.start_listening(target_config.worker_address()).await.expect("target listens");

    let (release, release_rx) = watch::channel(true);
    let validations = Arc::new(Validations {
        running: AtomicUsize::new(0),
        peak: watch::channel(0).0,
        started: watch::channel(B256Set::default()).0,
    });
    let validator =
        Arc::new(RecordingValidator { validations: validations.clone(), release: release_rx });
    let max_rpc_message_size = target_config.network_config().libp2p_config().max_rpc_message_size;
    let target_worker =
        WorkerNetworkHandle::new(target_handle, task_manager.get_spawner(), max_rpc_message_size);
    WorkerNetwork::new(target_events, target_worker, target_config.clone(), 0, validator)
        .spawn(&task_manager.get_spawner());
    let target = target_config.key_config().primary_public_key();

    let mut member_handles = Vec::with_capacity(members);
    let mut member_events = Vec::with_capacity(members);
    for _ in 0..members {
        let config = authorities.next().expect("member").consensus_config();
        let (handle, events) = worker_swarm(&config, task_manager.get_spawner());
        handle.start_listening(config.worker_address()).await.expect("member listens");
        let member =
            WorkerNetworkHandle::new(handle, task_manager.get_spawner(), max_rpc_message_size);
        member
            .inner_handle()
            .add_explicit_peer(
                target,
                target_config.worker_networkkey(),
                target_config.worker_address(),
            )
            .await
            .expect("explicit peer added");

        // A dial can fail while the swarms start, so dial until connected. The target learns the
        // member's key shortly after the connection opens; until then it answers with an error.
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                match member.inner_handle().dial_by_bls(target).await {
                    Ok(()) | Err(NetworkError::AlreadyConnected(_)) => break,
                    Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
                }
            }
            while member.report_batch(target, next_report()).await.is_err() {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .expect("target validates the member's reports");
        member_handles.push(member);
        member_events.push(events);
    }

    Setup {
        members: member_handles,
        target,
        validations,
        release,
        _member_events: member_events,
        _task_manager: task_manager,
    }
}

/// Outcomes of a member's flooding, tallied across its tasks.
#[derive(Debug)]
struct FloodCounts {
    /// Reports the receiver admitted and answered ok.
    ok: watch::Sender<usize>,
    /// Reports refused with `PeerBusy`, the receiver's admission backpressure. A different error,
    /// for example an RPC rejection, is not counted here.
    busy: AtomicUsize,
    /// Refusals of any kind, so a waiter can tell the flood is saturating.
    errors: watch::Sender<usize>,
}

impl Default for FloodCounts {
    fn default() -> Self {
        Self { ok: watch::channel(0).0, busy: AtomicUsize::new(0), errors: watch::channel(0).0 }
    }
}

/// Keep `count` reports from `member` in flight to `target`, resending each once it is answered.
/// A `PeerBusy` refusal asks the member to retry later; every outcome is tallied in `counts`.
fn flood(
    member: &WorkerNetworkHandle,
    target: BlsPublicKey,
    count: usize,
    counts: &Arc<FloodCounts>,
) {
    for _ in 0..count {
        let (member, counts) = (member.clone(), counts.clone());
        tokio::spawn(async move {
            loop {
                match member.report_batch(target, next_report()).await {
                    Ok(()) => counts.ok.send_modify(|n| *n += 1),
                    Err(err) => {
                        if matches!(err, NetworkError::PeerBusy) {
                            counts.busy.fetch_add(1, Ordering::Relaxed);
                        }
                        counts.errors.send_modify(|n| *n += 1);
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                }
            }
        });
    }
}

/// Fails on main.
/// An honest member has about one report in validation per receiver, but the receiver starts a
/// validation for every report a member sends, with no limit. Each validation of a forged batch
/// is about 190,000 signer recoveries, so one member must not have more than a few at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_members_concurrent_report_validations_are_bounded() {
    let setup = setup(1).await;
    setup.release.send_replace(false);

    // Four times the bound in flight, well under the 100 streams of one connection.
    let counts = Arc::new(FloodCounts::default());
    flood(&setup.members[0], setup.target, 4 * MEMBER_BOUND, &counts);

    let mut peak = setup.validations.peak.subscribe();
    let _ =
        tokio::time::timeout(Duration::from_secs(5), peak.wait_for(|peak| *peak > MEMBER_BOUND))
            .await;
    let peak = *setup.validations.peak.borrow();

    assert!(peak > 0, "no report reached validation");
    assert!(
        peak <= MEMBER_BOUND,
        "{peak} reports from one member were in validation at once; the receiver should hold \
         one member to at most {MEMBER_BOUND}"
    );

    // Refusals must be `PeerBusy` backpressure. An RPC rejection instead would have the quorum
    // waiter count the peer as permanently rejected stake.
    let mut err = counts.errors.subscribe();
    let _ = tokio::time::timeout(Duration::from_secs(5), err.wait_for(|n| *n > 0)).await;
    assert!(
        counts.busy.load(Ordering::Relaxed) > 0,
        "a refused report did not come back as PeerBusy"
    );

    // Once validations finish the held slots must free, so the member's reports succeed again.
    setup.release.send_replace(true);
    let mut ok = counts.ok.subscribe();
    let recovered =
        tokio::time::timeout(Duration::from_secs(10), ok.wait_for(|n| *n > 2 * MEMBER_BOUND))
            .await
            .is_ok();
    assert!(
        recovered,
        "reports did not succeed again after validations finished; slots never freed"
    );
}

/// Fails on main.
/// A report's slot must last until its validation ends, not until the request ends (libp2p's 10 s
/// request timeout, or a closed connection): blocking work cannot be stopped, so if a timed-out
/// request freed its slot the member's resent reports would start new validations on top of the
/// abandoned ones. The count of validations running must not climb once requests start timing out.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn timed_out_reports_keep_their_slot_until_validation_ends() {
    let setup = setup(1).await;
    setup.release.send_replace(false);

    let counts = Arc::new(FloodCounts::default());
    flood(&setup.members[0], setup.target, 2 * MEMBER_BOUND, &counts);

    // Saturate before the first 10 s request timeout: either the receiver filled past the bound
    // (no limit), or admitted reports are validating while the rest are refused.
    let mut peak_full = setup.validations.peak.subscribe();
    let mut saturating = counts.errors.subscribe();
    let _ = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::select! {
            _ = peak_full.wait_for(|peak| *peak >= 2 * MEMBER_BOUND) => (),
            _ = saturating.wait_for(|errors| *errors > MEMBER_BOUND) => (),
        }
    })
    .await;
    // let what the receiver admits ramp to its steady count, still well before the 10 s timeout
    tokio::time::sleep(Duration::from_secs(2)).await;
    let settled = *setup.validations.peak.borrow();

    // Across the 10 s request timeout no new validation may start on top of what settled.
    let mut peak = setup.validations.peak.subscribe();
    let climbed =
        tokio::time::timeout(Duration::from_secs(12), peak.wait_for(|peak| *peak > settled))
            .await
            .is_ok();
    setup.release.send_replace(true);

    assert!(settled > 0, "no report reached validation");
    assert!(
        !climbed,
        "after {settled} validations settled, more started once requests timed out; a timed-out \
         report must keep its slot until its validation ends, not free it for a new one"
    );
}

/// Fails on main.
/// A flooding member must be held to its own share, and must not take the slots another member's
/// reports need: the honest report must reach validation while the flood is still held.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_member_cannot_take_another_members_report_slots() {
    let setup = setup(2).await;
    setup.release.send_replace(false);

    let counts = Arc::new(FloodCounts::default());
    flood(&setup.members[0], setup.target, 4 * MEMBER_BOUND, &counts);

    // The flood has filled what the receiver lets it hold once it passes the bound or is refused.
    let mut peak = setup.validations.peak.subscribe();
    let mut refused = counts.errors.subscribe();
    let _ = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::select! {
            _ = peak.wait_for(|peak| *peak > MEMBER_BOUND) => (),
            _ = refused.wait_for(|errors| *errors > 0) => (),
        }
    })
    .await;
    // the refusal can arrive before the admitted reports start validating; wait for at least one
    let _ = tokio::time::timeout(Duration::from_secs(5), peak.wait_for(|peak| *peak > 0)).await;
    let flood_peak = *setup.validations.peak.borrow();

    let honest = report(u64::MAX);
    let digest = honest.digest();
    let (member, target) = (setup.members[1].clone(), setup.target);
    tokio::spawn(async move {
        let _ = member.report_batch(target, honest).await;
    });
    let mut started = setup.validations.started.subscribe();
    let honest_started = tokio::time::timeout(
        Duration::from_secs(5),
        started.wait_for(|started| started.contains(&digest)),
    )
    .await
    .is_ok();
    setup.release.send_replace(true);

    assert!(flood_peak > 0, "no flooded report reached validation");
    assert!(
        honest_started,
        "another member's report did not reach validation while one member flooded the receiver"
    );
    assert!(
        flood_peak <= MEMBER_BOUND,
        "{flood_peak} reports from the flooding member were in validation at once; the receiver \
         should hold one member to at most {MEMBER_BOUND}"
    );
}
