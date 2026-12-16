//! A catching-up node waits for its consensus DB writer instead of queueing writes without limit.
//!
//! Replay commits outputs faster than the background writer applies them, and queued rows cannot
//! leave memory, so an unchecked replay of a long epoch grows the queue to over a million writes.

use crate::committee_change::{send_until_taken, spawn};
use rayls_consensus_primary::{ConsensusBus, NodeMode};
use rayls_infrastructure_config::ConsensusConfig;
use rayls_infrastructure_storage::mem_db::{MemDatabase, MemDbTx, MemDbTxMut};
use rayls_infrastructure_types::{
    now, CommittedSubDag, ConsensusHeader, ConsensusOutput, DBIter, DBRawIter, Database,
    HeaderBuilder, RaylsReceiver, RaylsSender as _, ReputationScores, Table, TaskManager, B256,
};
use rayls_testing_test_utils::CommitteeFixture;
use std::{future::Future, time::Duration};
use tokio::{sync::watch, time::timeout};

/// How long the subscriber gets for each step.
const WAIT: Duration = Duration::from_secs(10);

/// Commits replayed: more than the subscriber may commit without waiting for the writer.
const COMMITS: u64 = 100;

/// Commits the subscriber makes before it waits for the writer (`CATCHUP_PERSIST_INTERVAL`).
const INTERVAL: u64 = 32;

/// A [`MemDatabase`] whose `persist` waits until the test lets the writer catch up.
#[derive(Clone, Debug)]
struct StalledWriterDb {
    inner: MemDatabase,
    /// Set by the test once the writer may catch up.
    released: watch::Sender<bool>,
    /// The number of `persist` calls so far.
    persists: watch::Sender<usize>,
}

impl Default for StalledWriterDb {
    fn default() -> Self {
        Self {
            inner: MemDatabase::default(),
            released: watch::channel(false).0,
            persists: watch::channel(0).0,
        }
    }
}

impl StalledWriterDb {
    /// Waits until the subscriber is waiting for the writer.
    async fn persist_called(&self) -> eyre::Result<()> {
        timeout(WAIT, self.persists.subscribe().wait_for(|calls| *calls > 0))
            .await
            .map_err(|_| eyre::eyre!("catch-up never waited for the writer"))??;
        Ok(())
    }
}

impl Database for StalledWriterDb {
    type TX<'txn>
        = MemDbTx<'txn>
    where
        Self: 'txn;

    type TXMut<'txn>
        = MemDbTxMut<'txn>
    where
        Self: 'txn;

    fn persist(&self) -> impl Future<Output = eyre::Result<()>> + Send {
        self.persists.send_modify(|calls| *calls += 1);
        let mut released = self.released.subscribe();
        async move {
            released.wait_for(|released| *released).await?;
            Ok(())
        }
    }

    fn open_table<T: Table>(&self) -> eyre::Result<()> {
        self.inner.open_table::<T>()
    }
    fn read_txn(&self) -> eyre::Result<Self::TX<'_>> {
        self.inner.read_txn()
    }
    fn write_txn(&self) -> eyre::Result<Self::TXMut<'_>> {
        self.inner.write_txn()
    }
    fn contains_key<T: Table>(&self, key: &T::Key) -> eyre::Result<bool> {
        self.inner.contains_key::<T>(key)
    }
    fn get<T: Table>(&self, key: &T::Key) -> eyre::Result<Option<T::Value>> {
        self.inner.get::<T>(key)
    }
    fn insert<T: Table>(&self, key: &T::Key, value: &T::Value) -> eyre::Result<()> {
        self.inner.insert::<T>(key, value)
    }
    fn remove<T: Table>(&self, key: &T::Key) -> eyre::Result<()> {
        self.inner.remove::<T>(key)
    }
    fn clear_table<T: Table>(&self) -> eyre::Result<()> {
        self.inner.clear_table::<T>()
    }
    fn is_empty<T: Table>(&self) -> bool {
        self.inner.is_empty::<T>()
    }
    fn iter<T: Table>(&self) -> DBIter<'_, T> {
        self.inner.iter::<T>()
    }
    fn raw_iter<T: Table>(&self) -> DBRawIter<'_> {
        self.inner.raw_iter::<T>()
    }
    fn skip_to<T: Table>(&self, key: &T::Key) -> eyre::Result<DBIter<'_, T>> {
        self.inner.skip_to::<T>(key)
    }
    fn reverse_iter<T: Table>(&self) -> DBIter<'_, T> {
        self.inner.reverse_iter::<T>()
    }
    fn reverse_raw_iter<T: Table>(&self) -> DBRawIter<'_> {
        self.inner.reverse_raw_iter::<T>()
    }
    fn record_prior_to<T: Table>(&self, key: &T::Key) -> Option<(T::Key, T::Value)> {
        self.inner.record_prior_to::<T>(key)
    }
    fn last_record<T: Table>(&self) -> Option<(T::Key, T::Value)> {
        self.inner.last_record::<T>()
    }
}

/// A chain of [`COMMITS`] commits without batches, starting at consensus block 1.
fn chain(fixture: &CommitteeFixture<StalledWriterDb>) -> Vec<ConsensusHeader> {
    let author = fixture.first_authority().id();
    let mut parent_hash = ConsensusHeader::default().digest();
    (1..=COMMITS)
        .map(|number| {
            let header = HeaderBuilder::default()
                .author(author.clone())
                .round(2 * number as u32)
                .epoch(0)
                .parents(fixture.genesis().collect())
                .created_at(now())
                .build();
            let leader = fixture.certificate(&header);
            let scores = ReputationScores::default();
            let sub_dag = CommittedSubDag::new(vec![leader.clone()], leader, number, scores, None);
            let header = ConsensusHeader { parent_hash, sub_dag, number, extra: B256::default() };
            parent_hash = header.digest();
            header
        })
        .collect()
}

/// Starts an observer, has it replay the chain, and returns once it waits for the writer.
async fn replay_until_stalled() -> eyre::Result<(
    ConsensusConfig<StalledWriterDb>,
    TaskManager,
    impl RaylsReceiver<ConsensusOutput>,
)> {
    let fixture = CommitteeFixture::builder(StalledWriterDb::default).build();
    let mut config = fixture.first_authority().consensus_config().clone();
    // Boundary unknown, so the epoch cut keeps every commit.
    config.set_epoch_boundary(u64::MAX);
    let mut headers = chain(&fixture);
    let rest = headers.split_off(1);

    let consensus_bus = ConsensusBus::new();
    let mut outputs = consensus_bus.subscribe_consensus_output();
    let task_manager = spawn(&config, NodeMode::Observer, &[], &consensus_bus);
    let first = send_until_taken(&consensus_bus, &mut outputs, headers).await?;
    assert_eq!(first.number, 1);
    for header in rest {
        consensus_bus.consensus_header().send(header).await?;
    }
    config.node_storage().persist_called().await?;
    Ok((config, task_manager, outputs))
}

/// Catch-up stops committing while the writer is behind, and commits the rest once it catches up.
#[tokio::test]
async fn catchup_waits_for_the_consensus_db_writer() -> eyre::Result<()> {
    let (config, _task_manager, mut outputs) = replay_until_stalled().await?;

    // Every output sent before the wait is already in the channel; nothing may follow them.
    let mut last = 1;
    while let Ok(output) = timeout(Duration::from_millis(500), outputs.recv()).await {
        last = output.expect("consensus output channel open").number;
    }
    assert_eq!(last, INTERVAL, "catch-up must stop after {INTERVAL} outputs");

    config.node_storage().released.send_replace(true);
    while last < COMMITS {
        let output = timeout(WAIT, outputs.recv())
            .await
            .map_err(|_| eyre::eyre!("catch-up did not resume after commit {last}"))?
            .expect("consensus output channel open");
        assert_eq!(output.number, last + 1, "catch-up skipped a commit");
        last = output.number;
    }
    Ok(())
}

/// A shutdown does not wait for the writer: the node's own shutdown flush does that.
#[tokio::test]
async fn shutdown_interrupts_the_wait_for_the_writer() -> eyre::Result<()> {
    let (config, mut task_manager, _outputs) = replay_until_stalled().await?;

    config.shutdown().notify();
    let stopped = timeout(WAIT, task_manager.join(config.shutdown().clone())).await;
    assert!(matches!(stopped, Ok(Ok(()))), "subscriber did not stop cleanly: {stopped:?}");
    Ok(())
}
