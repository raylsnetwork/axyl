//! NOTE: tests for this module are in test-utils storage_tests.rs to avoid circular dependancies.

use crate::tables::{ConsensusBlockNumbersByDigest, ConsensusBlocks, ConsensusBlocksCache};
use rayls_infrastructure_types::{
    AuthorityIdentifier, BlockHash, CommittedSubDag, Committee, ConsensusHeader, Database, DbTx,
    DbTxMut, Epoch, ReputationScores, Round,
};
use std::{cmp::max, collections::HashMap};
use tracing::{debug, warn};

/// [`ConsensusStore::read_sub_dag_with_local_scores`] walks back at most this many windows' worth
/// of rows (`MAX_RECOMPUTE_WINDOWS * window`). Scores restart only at a sub dag committed exactly
/// at a window's start, so honest chains usually restart within a window or two. Past the cap the
/// callers read the stored scores, as before.
const MAX_RECOMPUTE_WINDOWS: usize = 10;

/// Implement persistent storage of the consensus chain.
/// Uses DB tables:
///   - ConsensusBlocks
///   - ConsensusBlockNumbersByDigest
///   - ConsensusBlocksCache
pub trait ConsensusStore: Clone {
    /// Persist the sub dag to the consensus chain for some storage tests.
    /// This uses garbage parent hash and number and is ONLY for testing.
    /// As a test only function this will panic if unable to write the sub dag
    /// to the consensus chain
    fn write_subdag_for_test(&self, number: u64, sub_dag: CommittedSubDag);

    /// Clear the consensus chain, ONLY for testing.
    /// Will panic on an error.
    fn clear_consensus_chain_for_test(&self);

    /// Load the last committed round of each validator.
    fn read_last_committed(&self, epoch: Epoch) -> HashMap<AuthorityIdentifier, Round>;

    /// Returns the latest subdag committed. If none is committed yet, then
    /// None is returned instead.
    fn get_latest_sub_dag(&self) -> Option<CommittedSubDag>;

    /// Reads from storage the latest commit sub dag from the epoch where its
    /// ReputationScores are marked as "final". If none exists then this
    /// method returns `None`.
    ///
    /// The stored scores and flag are not covered by the block digest, so a row stored from a
    /// peer may hold anything. Prefer [`Self::read_sub_dag_with_local_scores`], and use this only
    /// when that cannot recompute the scores.
    fn read_latest_commit_with_final_reputation_scores(
        &self,
        epoch: Epoch,
    ) -> Option<CommittedSubDag>;

    /// The newest stored sub dag of `committee`'s epoch, or with `window_end_only` the newest one
    /// that ends a schedule window, with its reputation scores recomputed from the stored rows
    /// instead of read from them.
    ///
    /// Stored scores are not covered by the block digest, so a row an older build stored from a
    /// peer may hold any scores. This walks back from that sub dag to where
    /// [`ReputationScores::resolve`] last restarted the scores (a sub dag at the start of a window,
    /// the epoch's first sub dag or the chain's first one) and runs `resolve` forward over the
    /// rows' certificates and leaders, which the digest covers. On a store no peer scores reached,
    /// that gives the stored scores back exactly.
    ///
    /// `Ok(None)` when no such sub dag is stored above the newest row of an earlier epoch, as the
    /// stored-score reads do. An error when the scores cannot be recomputed: a row on the way is
    /// missing or does not link to the next one, the newest row is in a later epoch, or no restart
    /// is found within `MAX_RECOMPUTE_WINDOWS` windows' worth of rows. The caller then reads the
    /// stored scores as before.
    fn read_sub_dag_with_local_scores(
        &self,
        committee: &Committee,
        num_sub_dags_per_schedule: u32,
        window_end_only: bool,
    ) -> eyre::Result<Option<CommittedSubDag>>;

    /// The canonical row `number` with its reputation scores recomputed from the stored rows, as
    /// [`Self::read_sub_dag_with_local_scores`] recomputes them. `Ok(None)` when there is no row
    /// `number` or it is not in `committee`'s epoch, and an error when its scores cannot be
    /// recomputed.
    fn read_row_with_local_scores(
        &self,
        committee: &Committee,
        num_sub_dags_per_schedule: u32,
        number: u64,
    ) -> eyre::Result<Option<ConsensusHeader>>;

    /// Get a canonical ConsensusHeader by hash.
    fn get_canonical_consensus_by_hash(&self, hash: BlockHash) -> Option<ConsensusHeader>;
    /// Gets a ConsensusHeader by hash (canonical or cache).
    fn get_consensus_by_hash(&self, hash: BlockHash) -> Option<ConsensusHeader>;
    /// Get a ConsensusHeader by number (canonical or cache).
    fn get_consensus_by_number(&self, number: u64) -> Option<ConsensusHeader>;
}

impl<DB: Database> ConsensusStore for DB {
    fn write_subdag_for_test(&self, number: u64, sub_dag: CommittedSubDag) {
        let header = ConsensusHeader { number, sub_dag, ..Default::default() };
        self.with_write_txn(|txn| {
            txn.insert::<ConsensusBlocks>(&header.number, &header)?;
            txn.insert::<ConsensusBlockNumbersByDigest>(&header.digest(), &header.number)?;
            Ok(())
        })
        .expect("error saving a consensus header to persistant storage!");
    }

    fn clear_consensus_chain_for_test(&self) {
        self.with_write_txn(|txn| {
            txn.clear_table::<ConsensusBlocks>()?;
            txn.clear_table::<ConsensusBlockNumbersByDigest>()?;
            Ok(())
        })
        .expect("failed to clear consensus blocks");
    }

    fn read_last_committed(&self, epoch: Epoch) -> HashMap<AuthorityIdentifier, Round> {
        let blocks: Vec<ConsensusHeader> = self
            .with_read_txn(|txn| {
                Ok(txn.reverse_iter::<ConsensusBlocks>().take(50).map(|(_, block)| block).collect())
            })
            .unwrap_or_default();

        let mut res = HashMap::new();
        for block in blocks {
            if block.sub_dag.leader_epoch() != epoch {
                continue;
            }

            let id = block.sub_dag.leader.origin().clone();
            let round = block.sub_dag.leader_round();
            res.entry(id).and_modify(|r| *r = max(*r, round)).or_insert(round);

            for c in &block.sub_dag.certificates {
                res.entry(c.origin().clone())
                    .and_modify(|r| *r = max(*r, c.round()))
                    .or_insert_with(|| c.round());
            }
        }
        res
    }

    fn get_latest_sub_dag(&self) -> Option<CommittedSubDag> {
        self.last_record::<ConsensusBlocks>().map(|(_, block)| block.sub_dag)
    }

    fn read_latest_commit_with_final_reputation_scores(
        &self,
        epoch: Epoch,
    ) -> Option<CommittedSubDag> {
        self.with_read_txn(|txn| {
            for (_, block) in txn.reverse_iter::<ConsensusBlocks>() {
                let commit = block.sub_dag;

                // ignore previous epochs
                if commit.leader_epoch() < epoch {
                    debug!("No final reputation scores have been found");
                    return Ok(None);
                }

                // Found a final of schedule score, return immediately
                if commit.reputation_score.final_of_schedule {
                    debug!(
                        "Found latest final reputation scores: {:?} from commit",
                        commit.reputation_score,
                    );
                    return Ok(Some(commit));
                }
            }

            debug!("No final reputation scores have been found");
            Ok(None)
        })
        .unwrap_or(None)
    }

    fn read_sub_dag_with_local_scores(
        &self,
        committee: &Committee,
        num_sub_dags_per_schedule: u32,
        window_end_only: bool,
    ) -> eyre::Result<Option<CommittedSubDag>> {
        let epoch = committee.epoch();
        let window = num_sub_dags_per_schedule;
        self.with_read_txn(|txn| {
            let mut rows = txn.reverse_iter::<ConsensusBlocks>().map(|(_, row)| row);

            // The target: the newest row of the epoch, or the newest one ending a window. Which
            // rows end a window comes from the leader nonce, never from the stored flag.
            let target = loop {
                let Some(row) = rows.next() else { return Ok(None) };
                let row_epoch = row.sub_dag.leader_epoch();
                if row_epoch < epoch {
                    return Ok(None);
                }
                if row_epoch > epoch {
                    eyre::bail!("row {} is in epoch {row_epoch}, after {epoch}", row.number);
                }
                if !window_end_only
                    || ReputationScores::ends_window(row.sub_dag.leader.nonce(), window)
                {
                    break row;
                }
            };
            // The rows below the target, newest first, continue the same walk.
            let target = recompute_scores(committee, window, target, |_| Ok(rows.next()))?;
            Ok(Some(target.sub_dag))
        })
    }

    fn read_row_with_local_scores(
        &self,
        committee: &Committee,
        num_sub_dags_per_schedule: u32,
        number: u64,
    ) -> eyre::Result<Option<ConsensusHeader>> {
        self.with_read_txn(|txn| {
            let Some(target) = txn.get::<ConsensusBlocks>(&number)? else { return Ok(None) };
            if target.sub_dag.leader_epoch() != committee.epoch() {
                return Ok(None);
            }
            let row_below = |newer: &ConsensusHeader| match newer.number.checked_sub(1) {
                Some(below) => txn.get::<ConsensusBlocks>(&below),
                None => Ok(None),
            };
            recompute_scores(committee, num_sub_dags_per_schedule, target, row_below).map(Some)
        })
    }

    fn get_canonical_consensus_by_hash(&self, hash: BlockHash) -> Option<ConsensusHeader> {
        let number = self.get::<ConsensusBlockNumbersByDigest>(&hash).ok().flatten()?;
        self.get::<ConsensusBlocks>(&number)
            .ok()
            .flatten()
            .and_then(|block| (block.digest() == hash).then_some(block))
    }

    fn get_consensus_by_hash(&self, hash: BlockHash) -> Option<ConsensusHeader> {
        let number = self.get::<ConsensusBlockNumbersByDigest>(&hash).ok().flatten()?;
        // Guard digest == hash per row, before falling back: a present-but-divergent canonical
        // row at this number must not mask a cache row whose digest actually equals `hash`, else a
        // header the node holds is reported missing.
        self.get::<ConsensusBlocks>(&number).ok().flatten().filter(|b| b.digest() == hash).or_else(
            || {
                self.get::<ConsensusBlocksCache>(&number)
                    .ok()
                    .flatten()
                    .filter(|b| b.digest() == hash)
            },
        )
    }

    fn get_consensus_by_number(&self, number: u64) -> Option<ConsensusHeader> {
        self.get::<ConsensusBlocks>(&number)
            .ok()
            .flatten()
            .or_else(|| self.get::<ConsensusBlocksCache>(&number).ok().flatten())
    }
}

/// `target` with its reputation scores recomputed from the stored rows below it, which `row_below`
/// returns one at a time for the row passed (the next stored row under it, or `None`).
///
/// Walks back to where [`ReputationScores::resolve`] last restarted the scores: a sub dag committed
/// exactly at a window's start, the epoch's first sub dag or the chain's first one. Every row on
/// the way must be the parent of the one above it. Then runs `resolve` forward over the rows'
/// certificates and leaders, which the digest covers. Errors when a row is missing or does not
/// link, a row is in a later epoch than `committee`, or no restart is found within
/// `MAX_RECOMPUTE_WINDOWS` windows' worth of rows.
fn recompute_scores(
    committee: &Committee,
    window: u32,
    target: ConsensusHeader,
    mut row_below: impl FnMut(&ConsensusHeader) -> eyre::Result<Option<ConsensusHeader>>,
) -> eyre::Result<ConsensusHeader> {
    let epoch = committee.epoch();
    let max_rows = MAX_RECOMPUTE_WINDOWS * window as usize;
    let genesis_parent = ConsensusHeader::default().digest();
    // `previous` is the sub dag `resolve` saw before the oldest kept row: only its leader is read
    // there, since the scores restart.
    let mut kept = vec![target];
    let previous = loop {
        let newer = kept.last().expect("kept starts with the target");
        if newer.parent_hash == genesis_parent {
            break None;
        }
        let Some(older) = row_below(newer)? else {
            eyre::bail!("row {} is missing", newer.number.saturating_sub(1));
        };
        if older.number + 1 != newer.number || older.digest() != newer.parent_hash {
            eyre::bail!("row {} is not the parent of row {}", older.number, newer.number);
        }
        let older_epoch = older.sub_dag.leader_epoch();
        if older_epoch < epoch {
            // `newer` is the epoch's first sub dag: no previous sub dag, as Bullshark starts each
            // epoch.
            break None;
        }
        if older_epoch > epoch {
            eyre::bail!("row {} is in epoch {older_epoch}, after {epoch}", older.number);
        }
        if ReputationScores::starts_window(newer.sub_dag.leader.nonce(), window) {
            break Some(older.sub_dag);
        }
        kept.push(older);
        if kept.len() > max_rows {
            eyre::bail!("no window start in the {max_rows} rows below row {}", kept[0].number);
        }
    };

    // Oldest first, the target last.
    let mut rows = kept.into_iter().rev();
    let mut previous = previous;
    loop {
        let mut row = rows.next().expect("kept ends with the target");
        let local = ReputationScores::resolve(
            committee,
            previous.as_ref(),
            &row.sub_dag.certificates,
            row.sub_dag.leader.nonce(),
            window,
        );
        let is_target = rows.len() == 0;
        if is_target && row.sub_dag.reputation_score != local {
            warn!(
                target: "consensus::reputation",
                number = row.number,
                "stored reputation scores differ from the ones recomputed from the stored blocks, using the recomputed ones"
            );
        }
        row.sub_dag.reputation_score = local;
        if is_target {
            return Ok(row);
        }
        previous = Some(row.sub_dag);
    }
}

// NOTE: tests for this module are in test-utils storage_tests.rs to avoid circular dependancies.
