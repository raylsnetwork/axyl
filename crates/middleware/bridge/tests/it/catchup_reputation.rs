//! A catching-up node stores the reputation scores it computes, never the ones a peer sent (#377).
//!
//! No digest or signature covers the scores in a consensus header, so a peer can send anything.
//! The next caught-up block carries the stored scores over, and older builds, or a restarted node
//! that cannot recompute them, rebuild the leader schedule from them, so the subscriber must
//! replace them before it saves the row.

use crate::committee_change::{assert_stored, send_until_taken, spawn};
use rayls_consensus_primary::{ConsensusBus, NodeMode};
use rayls_infrastructure_storage::{
    mem_db::MemDatabase, tables::ConsensusBlocks, ConsensusStore as _,
};
use rayls_infrastructure_types::{
    now, AuthorityIdentifier, Certificate, CertificateDigest, CommittedSubDag, Committee,
    ConsensusHeader, Database as _, Hash as _, HeaderBuilder, RaylsSender as _, ReputationScores,
    Round, B256, CONSENSUS_SCHEDULE_CHANGE_SUB_DAGS,
};
use rayls_testing_test_utils::CommitteeFixture;
use std::collections::BTreeSet;

/// The leader round of the last commit of the first schedule window in epoch 0.
const LAST: Round = 2 * CONSENSUS_SCHEDULE_CHANGE_SUB_DAGS - 2;

/// What a peer can send: every member at `u64::MAX`, marked final of schedule. The set has the
/// committee's shape, so a check of the shape alone would keep it: only a recompute replaces it.
fn poisoned(committee: &Committee) -> ReputationScores {
    let mut scores = ReputationScores::new(committee);
    for authority in committee.authorities() {
        scores.add_score(&authority.id(), u64::MAX);
    }
    scores.final_of_schedule = true;
    scores
}

/// `author`'s certificate of `round` in epoch 0, with `parents`.
fn certificate(
    fixture: &CommitteeFixture<MemDatabase>,
    author: &AuthorityIdentifier,
    round: Round,
    parents: BTreeSet<CertificateDigest>,
) -> Certificate {
    let header = HeaderBuilder::default()
        .author(author.clone())
        .round(round)
        .epoch(0)
        .parents(parents)
        .created_at(now())
        .build();
    fixture.certificate(&header)
}

/// One certificate per authority in the round after `leader`, where only the first `voters`
/// authorities reference `leader`.
fn round_after(
    fixture: &CommitteeFixture<MemDatabase>,
    leader: &Certificate,
    voters: usize,
) -> Vec<Certificate> {
    fixture
        .authorities()
        .enumerate()
        .map(|(i, authority)| {
            let parents = if i < voters {
                BTreeSet::from([leader.digest()])
            } else {
                fixture.genesis().collect()
            };
            certificate(fixture, &authority.id(), leader.round() + 1, parents)
        })
        .collect()
}

/// Header `number` on `parent_hash` committing `certificates` then `leader`, with poisoned scores.
fn poisoned_header(
    committee: &Committee,
    number: u64,
    parent_hash: B256,
    mut certificates: Vec<Certificate>,
    leader: Certificate,
) -> ConsensusHeader {
    certificates.push(leader.clone());
    let sub_dag = CommittedSubDag::new(certificates, leader, 0, poisoned(committee), None);
    ConsensusHeader { parent_hash, sub_dag, number, extra: B256::default() }
}

/// The last three commits of a schedule window reach an observer with poisoned scores. Commit 1
/// has no previous sub dag, so it scores nobody. Three authorities reference leader 1 in the next
/// round and two reference leader 2, so commits 2 and 3 score them on top of the row stored
/// before. The outputs sent on and the stored rows must hold these scores, not the peer's.
#[tokio::test]
async fn catchup_stores_local_reputation_scores() -> eyre::Result<()> {
    let mode = NodeMode::Observer;
    let fixture = CommitteeFixture::builder(MemDatabase::default).build();
    let committee = fixture.committee();
    let ids: Vec<_> = fixture.authorities().map(|a| a.id()).collect();
    assert_eq!(ids.len(), 4);
    let mut config = fixture.first_authority().consensus_config().clone();
    // Boundary unknown, so the epoch cut keeps every commit.
    config.set_epoch_boundary(u64::MAX);

    let leader1 = certificate(&fixture, &ids[0], LAST - 4, fixture.genesis().collect());
    let round2 = round_after(&fixture, &leader1, 3);
    let leader2 =
        certificate(&fixture, &ids[1], LAST - 2, round2.iter().map(|c| c.digest()).collect());
    let round3 = round_after(&fixture, &leader2, 2);
    let leader3 = certificate(&fixture, &ids[2], LAST, round3.iter().map(|c| c.digest()).collect());
    let expected_leader = leader3.digest();
    let genesis_parent = ConsensusHeader::default().digest();
    let header1 = poisoned_header(&committee, 1, genesis_parent, vec![], leader1);
    let header2 = poisoned_header(&committee, 2, header1.digest(), round2, leader2);
    let header3 = poisoned_header(&committee, 3, header2.digest(), round3, leader3);

    let scores = |points: [u64; 4], final_of_schedule| {
        let mut scores = ReputationScores::new(&committee);
        for (id, points) in ids.iter().zip(points) {
            scores.add_score(id, points);
        }
        scores.final_of_schedule = final_of_schedule;
        scores
    };
    let expected =
        [scores([0, 0, 0, 0], false), scores([1, 1, 1, 0], false), scores([2, 2, 1, 0], true)];

    let consensus_bus = ConsensusBus::new();
    let mut outputs = consensus_bus.consensus_output().subscribe();
    let task_manager = spawn(&config, mode, &[], &consensus_bus);
    for (header, expected) in [header1, header2, header3].into_iter().zip(&expected) {
        let number = header.number;
        let output = send_until_taken(&consensus_bus, &mut outputs, vec![header]).await?;
        assert_eq!(output.number, number, "commit {number} was skipped");
        assert_eq!(&output.sub_dag.reputation_score, expected, "output {number} scores");
    }

    assert_stored(mode, &config, task_manager, 3, expected_leader).await?;
    let store = config.node_storage();
    for (number, expected) in (1..).zip(&expected) {
        let stored = store.get::<ConsensusBlocks>(&number)?.expect("row is stored");
        assert_eq!(&stored.sub_dag.reputation_score, expected, "row {number} scores");
    }
    // What an older build, or a node that cannot recompute the scores, builds its leader schedule
    // from.
    let last_final = store.read_latest_commit_with_final_reputation_scores(0).expect("a final set");
    assert_eq!(last_final.reputation_score, expected[2]);
    // What a restarted node builds it from: the same scores, recomputed from the stored rows.
    let window = CONSENSUS_SCHEDULE_CHANGE_SUB_DAGS;
    let recomputed = store.read_sub_dag_with_local_scores(&committee, window, true)?;
    assert_eq!(recomputed.expect("a window end").reputation_score, expected[2]);

    Ok(())
}
