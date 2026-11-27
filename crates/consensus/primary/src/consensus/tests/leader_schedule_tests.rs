//! Leader schedule tests

use crate::consensus::{
    state::latest_sub_dag_from_store, Bullshark, ConsensusMetrics, ConsensusState, Dag,
    LeaderSchedule, LeaderSwapTable,
};
use rayls_consensus_primary::test_utils::{
    make_certificates_with_epoch, make_certificates_with_slow_nodes, mock_certificate,
};
use rayls_infrastructure_storage::{
    mem_db::MemDatabase,
    open_db,
    tables::{ConsensusBlockNumbersByDigest, ConsensusBlocks},
    ConsensusStore,
};
use rayls_infrastructure_types::{
    AuthorityIdentifier, Certificate, CommittedSubDag, Committee, ConsensusHeader, Database as _,
    DbTxMut as _, Hash as _, ReputationScores, Round, B256, CONSENSUS_SCHEDULE_CHANGE_SUB_DAGS,
};
use rayls_testing_test_utils_committee::CommitteeFixture;
use std::{collections::BTreeSet, num::NonZeroUsize, sync::Arc};
use tempfile::TempDir;

#[tokio::test]
async fn test_leader_swap_table() {
    // GIVEN
    let fixture = CommitteeFixture::builder(MemDatabase::default).build();
    let committee = fixture.committee();

    // the authority ids
    let authority_ids: Vec<AuthorityIdentifier> = fixture.authorities().map(|a| a.id()).collect();

    // Adding some scores
    let mut scores = ReputationScores::new(&committee);
    scores.final_of_schedule = true;
    for (score, id) in authority_ids.iter().enumerate() {
        scores.add_score(id, score as u64);
    }

    let table = LeaderSwapTable::new(&committee, 2, &scores, 33);

    // Only one bad authority should be calculated since all have equal stake
    assert_eq!(table.bad_nodes.len(), 1);

    // now first three should be swapped, whereas the others should not return anything
    for (index, id) in authority_ids.iter().enumerate() {
        if index < 1 {
            let s = table.swap(id, index as Round).unwrap();

            // make sure that the returned node is amongst the good nodes
            assert!(table.good_nodes.contains(&s));
        } else {
            assert!(table.swap(id, index as Round).is_none());
        }
    }

    // Now we create a larger committee with more score variation - still all the authorities have
    // equal stake.
    let fixture = CommitteeFixture::builder(MemDatabase::default)
        .committee_size(NonZeroUsize::new(10).unwrap())
        .build();
    let committee = fixture.committee();

    // the authority ids
    let authority_ids: Vec<AuthorityIdentifier> = fixture.authorities().map(|a| a.id()).collect();

    // Adding some scores
    let mut scores = ReputationScores::new(&committee);
    scores.final_of_schedule = true;
    for (score, id) in authority_ids.iter().enumerate() {
        scores.add_score(id, score as u64);
    }

    // We expect the first 3 authorities (f) to be amongst the bad nodes
    let table = LeaderSwapTable::new(&committee, 2, &scores, 33);

    assert_eq!(table.bad_nodes.len(), 2);
    assert!(table.bad_nodes.contains_key(&authority_ids[0]));
    assert!(table.bad_nodes.contains_key(&authority_ids[1]));

    // now first three should be swapped, whereas the others should not return anything
    for (index, id) in authority_ids.iter().enumerate() {
        if index < 2 {
            let s = table.swap(id, index as Round).unwrap();

            // make sure that the returned node is amongst the good nodes
            assert!(table.good_nodes.contains(&s));
        } else {
            assert!(table.swap(id, index as Round).is_none());
        }
    }

    // Adding some scores
    // Add three bad nodes, make sure only bad nodes.
    let mut scores = ReputationScores::new(&committee);
    scores.final_of_schedule = true;
    for (i, id) in authority_ids.iter().enumerate() {
        scores.add_score(id, if i < 7 { 10 } else { 2 });
    }

    // We expect the 3 authorities (f) to be amongst the bad nodes
    let table = LeaderSwapTable::new(&committee, 2, &scores, 33);

    // All other nodes same score so all "good"
    assert_eq!(table.good_nodes.len(), 7);
    assert_eq!(table.bad_nodes.len(), 3);
    assert!(table.bad_nodes.contains_key(&authority_ids[7]));
    assert!(table.bad_nodes.contains_key(&authority_ids[8]));
    assert!(table.bad_nodes.contains_key(&authority_ids[9]));

    // now first three should be swapped, whereas the others should not return anything
    for (index, id) in authority_ids.iter().enumerate() {
        if index < 7 {
            assert!(table.swap(id, index as Round).is_none());
        } else {
            let s = table.swap(id, index as Round).unwrap();

            // make sure that the returned node is amongst the good nodes
            assert!(table.good_nodes.contains(&s));
        }
    }

    // Adding some scores
    // Add one bad nodes, make sure only bad nodes.
    let mut scores = ReputationScores::new(&committee);
    scores.final_of_schedule = true;
    for (i, id) in authority_ids.iter().enumerate() {
        scores.add_score(id, if i < 9 { 10 } else { 0 });
    }

    // We expect the 3 authorities (f) to be amongst the bad nodes
    let table = LeaderSwapTable::new(&committee, 2, &scores, 33);

    // All other nodes same score so all "good"
    assert_eq!(table.good_nodes.len(), 9);
    assert_eq!(table.bad_nodes.len(), 1);
    assert!(table.bad_nodes.contains_key(&authority_ids[9]));

    // now first three should be swapped, whereas the others should not return anything
    for (index, id) in authority_ids.iter().enumerate() {
        if index < 9 {
            assert!(table.swap(id, index as Round).is_none());
        } else {
            let s = table.swap(id, index as Round).unwrap();

            // make sure that the returned node is amongst the good nodes
            assert!(table.good_nodes.contains(&s));
        }
    }

    // Adding some scores
    // Add three bad nodes with varied scores, make sure only bad nodes.
    let mut scores = ReputationScores::new(&committee);
    scores.final_of_schedule = true;
    let mut bad_score = 4;
    for (i, id) in authority_ids.iter().enumerate() {
        scores.add_score(
            id,
            if i < 7 {
                10
            } else {
                bad_score -= 1;
                bad_score
            },
        );
    }

    // We expect the 3 authorities (f) to be amongst the bad nodes
    let table = LeaderSwapTable::new(&committee, 2, &scores, 33);

    // All other nodes same score so all "good"
    assert_eq!(table.good_nodes.len(), 7);
    assert_eq!(table.bad_nodes.len(), 3);
    assert!(table.bad_nodes.contains_key(&authority_ids[7]));
    assert!(table.bad_nodes.contains_key(&authority_ids[8]));
    assert!(table.bad_nodes.contains_key(&authority_ids[9]));

    // now first three should be swapped, whereas the others should not return anything
    for (index, id) in authority_ids.iter().enumerate() {
        if index < 7 {
            assert!(table.swap(id, index as Round).is_none());
        } else {
            let s = table.swap(id, index as Round).unwrap();

            // make sure that the returned node is amongst the good nodes
            assert!(table.good_nodes.contains(&s));
        }
    }

    // Adding some scores
    // Add three bad nodes with varied scores, varied good nodes.
    let mut scores = ReputationScores::new(&committee);
    scores.final_of_schedule = true;
    let mut bad_score = 4;
    for (i, id) in authority_ids.iter().enumerate() {
        scores.add_score(
            id,
            if i < 7 {
                match i {
                    0 => 9,
                    1 => 10,
                    2 => 8,
                    3 => 9,
                    4 => 7,
                    5 => 6,
                    6 => 10,
                    _ => panic!("invalid index"),
                }
            } else {
                bad_score -= 1;
                bad_score
            },
        );
    }

    // We expect the 3 authorities (f) to be amongst the bad nodes
    let table = LeaderSwapTable::new(&committee, 2, &scores, 33);

    // All other nodes excpet one are "good", the score 6 is Ok but not able to swap for a bad.
    assert_eq!(table.good_nodes.len(), 6);
    assert_eq!(table.bad_nodes.len(), 3);
    assert!(table.bad_nodes.contains_key(&authority_ids[7]));
    assert!(table.bad_nodes.contains_key(&authority_ids[8]));
    assert!(table.bad_nodes.contains_key(&authority_ids[9]));

    // now first three should be swapped, whereas the others should not return anything
    for (index, id) in authority_ids.iter().enumerate() {
        if index < 7 {
            assert!(table.swap(id, index as Round).is_none());
        } else {
            let s = table.swap(id, index as Round).unwrap();

            // make sure that the returned node is amongst the good nodes
            assert!(table.good_nodes.contains(&s));
        }
    }

    // Adding some scores
    // Add two bad nodes with varied scores, varied good nodes.
    let mut scores = ReputationScores::new(&committee);
    scores.final_of_schedule = true;
    let mut bad_score = 2;
    for (i, id) in authority_ids.iter().enumerate() {
        scores.add_score(
            id,
            if i < 8 {
                match i {
                    0 => 9,
                    1 => 6,
                    2 => 8,
                    3 => 9,
                    4 => 5,
                    5 => 6,
                    6 => 10,
                    7 => 9,
                    _ => panic!("invalid index"),
                }
            } else {
                bad_score -= 1;
                bad_score
            },
        );
    }

    // We expect the 3 authorities (f) to be amongst the bad nodes
    let table = LeaderSwapTable::new(&committee, 2, &scores, 33);

    // All other nodes except two are "good", the score 6 or less is Ok but not able to swap for a
    // bad.
    assert_eq!(table.good_nodes.len(), 5);
    assert_eq!(table.bad_nodes.len(), 2);
    assert!(table.bad_nodes.contains_key(&authority_ids[8]));
    assert!(table.bad_nodes.contains_key(&authority_ids[9]));

    // now first three should be swapped, whereas the others should not return anything
    for (index, id) in authority_ids.iter().enumerate() {
        if index < 8 {
            assert!(table.swap(id, index as Round).is_none());
        } else {
            let s = table.swap(id, index as Round).unwrap();

            // make sure that the returned node is amongst the good nodes
            assert!(table.good_nodes.contains(&s));
        }
    }

    // Adding some scores
    // Add two bad nodes with varied scores, varied good nodes.
    let mut scores = ReputationScores::new(&committee);
    scores.final_of_schedule = true;
    for (i, id) in authority_ids.iter().enumerate() {
        scores.add_score(
            id,
            match i {
                0 => 1,
                1 => 0,
                2 => 8,
                3 => 9,
                4 => 5,
                5 => 2,
                6 => 10,
                7 => 9,
                8 => 6,
                9 => 6,
                _ => panic!("invalid index"),
            },
        );
    }

    // We expect the 3 authorities (f) to be amongst the bad nodes
    let table = LeaderSwapTable::new(&committee, 2, &scores, 33);

    // All other nodes except two are "good", the score 6 or less is Ok but not able to swap for a
    // bad.
    assert_eq!(table.good_nodes.len(), 4);
    assert_eq!(table.bad_nodes.len(), 3);
    assert!(table.bad_nodes.contains_key(&authority_ids[0]));
    assert!(table.bad_nodes.contains_key(&authority_ids[1]));
    assert!(table.bad_nodes.contains_key(&authority_ids[5]));
    // Tested the swap function a bunch already.

    // Adding some scores
    // Add two bad nodes with varied scores, varied good nodes.
    let mut scores = ReputationScores::new(&committee);
    scores.final_of_schedule = true;
    for (i, id) in authority_ids.iter().enumerate() {
        scores.add_score(
            id,
            match i {
                0 => 3,
                1 => 2,
                2 => 8,
                3 => 9,
                4 => 5,
                5 => 2,
                6 => 10,
                7 => 9,
                8 => 6,
                9 => 6,
                _ => panic!("invalid index"),
            },
        );
    }

    // We expect the 3 authorities (f) to be amongst the bad nodes
    let table = LeaderSwapTable::new(&committee, 2, &scores, 33);

    // All other nodes except two are "good", the score 6 or less is Ok but not able to swap for a
    // bad.
    assert_eq!(table.good_nodes.len(), 4);
    assert_eq!(table.bad_nodes.len(), 3);
    assert!(table.bad_nodes.contains_key(&authority_ids[0]));
    assert!(table.bad_nodes.contains_key(&authority_ids[1]));
    assert!(table.bad_nodes.contains_key(&authority_ids[5]));
    // Tested the swap function a bunch already.
}

#[tokio::test]
async fn test_leader_schedule() {
    // GIVEN
    let fixture = CommitteeFixture::builder(MemDatabase::default).build();
    let committee = fixture.committee();
    // protocol_config.set_consensus_bad_nodes_stake_threshold(33);

    // the authority ids
    let authority_ids: Vec<AuthorityIdentifier> = fixture.authorities().map(|a| a.id()).collect();

    // Create a leader schedule with a default swap table, so no authority will be swapped.
    let schedule = LeaderSchedule::new(committee.clone(), LeaderSwapTable::default());

    // Call the leader for round 2. It should give us the validator of position 0
    let original_leader = authority_ids.first().unwrap().clone();
    let leader_2 = schedule.leader(2);

    assert_eq!(leader_2.id(), original_leader);

    // Now update the scores to consider the authority of position 0 as slow
    let mut scores = ReputationScores::new(&committee);
    scores.final_of_schedule = true;
    for (score, id) in authority_ids.iter().enumerate() {
        scores.add_score(id, score as u64);
    }

    // Update the schedule
    let table = LeaderSwapTable::new(
        &committee, 2, &scores, // protocol_config.consensus_bad_nodes_stake_threshold(),
        33,
    );
    schedule.update_leader_swap_table(table.clone());

    // Now call the leader for round 2 again. It should be swapped with another node
    let leader_2 = schedule.leader(2);

    // The returned leader should not be the one of position 0
    assert_ne!(leader_2.id(), original_leader);

    // The returned leader should be the one returned by the swap table when using the updated
    // leader scores.
    let swapped_leader = table.swap(&original_leader, 2).unwrap().id();
    assert_eq!(leader_2.id(), table.swap(&original_leader, 2).unwrap().id());

    // Now create an empty DAG
    let mut dag = Dag::new();

    // Now try to retrieve the leader's certificate
    let (leader_authority, leader_certificate) = schedule.leader_certificate(2, &dag);
    assert_eq!(leader_authority.id(), swapped_leader);
    assert!(leader_certificate.is_none());

    // Populate the leader's certificate and try again
    let (digest, certificate) =
        mock_certificate(&committee, leader_authority.id(), 2, BTreeSet::new());
    dag.entry(2).or_default().insert(leader_authority.id(), (digest, certificate.clone()));

    let (leader_authority, leader_certificate_result) = schedule.leader_certificate(2, &dag);
    assert_eq!(leader_authority.id(), swapped_leader);
    assert_eq!(certificate, leader_certificate_result.unwrap().clone());
}

/// A leader certificate at the last commit round of the first schedule window of epoch 0, so the
/// sub dag it leads ends a window.
fn window_end_leader() -> Certificate {
    let mut leader = Certificate::default();
    leader.header.round = 2 * CONSENSUS_SCHEDULE_CHANGE_SUB_DAGS - 2;
    assert!(ReputationScores::ends_window(leader.nonce(), CONSENSUS_SCHEDULE_CHANGE_SUB_DAGS));
    leader
}

/// A stored row whose scores cannot be recomputed, here because its parent is not stored, still
/// gives the swap table from its stored final scores, as before.
#[tokio::test]
async fn test_leader_schedule_from_store() {
    // GIVEN
    let fixture = CommitteeFixture::builder(MemDatabase::default).build();
    let committee = fixture.committee();
    let authority_ids: Vec<AuthorityIdentifier> = fixture.authorities().map(|a| a.id()).collect();
    let temp_dir = TempDir::new().unwrap();
    let store = open_db(temp_dir.path());

    // Create a leader schedule with a default swap table, so no authority will be swapped and find
    // the leader at position 2. We expect the leader of round 2 to be the authority of position
    // 0 , since round robin is used in tests.
    let schedule = LeaderSchedule::new(committee.clone(), LeaderSwapTable::default());
    let leader_2 = schedule.leader(2);
    assert_eq!(leader_2.id(), authority_ids[0]);

    // AND we add a commit with a final score where the validator 0 is expected to be the
    // lowest score one.
    let mut scores = ReputationScores::new(&committee);
    scores.final_of_schedule = true;
    for (score, id) in fixture.authorities().map(|a| a.id()).enumerate() {
        scores.add_score(&id, score as u64);
    }

    let sub_dag = CommittedSubDag::new(vec![], window_end_leader(), 0, scores, None);

    store.write_subdag_for_test(0, sub_dag);
    store.persist().await.unwrap();

    // WHEN
    let schedule =
        LeaderSchedule::from_store(committee, store, CONSENSUS_SCHEDULE_CHANGE_SUB_DAGS, 33);

    // THEN the stored schedule should be returned and eventually the low score leader should be
    // swapped with a high score one.
    let new_leader_2 = schedule.leader(2);

    assert_ne!(leader_2.id(), new_leader_2.id());
}

/// A consensus header's `reputation_score` is not covered by the header digest
/// (`CommittedSubDag::digest` skips it). A peer that serves a header by number or by hash, or
/// that answers the latest-block probe, can therefore set it to anything while keeping a hash a
/// following node accepts. `LeaderSwapTable::new` used to divide by `auths_by_score.len()` without
/// guarding zero, so an empty `scores_per_authority` with `final_of_schedule = true`, which no
/// honest node ever produces, panicked the node. The set must be refused instead, leaving the
/// plain round-robin schedule.
#[test]
fn tampered_final_scores_are_refused_by_leader_swap_table() {
    let fixture = CommitteeFixture::builder(MemDatabase::default).build();
    let committee = fixture.committee();

    // What a peer can serve: marked final (so it is used as the schedule's scores) with no
    // authorities (so the standard-deviation step divided by zero).
    let poisoned =
        ReputationScores { scores_per_authority: Default::default(), final_of_schedule: true };

    let table = LeaderSwapTable::new(&committee, 2, &poisoned, 33);
    assert_eq!(table.round, 2);
    assert!(table.good_nodes.is_empty());
    assert!(table.bad_nodes.is_empty());
}

/// A non-empty set that misses committee members is refused too, even though it would not divide
/// by zero: no locally computed set ever has that shape, so it can only come from a peer.
#[test]
fn partial_final_scores_are_refused_by_leader_swap_table() {
    let fixture = CommitteeFixture::builder(MemDatabase::default).build();
    let committee = fixture.committee();
    let ids: Vec<AuthorityIdentifier> = fixture.authorities().map(|a| a.id()).collect();

    // One authority with a high score and one with zero: as the only two entries they would
    // otherwise produce a bad node and a good node.
    let mut partial =
        ReputationScores { scores_per_authority: Default::default(), final_of_schedule: true };
    partial.add_score(&ids[0], 100);
    partial.add_score(&ids[1], 0);

    let table = LeaderSwapTable::new(&committee, 2, &partial, 33);
    assert!(table.good_nodes.is_empty());
    assert!(table.bad_nodes.is_empty());
}

/// A set of the right size that names an authority outside the committee is refused.
#[test]
fn foreign_authority_final_scores_are_refused_by_leader_swap_table() {
    let fixture = CommitteeFixture::builder(MemDatabase::default).build();
    let committee = fixture.committee();
    let ids: Vec<AuthorityIdentifier> = fixture.authorities().map(|a| a.id()).collect();

    // Every member but one scores high and the last scores zero, so without the guard the last
    // member would be a bad node. The first member's entry is renamed to a foreign authority.
    let mut scores = ReputationScores::new(&committee);
    scores.final_of_schedule = true;
    for id in &ids[..ids.len() - 1] {
        scores.add_score(id, 100);
    }
    let removed = scores.scores_per_authority.remove(&ids[0]).unwrap();
    scores.scores_per_authority.insert(AuthorityIdentifier::dummy_for_test(0xEE), removed);
    assert_eq!(scores.total_authorities() as usize, committee.size());

    let table = LeaderSwapTable::new(&committee, 2, &scores, 33);
    assert!(table.good_nodes.is_empty());
    assert!(table.bad_nodes.is_empty());
}

/// End to end on the stored row: a following node that caches a peer's consensus header keeps the
/// peer's `reputation_score`, and that row is promoted to `ConsensusBlocks`. On the next start,
/// `LeaderSchedule::from_store` reads the newest final-of-schedule row and builds the swap table
/// from it. A poisoned row used to make startup panic, and since the row is persisted the node
/// panicked on every restart until an operator cleared its consensus database. When its scores
/// cannot be recomputed (here its parent is not stored), it must now start with the plain
/// round-robin schedule.
#[test]
fn stored_tampered_final_scores_do_not_crash_leader_schedule_from_store() {
    let fixture = CommitteeFixture::builder(MemDatabase::default).build();
    let committee = fixture.committee();
    let store = MemDatabase::default();

    // A committed sub-dag at the committee's epoch, marked final, with an empty score map: what a
    // peer serves and a following node stores after caching the header.
    let poisoned =
        ReputationScores { scores_per_authority: Default::default(), final_of_schedule: true };
    let sub_dag = CommittedSubDag::new(vec![], window_end_leader(), 0, poisoned, None);
    store.write_subdag_for_test(1, sub_dag);
    let window = CONSENSUS_SCHEDULE_CHANGE_SUB_DAGS;
    assert!(store.read_sub_dag_with_local_scores(&committee, window, true).is_err());

    // Startup rebuild of the leader schedule reads that row and falls back to round-robin.
    let schedule = LeaderSchedule::from_store(committee.clone(), store, window, 33);
    assert_eq!(schedule.num_of_bad_nodes(), 0);
    for round in (2..=2 * committee.size() as Round).step_by(2) {
        let expected = committee.authorities()[(round as usize / 2 - 1) % committee.size()].id();
        assert_eq!(schedule.leader(round).id(), expected);
    }
}

/// A set of the right shape can still hold values that no honest node computes, since an
/// authority gains at most one point per committed sub dag. Each set below overflows one step of
/// the standard deviation (the sum, a difference, a square, the sum of squares), which used to
/// abort the node. It must be refused like a set of the wrong shape.
#[test]
fn overflowing_final_scores_are_refused_by_leader_swap_table() {
    let fixture = CommitteeFixture::builder(MemDatabase::default).build();
    let committee = fixture.committee();
    let ids: Vec<AuthorityIdentifier> = fixture.authorities().map(|a| a.id()).collect();
    assert_eq!(ids.len(), 4);

    for values in [
        [u64::MAX, 1, 0, 0],
        [1 << 63, 0, 0, 0],
        [10_000_000_000, 0, 0, 0],
        [6_000_000_000, 6_000_000_000, 0, 0],
    ] {
        let mut scores = ReputationScores::new(&committee);
        scores.final_of_schedule = true;
        for (id, value) in ids.iter().zip(values) {
            scores.add_score(id, value);
        }

        let table = LeaderSwapTable::new(&committee, 2, &scores, 33);
        assert!(table.good_nodes.is_empty(), "{values:?}");
        assert!(table.bad_nodes.is_empty(), "{values:?}");
    }
}

/// The restart path for such a set: a final row stored before the upgrade used to abort
/// `LeaderSchedule::from_store` on every start. Here its scores cannot be recomputed, since its
/// parent is not stored, so the stored set reaches the guard.
#[test]
fn stored_overflowing_final_scores_do_not_crash_leader_schedule_from_store() {
    let fixture = CommitteeFixture::builder(MemDatabase::default).build();
    let committee = fixture.committee();
    let ids: Vec<AuthorityIdentifier> = fixture.authorities().map(|a| a.id()).collect();
    let store = MemDatabase::default();

    let mut scores = ReputationScores::new(&committee);
    scores.final_of_schedule = true;
    scores.add_score(&ids[0], 10_000_000_000);
    store.write_subdag_for_test(
        1,
        CommittedSubDag::new(vec![], window_end_leader(), 0, scores, None),
    );
    let window = CONSENSUS_SCHEDULE_CHANGE_SUB_DAGS;
    assert!(store.read_sub_dag_with_local_scores(&committee, window, true).is_err());

    let schedule = LeaderSchedule::from_store(committee, store, window, 33);
    assert_eq!(schedule.num_of_bad_nodes(), 0);
}

/// A stored previous sub dag of the right shape is carried over mid-window, by catch-up and by
/// Bullshark alike, and the next commit adds a point to it. A score already at `u64::MAX` used to
/// overflow there.
#[test]
fn huge_carried_over_scores_do_not_overflow() {
    let fixture = CommitteeFixture::builder(MemDatabase::default).build();
    let committee = fixture.committee();
    let ids: Vec<AuthorityIdentifier> = fixture.authorities().map(|a| a.id()).collect();

    let (leader_digest, leader) = mock_certificate(&committee, ids[0].clone(), 2, BTreeSet::new());
    let mut huge = ReputationScores::new(&committee);
    for id in &ids {
        huge.add_score(id, u64::MAX);
    }
    let previous = CommittedSubDag::new(vec![], leader, 0, huge, None);
    let (_, child) =
        mock_certificate(&committee, ids[1].clone(), 3, BTreeSet::from([leader_digest]));

    // Index 4 is mid-window, so the previous scores carry over and ids[1] gains a point.
    let scores = ReputationScores::resolve(&committee, Some(&previous), &[child], 4, 60);
    assert_eq!(scores.scores_per_authority[&ids[1]], u64::MAX);
}

/// Bad node threshold used by Bullshark and by the restored schedules in the restart tests.
const THRESHOLD: u64 = 33;

/// Bullshark's commits over `certificates` with a schedule window of `window` sub dags, starting
/// with no previous sub dag, as at the start of an epoch.
fn bullshark_commits(
    committee: &Committee,
    certificates: impl IntoIterator<Item = Certificate>,
    window: u32,
) -> Vec<CommittedSubDag> {
    let metrics = Arc::new(ConsensusMetrics::default());
    let mut state = ConsensusState::new(metrics.clone(), 50);
    let schedule = LeaderSchedule::new(committee.clone(), LeaderSwapTable::default());
    let mut bullshark = Bullshark::new(committee.clone(), metrics, window, schedule, THRESHOLD);
    let mut committed = Vec::new();
    for certificate in certificates {
        let (_, sub_dags) = bullshark.process_certificate(&mut state, certificate).unwrap();
        committed.extend(sub_dags);
    }
    committed
}

/// Stores `sub_dags` as canonical rows 1, 2, ... chained by digest from the genesis parent, as a
/// node's saves leave them, but with `stored(sub_dag)` in place of each row's scores.
fn store_chain(
    store: &MemDatabase,
    sub_dags: &[CommittedSubDag],
    stored: &dyn Fn(&CommittedSubDag) -> ReputationScores,
) {
    let mut parent_hash = ConsensusHeader::default().digest();
    for (i, sub_dag) in sub_dags.iter().enumerate() {
        let mut sub_dag = sub_dag.clone();
        sub_dag.reputation_score = stored(&sub_dag);
        let header =
            ConsensusHeader { parent_hash, sub_dag, number: i as u64 + 1, extra: B256::default() };
        parent_hash = header.digest();
        store
            .with_write_txn(|txn| {
                txn.insert::<ConsensusBlocks>(&header.number, &header)?;
                txn.insert::<ConsensusBlockNumbersByDigest>(&parent_hash, &header.number)
            })
            .unwrap();
    }
}

/// A row's scores as stored: Bullshark's own, or a set a peer could have sent an older build,
/// with the window-end flag kept, set or flipped.
type Stored = Box<dyn Fn(&CommittedSubDag) -> ReputationScores>;

/// Bullshark's own scores first, then poisoned ones.
fn stored_variants(committee: &Committee) -> Vec<(&'static str, Stored)> {
    let shaped = |committee: &Committee, values: &dyn Fn(usize) -> u64| {
        let mut scores = ReputationScores::new(committee);
        for (i, authority) in committee.authorities().iter().enumerate() {
            scores.add_score(&authority.id(), values(i));
        }
        scores
    };
    let huge = shaped(committee, &|_| u64::MAX);
    let skewed = shaped(committee, &|i| if i == 0 { 0 } else { 60 });
    vec![
        ("honest", Box::new(|s: &CommittedSubDag| s.reputation_score.clone()) as Stored),
        (
            "empty, marked final",
            Box::new(|_: &CommittedSubDag| ReputationScores {
                scores_per_authority: Default::default(),
                final_of_schedule: true,
            }) as Stored,
        ),
        (
            "u64::MAX, flag flipped",
            Box::new(move |s: &CommittedSubDag| ReputationScores {
                final_of_schedule: !s.reputation_score.final_of_schedule,
                ..huge.clone()
            }) as Stored,
        ),
        (
            "plausible skew, marked final",
            Box::new(move |_: &CommittedSubDag| ReputationScores {
                final_of_schedule: true,
                ..skewed.clone()
            }) as Stored,
        ),
    ]
}

/// The swap table `LeaderSwapTable::new` builds from `window_end`, or the default one.
fn table_from(committee: &Committee, window_end: Option<&CommittedSubDag>) -> LeaderSwapTable {
    window_end.map_or(LeaderSwapTable::default(), |s| {
        LeaderSwapTable::new(committee, s.leader_round(), &s.reputation_score, THRESHOLD)
    })
}

/// Same leaders for the next rounds and the same number of bad nodes.
fn assert_same_schedule(actual: &LeaderSchedule, expected: &LeaderSchedule, context: &str) {
    assert_eq!(actual.num_of_bad_nodes(), expected.num_of_bad_nodes(), "{context}");
    for round in (2..=8 * actual.committee.size() as Round).step_by(2) {
        assert_eq!(
            actual.leader(round).id(),
            expected.leader(round).id(),
            "{context}: leader of round {round}"
        );
    }
}

/// For each of the first `prefixes` commits of `chain`, stored with each variant's scores: a
/// restart in `committee`'s epoch must restore what Bullshark computed. That is the scores of
/// the epoch's latest commit, which `Consensus::spawn` carries into the next commits, and the swap
/// table of its latest window end, which `LeaderSchedule::from_store` builds. On honest rows the
/// stored scores, which nodes without the recompute read, give the same.
fn assert_restart_matches_bullshark(
    committee: &Committee,
    window: u32,
    chain: &[CommittedSubDag],
    prefixes: std::ops::RangeInclusive<usize>,
) {
    let epoch = committee.epoch();
    let metrics = Arc::new(ConsensusMetrics::default());
    let schedule = LeaderSchedule::new(committee.clone(), LeaderSwapTable::default());
    let protocol = Bullshark::new(committee.clone(), metrics, window, schedule, THRESHOLD);
    for (name, stored) in stored_variants(committee) {
        for k in prefixes.clone() {
            let context = format!("{name} scores, {k} commits");
            let store = MemDatabase::default();
            store_chain(&store, &chain[..k], &stored);
            let in_epoch: Vec<_> =
                chain[..k].iter().filter(|s| s.leader_epoch() == epoch).collect();
            let latest = in_epoch.last().copied();
            let window_end =
                in_epoch.iter().rev().find(|s| s.reputation_score.final_of_schedule).copied();

            let recomputed = store.read_sub_dag_with_local_scores(committee, window, false);
            let recomputed = recomputed.unwrap_or_else(|e| panic!("{context}: {e}"));
            assert_eq!(
                recomputed.as_ref().map(|s| (&s.reputation_score, s.leader.digest())),
                latest.map(|s| (&s.reputation_score, s.leader.digest())),
                "{context}: latest"
            );
            let restored = latest_sub_dag_from_store(&store, &protocol);
            assert_eq!(
                restored.as_ref().map(|s| &s.reputation_score),
                latest.map(|s| &s.reputation_score),
                "{context}: restored for Bullshark"
            );
            let recomputed_end = store.read_sub_dag_with_local_scores(committee, window, true);
            let recomputed_end = recomputed_end.unwrap_or_else(|e| panic!("{context}: {e}"));
            assert_eq!(
                recomputed_end.as_ref().map(|s| &s.reputation_score),
                window_end.map(|s| &s.reputation_score),
                "{context}: window end"
            );

            let expected =
                LeaderSchedule::new(committee.clone(), table_from(committee, window_end));
            if name == "honest" {
                let old = store.read_latest_commit_with_final_reputation_scores(epoch);
                let old =
                    LeaderSchedule::new(committee.clone(), table_from(committee, old.as_ref()));
                assert_same_schedule(&old, &expected, &format!("{context}: stored scores"));
            }
            let schedule = LeaderSchedule::from_store(committee.clone(), store, window, THRESHOLD);
            assert_same_schedule(&schedule, &expected, &context);
        }
    }
}

/// Bullshark commits a DAG with a slow node over many windows, so scores differ and some swap
/// tables have bad nodes. A node restarting after any of those commits must restore what
/// Bullshark computed, whatever scores and window-end flags its rows hold (#377).
#[tokio::test]
async fn restart_restores_the_scores_bullshark_computed() {
    // Wide enough for the slow node to fall far enough behind to be a bad node.
    const WINDOW: u32 = 10;
    let fixture = CommitteeFixture::builder(MemDatabase::default).build();
    let committee = fixture.committee();
    let ids: Vec<_> = fixture.authorities().map(|a| a.id()).collect();
    let slow_nodes = [(ids[ids.len() - 1].clone(), 0.5_f64)];
    let (certificates, _) = make_certificates_with_slow_nodes(
        &committee,
        1..=160,
        Certificate::genesis(&committee),
        &ids,
        &slow_nodes,
    );
    let chain = bullshark_commits(&committee, certificates, WINDOW);
    assert!(chain.len() > 4 * WINDOW as usize, "the DAG spans several windows");
    assert!(
        chain.iter().filter(|s| s.reputation_score.final_of_schedule).any(|s| {
            !LeaderSwapTable::new(&committee, s.leader_round(), &s.reputation_score, THRESHOLD)
                .bad_nodes
                .is_empty()
        }),
        "precondition: some window end gives a swap table with bad nodes"
    );

    assert_restart_matches_bullshark(&committee, WINDOW, &chain, 1..=chain.len());
}

/// The same across an epoch boundary. Epoch 2's first sub dag is not at a window start, so only
/// the epoch boundary keeps epoch 1's last scores from carrying into it: Bullshark starts each
/// epoch with no previous sub dag.
#[tokio::test]
async fn restart_restores_scores_from_the_epoch_start() {
    const WINDOW: u32 = 3;
    let fixture = CommitteeFixture::builder(MemDatabase::default).build();
    let ids: Vec<_> = fixture.authorities().map(|a| a.id()).collect();
    let mut chain = Vec::new();
    let mut committees = Vec::new();
    for epoch in [1, 2] {
        let committee = fixture.committee().advance_epoch_for_test(epoch);
        let genesis: BTreeSet<_> =
            Certificate::genesis(&committee).iter().map(|c| c.digest()).collect();
        let (certificates, _) =
            make_certificates_with_epoch(&committee, 1..=23, epoch, &genesis, &ids);
        chain.extend(bullshark_commits(&committee, certificates, WINDOW));
        committees.push(committee);
    }
    let first_of_epoch_2 = chain.iter().position(|s| s.leader_epoch() == 2).unwrap();
    let last_of_epoch_1 = &chain[first_of_epoch_2 - 1];
    assert!(
        !ReputationScores::starts_window(chain[first_of_epoch_2].leader.nonce(), WINDOW)
            && !last_of_epoch_1.reputation_score.all_zero(),
        "precondition: epoch 2 does not start at a window start, and epoch 1 has scores to carry"
    );

    // Epoch 1's committee over epoch 1 rows, then epoch 2's over the whole chain.
    assert_restart_matches_bullshark(&committees[0], WINDOW, &chain, 1..=first_of_epoch_2);
    assert_restart_matches_bullshark(&committees[1], WINDOW, &chain, 1..=chain.len());
}

/// The leader of a window's first round is missing, so no sub dag commits at that position and
/// Bullshark carries the scores on past the window. The recompute must walk back past it.
#[tokio::test]
async fn restart_restores_scores_carried_past_a_skipped_window_start() {
    const WINDOW: u32 = 3;
    let fixture = CommitteeFixture::builder(MemDatabase::default).build();
    let committee = fixture.committee();
    let ids: Vec<_> = fixture.authorities().map(|a| a.id()).collect();
    // Round 6 starts the second window. Its round-robin leader certifies nothing that round.
    let skipped = LeaderSchedule::new(committee.clone(), LeaderSwapTable::default()).leader(6).id();
    let others: Vec<_> = ids.iter().filter(|id| **id != skipped).cloned().collect();
    let genesis: BTreeSet<_> =
        Certificate::genesis(&committee).iter().map(|c| c.digest()).collect();
    let (mut certificates, parents) =
        make_certificates_with_epoch(&committee, 1..=5, 0, &genesis, &ids);
    let (round_6, parents) = make_certificates_with_epoch(&committee, 6..=6, 0, &parents, &others);
    let (rest, _) = make_certificates_with_epoch(&committee, 7..=30, 0, &parents, &ids);
    certificates.extend(round_6);
    certificates.extend(rest);
    let chain = bullshark_commits(&committee, certificates, WINDOW);
    let rounds: Vec<_> = chain.iter().map(|s| s.leader_round()).collect();
    assert!(
        rounds.contains(&4) && rounds.contains(&8) && !rounds.contains(&6),
        "precondition: the window start at round 6 is skipped: {rounds:?}"
    );

    assert_restart_matches_bullshark(&committee, WINDOW, &chain, 1..=chain.len());
}

/// When the stored rows do not let the scores be recomputed, both startup readers do exactly what
/// they did before: read the stored scores.
fn assert_falls_back(store: MemDatabase, committee: &Committee, window: u32, why: &str) {
    let epoch = committee.epoch();
    assert!(store.read_sub_dag_with_local_scores(committee, window, false).is_err(), "{why}");
    let metrics = Arc::new(ConsensusMetrics::default());
    let schedule = LeaderSchedule::new(committee.clone(), LeaderSwapTable::default());
    let protocol = Bullshark::new(committee.clone(), metrics, window, schedule, THRESHOLD);
    let stored_latest = store.get_latest_sub_dag().filter(|s| s.leader_epoch() >= epoch);
    assert_eq!(latest_sub_dag_from_store(&store, &protocol), stored_latest, "{why}");
    let stored_end = store.read_latest_commit_with_final_reputation_scores(epoch);
    let expected =
        LeaderSchedule::new(committee.clone(), table_from(committee, stored_end.as_ref()));
    let schedule = LeaderSchedule::from_store(committee.clone(), store, window, THRESHOLD);
    assert_same_schedule(&schedule, &expected, why);
}

/// A missing row, a row with the right number that is not the parent, a newest row in a later
/// epoch, or no window start within the cap: the scores cannot be recomputed, and the stored ones
/// are read as before.
#[tokio::test]
async fn restart_reads_the_stored_scores_when_it_cannot_recompute_them() {
    const WINDOW: u32 = 3;
    let fixture = CommitteeFixture::builder(MemDatabase::default).build();
    let committee = fixture.committee();
    let ids: Vec<_> = fixture.authorities().map(|a| a.id()).collect();
    let slow_nodes = [(ids[ids.len() - 1].clone(), 0.5_f64)];
    let (certificates, _) = make_certificates_with_slow_nodes(
        &committee,
        1..=40,
        Certificate::genesis(&committee),
        &ids,
        &slow_nodes,
    );
    let chain = bullshark_commits(&committee, certificates, WINDOW);
    let skewed = &stored_variants(&committee)[3].1;

    // The newest row ends a window and the row under it is missing.
    let window_end = chain.iter().rposition(|s| s.reputation_score.final_of_schedule).unwrap();
    let store = MemDatabase::default();
    store_chain(&store, &chain[..=window_end], skewed);
    let below_top = window_end as u64;
    store.with_write_txn(|txn| txn.remove::<ConsensusBlocks>(&below_top)).unwrap();
    assert_falls_back(store, &committee, WINDOW, "missing row");

    // The row under the newest one has the right number but is not its parent.
    let store = MemDatabase::default();
    store_chain(&store, &chain[..=window_end], skewed);
    let mut below = store.get::<ConsensusBlocks>(&below_top).unwrap().unwrap();
    below.parent_hash = B256::ZERO;
    store.with_write_txn(|txn| txn.insert::<ConsensusBlocks>(&below_top, &below)).unwrap();
    assert_falls_back(store, &committee, WINDOW, "unlinked row");

    // The newest row is in a later epoch than the committee.
    let next = committee.advance_epoch_for_test(1);
    let genesis: BTreeSet<_> = Certificate::genesis(&next).iter().map(|c| c.digest()).collect();
    let (later, _) = make_certificates_with_epoch(&next, 1..=5, 1, &genesis, &ids);
    let mut with_later = chain.clone();
    with_later.extend(bullshark_commits(&next, later, WINDOW));
    let store = MemDatabase::default();
    store_chain(&store, &with_later, skewed);
    assert_falls_back(store, &committee, WINDOW, "later epoch");

    // More than the cap of rows with no sub dag at a window start.
    let no_start: Vec<_> = (1..)
        .map(|i: Round| 2 * i)
        .filter(|round| !ReputationScores::starts_window(*round as u64, WINDOW))
        .take(40)
        .map(|round| {
            let mut leader = Certificate::default();
            leader.header.round = round;
            CommittedSubDag::new(vec![], leader, 0, ReputationScores::new(&committee), None)
        })
        .collect();
    let store = MemDatabase::default();
    store_chain(&store, &no_start, skewed);
    assert_falls_back(store, &committee, WINDOW, "no window start within the cap");
}
