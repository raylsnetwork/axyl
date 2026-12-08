use indexmap::IndexMap;
use rayls_infrastructure_storage::mem_db::MemDatabase;
use rayls_infrastructure_types::{
    error::CertificateError, AuthorityIdentifier, Certificate, CommittedSubDag, Hash as _, Header,
    HeaderBuilder, ReputationScores, SignatureVerificationState,
};
use rayls_testing_test_utils_committee::CommitteeFixture;
use std::{collections::BTreeSet, num::NonZeroUsize};

#[test]
fn test_zero_timestamp_in_sub_dag() {
    let fixture = CommitteeFixture::builder(MemDatabase::default).build();
    let committee = fixture.committee();

    let header_builder = HeaderBuilder::default();
    let header = header_builder
        .author(AuthorityIdentifier::default())
        .round(2)
        .epoch(0)
        .created_at(50)
        .payload(IndexMap::new())
        .parents(BTreeSet::new())
        .build();

    let certificate = Certificate::new_unsigned_for_test(&committee, header, Vec::new()).unwrap();

    // AND we initialise the sub dag via the "restore" way
    let sub_dag_round = CommittedSubDag::new(
        vec![certificate.clone()],
        certificate,
        1,
        ReputationScores::default(),
        None,
    );

    // AND commit timestamp is the leader's timestamp
    assert_eq!(sub_dag_round.commit_timestamp(), 50);
}

#[test]
fn test_monotonically_incremented_commit_timestamps() {
    // Create a certificate (leader) of round 2 with a high timestamp
    let newer_timestamp = 100;
    let older_timestamp = 50;

    let fixture = CommitteeFixture::builder(MemDatabase::default).build();
    let committee = fixture.committee();

    let header_builder = HeaderBuilder::default();
    let header = header_builder
        .author(AuthorityIdentifier::default())
        .round(2)
        .epoch(0)
        .created_at(newer_timestamp)
        .payload(IndexMap::new())
        .parents(BTreeSet::new())
        .build();

    let certificate = Certificate::new_unsigned_for_test(&committee, header, Vec::new()).unwrap();

    // AND
    let sub_dag_round_2 = CommittedSubDag::new(
        vec![certificate.clone()],
        certificate,
        1,
        ReputationScores::default(),
        None,
    );

    // AND commit timestamp is the leader's timestamp
    assert_eq!(sub_dag_round_2.commit_timestamp(), newer_timestamp);

    // Now create the leader of round 4 with the older timestamp
    let header_builder = HeaderBuilder::default();
    let header = header_builder
        .author(AuthorityIdentifier::default())
        .round(4)
        .epoch(0)
        .created_at(older_timestamp)
        .payload(IndexMap::new())
        .parents(BTreeSet::new())
        .build();

    let certificate = Certificate::new_unsigned_for_test(&committee, header, Vec::new()).unwrap();

    // WHEN create the sub dag based on the "previously committed" sub dag.
    let sub_dag_round_4 = CommittedSubDag::new(
        vec![certificate.clone()],
        certificate,
        2,
        ReputationScores::default(),
        Some(&sub_dag_round_2),
    );

    // THEN the latest sub dag should have the highest committed timestamp - basically the
    // same as the previous commit round
    assert_eq!(sub_dag_round_4.commit_timestamp(), sub_dag_round_2.commit_timestamp());
}

#[test]
fn test_authority_sorting_in_reputation_scores() {
    let fixture = CommitteeFixture::builder(MemDatabase::default)
        .committee_size(NonZeroUsize::new(10).unwrap())
        .build();
    let committee = fixture.committee();

    let mut scores = ReputationScores::new(&committee);

    let mut ids: Vec<AuthorityIdentifier> = fixture.authorities().map(|a| a.id()).collect();

    // adding some scores
    scores.add_score(ids.first().unwrap(), 0);
    scores.add_score(ids.get(1).unwrap(), 10);
    scores.add_score(ids.get(2).unwrap(), 10);
    scores.add_score(ids.get(3).unwrap(), 10);
    scores.add_score(ids.get(4).unwrap(), 10);
    scores.add_score(ids.get(5).unwrap(), 20);
    scores.add_score(ids.get(6).unwrap(), 30);
    scores.add_score(ids.get(7).unwrap(), 30);
    scores.add_score(ids.get(8).unwrap(), 40);
    scores.add_score(ids.get(9).unwrap(), 40);

    // the expected authorities
    let expected_authorities = vec![
        (ids.pop().unwrap(), 40),
        (ids.pop().unwrap(), 40),
        (ids.pop().unwrap(), 30),
        (ids.pop().unwrap(), 30),
        (ids.pop().unwrap(), 20),
        (ids.pop().unwrap(), 10),
        (ids.pop().unwrap(), 10),
        (ids.pop().unwrap(), 10),
        (ids.pop().unwrap(), 10),
        (ids.pop().unwrap(), 0),
    ];

    // sorting the authorities
    let sorted_authorities = scores.authorities_by_score_desc();
    assert_eq!(sorted_authorities, expected_authorities);
}

/// A round-1 header by authority `author`.
fn round_1_header(fixture: &CommitteeFixture<MemDatabase>, author: usize) -> Header {
    let authorities: Vec<_> = fixture.authorities().collect();
    HeaderBuilder::default()
        .author(authorities[author].id())
        .round(1)
        .epoch(0)
        .parents(Certificate::genesis(&fixture.committee()).iter().map(|c| c.digest()).collect())
        .build()
}

/// A quorum-signed round-2 leader by authority 1 that lists `parents`.
fn leader_over(fixture: &CommitteeFixture<MemDatabase>, parents: &[&Certificate]) -> Certificate {
    let authorities: Vec<_> = fixture.authorities().collect();
    let header = HeaderBuilder::default()
        .author(authorities[1].id())
        .round(2)
        .epoch(0)
        .parents(parents.iter().map(|c| c.digest()).collect())
        .build();
    fixture.certificate(&header)
}

fn sub_dag(certificates: Vec<Certificate>, leader: Certificate) -> CommittedSubDag {
    CommittedSubDag::new(certificates, leader, 0, ReputationScores::default(), None)
}

/// The leader's parents are verified like any other certificate: an honest sub-dag, shaped like
/// `order_dag` output with the leader last in `certificates`, passes and every certificate comes
/// out verified directly.
#[test]
fn sub_dag_parents_are_verified_directly() {
    let fixture = CommitteeFixture::builder(MemDatabase::default).build();
    let keys = fixture.committee().bls_keys();

    let parents: Vec<_> =
        (0..3).map(|i| fixture.certificate(&round_1_header(&fixture, i))).collect();
    let leader = leader_over(&fixture, &parents.iter().collect::<Vec<_>>());
    let mut certificates = parents;
    certificates.push(leader.clone());

    let verified = sub_dag(certificates, leader).verify_certificates_with_keys(&keys).unwrap();
    assert_eq!(verified.certificates.len(), 4);
    for cert in &verified.certificates {
        assert!(matches!(
            cert.signature_verification_state(),
            SignatureVerificationState::VerifiedDirectly(_)
        ));
    }
}

/// The leader's copy in `certificates` is not verified a second time, so it must not be trusted
/// either: a copy carrying a bad signature and a forged verified state is replaced by the
/// verified leader.
#[test]
fn sub_dag_leader_copy_is_replaced_by_the_verified_leader() {
    let fixture = CommitteeFixture::builder(MemDatabase::default).build();
    let keys = fixture.committee().bls_keys();

    let parent = fixture.certificate(&round_1_header(&fixture, 0));
    let leader = leader_over(&fixture, &[&parent]);
    let mut forged_copy = leader.clone();
    let wrong_sig = parent.aggregated_signature().unwrap();
    forged_copy
        .set_signature_verification_state(SignatureVerificationState::VerifiedDirectly(wrong_sig));

    let verified = sub_dag(vec![parent, forged_copy], leader.clone())
        .verify_certificates_with_keys(&keys)
        .unwrap();
    let copy = &verified.certificates[1];
    assert_eq!(copy.digest(), leader.digest());
    assert_eq!(copy.aggregated_signature(), leader.aggregated_signature());
    assert_eq!(copy.aggregated_signature(), verified.leader.aggregated_signature());
    // The state is what catch-up stores and serves: verified, over the leader's signature.
    assert!(
        matches!(
            copy.signature_verification_state(),
            SignatureVerificationState::VerifiedDirectly(sig)
                if Some(*sig) == leader.aggregated_signature()
        ),
        "got {:?}",
        copy.signature_verification_state()
    );
}

/// A parent signed by a single authority fails verification on its own, and the leader listing
/// it does not make it acceptable (#375).
#[test]
fn inquorate_sub_dag_parent_is_rejected() {
    let fixture = CommitteeFixture::builder(MemDatabase::default).build();
    let committee = fixture.committee();
    let keys = committee.bls_keys();
    let authorities: Vec<_> = fixture.authorities().collect();

    let header = round_1_header(&fixture, 0);
    let lone_vote = authorities[1].vote(&header);
    let bad_parent = Certificate::new_unsigned_for_test(
        &committee,
        header,
        vec![(lone_vote.author().clone(), *lone_vote.signature())],
    )
    .unwrap();
    let leader = leader_over(&fixture, &[&bad_parent]);

    let result = sub_dag(vec![bad_parent], leader).verify_certificates_with_keys(&keys);
    assert!(matches!(result, Err(CertificateError::Inquorate { .. })), "got {result:?}");
}

/// A parent with a genuine header but a signature that does not cover it, sent with its state
/// already set to verified, is re-checked and rejected: the peer's state is never trusted
/// (#375).
#[test]
fn sub_dag_parent_claiming_verified_with_a_bad_signature_is_rejected() {
    let fixture = CommitteeFixture::builder(MemDatabase::default).build();
    let keys = fixture.committee().bls_keys();

    let mut forged = fixture.certificate(&round_1_header(&fixture, 0));
    // A real quorum signature, but over a different header.
    let other = fixture.certificate(&round_1_header(&fixture, 2));
    let wrong_sig = other.aggregated_signature().unwrap();
    forged
        .set_signature_verification_state(SignatureVerificationState::VerifiedDirectly(wrong_sig));
    let leader = leader_over(&fixture, &[&forged]);

    let result = sub_dag(vec![forged], leader).verify_certificates_with_keys(&keys);
    assert!(matches!(result, Err(CertificateError::InvalidSignature)), "got {result:?}");
}
