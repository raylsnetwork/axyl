//! Test for Primary <-> Primary handler.

use crate::{
    error::PrimaryNetworkError,
    network::{
        handler::{fetch_scope, replaces_certified_tip},
        message::{ConsensusResult, PrimaryGossip},
        MissingCertificatesRequest, PrimaryRequest, PrimaryResponse, RequestHandler,
    },
    state_sync::StateSynchronizer,
    ConsensusBus,
};
use assert_matches::assert_matches;
use rayls_consensus_network::{
    admission::AdmissionClass, GossipMessage, PeerExchangeMap, Penalty, RLMessage as _, TopicHash,
};
use rayls_consensus_primary::test_utils::make_optimal_signed_certificates;
use rayls_infrastructure_config::{ConsensusConfig, LibP2pConfig};
use rayls_infrastructure_storage::{mem_db::MemDatabase, CertScope, CertificateStore as _};
use rayls_infrastructure_types::{
    encode, error::HeaderError, now, to_intent_message, AuthorityIdentifier, BlockHash,
    BlockHeader, BlockNumHash, BlsPublicKey, Certificate, CertificateDigest, CertifiedHead,
    CertifiedTip, CommitteeLookahead, EpochVote, ExecHeader, Hash as _, RaylsReceiver, RaylsSender,
    SealedHeader, Signer as _, TaskManager,
};
use rayls_testing_test_utils_committee::{AuthorityFixture, CommitteeFixture};
use std::collections::{BTreeMap, BTreeSet};
use tracing::debug;

#[test]
// for primary::network::message
fn test_missing_certs_request() {
    let max = 10;
    let expected_gc_round = 3;
    let expected_skip_rounds: BTreeMap<_, _> = [
        (AuthorityIdentifier::dummy_for_test(0), BTreeSet::from([4, 5, 6, 7])),
        (AuthorityIdentifier::dummy_for_test(2), BTreeSet::from([6, 7, 8])),
    ]
    .into_iter()
    .collect();
    let missing_req = MissingCertificatesRequest::default()
        .set_bounds(expected_gc_round, expected_skip_rounds.clone())
        .expect("boundary set")
        .set_max_response_size(max);
    let (decoded_gc_round, decoded_skip_rounds) =
        missing_req.get_bounds(max_skip_rounds(), |_| true).expect("decode missing bounds");
    assert_eq!(expected_gc_round, decoded_gc_round);
    assert_eq!(expected_skip_rounds, decoded_skip_rounds);
}

/// Both missing-certificates requests take a job permit and a response permit, so the swarm
/// bounds their storage scans and their unread answers. Every other request takes neither: a
/// request that lost its mapping would run unbounded, and one that gained it would be refused
/// busy for no reason.
#[test]
fn test_request_admission_classes() {
    let inner = MissingCertificatesRequest::default();
    let admitted = [
        PrimaryRequest::MissingCertificates { inner: inner.clone() },
        PrimaryRequest::MissingCertificatesInEpoch { inner, epoch: 1 },
    ];
    for request in admitted {
        assert_eq!(
            request.admission_class(),
            Some(AdmissionClass::MissingCertificates),
            "{request:?} must take a job permit"
        );
        assert_eq!(
            request.response_admission_class(),
            Some(AdmissionClass::MissingCertificateResponses),
            "{request:?} must take a response permit"
        );
    }

    let unbounded = [
        PrimaryRequest::Vote { header: Default::default(), parents: vec![] },
        PrimaryRequest::ConsensusHeader { number: None, hash: None },
        PrimaryRequest::PeerExchange { peers: PeerExchangeMap::default() },
        PrimaryRequest::EpochRecord { epoch: None, hash: None },
        PrimaryRequest::CertifiedHead,
    ];
    for request in unbounded {
        assert_eq!(request.admission_class(), None, "{request:?} takes no job permit");
        assert_eq!(
            request.response_admission_class(),
            None,
            "{request:?} takes no response permit"
        );
    }
}

/// A crafted request whose lower bound plus a skip delta exceeds `Round::MAX` is rejected
/// instead of overflowing. The release profile aborts on overflow, so before this any peer
/// could take a node down with one message.
#[test]
fn test_missing_certs_request_rejects_round_overflow() {
    let mut serialized = Vec::new();
    roaring::RoaringBitmap::from_iter([1u32]).serialize_into(&mut serialized).expect("bitmap");
    let request = MissingCertificatesRequest {
        exclusive_lower_bound: u32::MAX,
        skip_rounds: [(AuthorityIdentifier::dummy_for_test(0), serialized)].into_iter().collect(),
        max_response_size: 10,
        exclusive_upper_bound: None,
    };
    assert_matches!(
        request.get_bounds(max_skip_rounds(), |_| true),
        Err(PrimaryNetworkError::StdIo(_))
    );

    // the same delta below the edge decodes as before
    let request = MissingCertificatesRequest { exclusive_lower_bound: u32::MAX - 1, ..request };
    let (_, skip) = request.get_bounds(max_skip_rounds(), |_| true).expect("no overflow");
    assert_eq!(skip[&AuthorityIdentifier::dummy_for_test(0)], BTreeSet::from([u32::MAX]));
}

/// The type for holding testng components.
struct TestTypes<DB = MemDatabase> {
    /// Committee committee with authorities that vote.
    committee: CommitteeFixture<DB>,
    // /// The authority that receives messages.
    // authority: &'a AuthorityFixture<DB>,
    /// The handler for requests.
    handler: RequestHandler<DB>,
    /// The parent execution result for all primary headers.
    ///
    /// num: 0
    /// hash: 0x78dec18c6d7da925bbe773c315653cdc70f6444ed6c1de9ac30bdb36cff74c3b
    parent: SealedHeader,
    /// Task manager the synchronizer (in RequestHandler) is spawned on.
    /// Save it so that task is not dropped early if needed.
    task_manager: TaskManager,
    /// The consensus bus for tests.
    consensus_bus: ConsensusBus,
}

/// Helper function to create an instance of [RequestHandler] for the first authority in the
/// committee.
fn create_test_types() -> TestTypes {
    let committee = CommitteeFixture::builder(MemDatabase::default).randomize_ports(true).build();
    let authority = committee.first_authority();
    let config = authority.consensus_config();
    let cb = ConsensusBus::new();

    // spawn the synchronizer
    let task_manager = TaskManager::default();
    let synchronizer =
        StateSynchronizer::new(config.clone(), cb.clone(), task_manager.get_spawner());
    synchronizer.spawn(&task_manager);

    // last execution result
    let parent = SealedHeader::seal_slow(ExecHeader::default());

    // set the latest execution result to genesis - test headers are proposed for round 1
    cb.recently_executed_blocks().send_modify(|blocks| blocks.push_latest(parent.clone()));

    let handler = RequestHandler::new(config.clone(), cb.clone(), synchronizer);
    TestTypes { committee, handler, parent, task_manager, consensus_bus: cb }
}

#[tokio::test]
async fn test_vote_succeeds() -> eyre::Result<()> {
    // common types
    let TestTypes { committee, handler, parent, task_manager: _task_manager, .. } =
        create_test_types();
    let parents = Vec::new();

    // create valid header proposed by last peer in the committee for round 1
    let header = committee
        .header_builder_last_authority()
        .latest_execution_block(BlockNumHash::new(parent.number(), parent.hash()))
        .created_at(1) // parent is 0
        .build();
    let peer = *committee.last_authority().authority().protocol_key();

    // process vote
    let res = handler.vote(peer, header, parents).await;
    debug!(target: "primary::handler_tests", ?res);
    assert!(res.is_ok());
    Ok(())
}

#[tokio::test]
async fn test_vote_fails_too_many_parents() -> eyre::Result<()> {
    // common types
    let TestTypes { committee, handler, parent, task_manager: _task_manager, .. } =
        create_test_types();
    // last authority produced 2 certs for round 1
    let mut too_many_parents: Vec<_> = Certificate::genesis(&committee.committee());
    let extra_parent = too_many_parents.last().expect("last cert").clone();
    too_many_parents.push(extra_parent.clone());

    // create valid header proposed by last peer in the committee for round 1
    let header = committee
        .header_builder_last_authority()
        .latest_execution_block(BlockNumHash::new(parent.number(), parent.hash()))
        .created_at(1) // parent is 0
        .build();
    let peer = *committee.last_authority().authority().protocol_key();

    // process vote
    let res = handler.vote(peer, header, too_many_parents).await;
    debug!(target: "primary::handler_tests", ?res);
    assert_matches!(res, Err(PrimaryNetworkError::InvalidHeader(HeaderError::TooManyParents(received, expected))) if received == 5 && expected == 4 );
    Ok(())
}

/// A round-0 header is never a valid proposal. Before the floor in `vote_inner`, a round-0 header
/// with an unknown parent passed `Header::validate` and the too-old gate (the local round is 0 at
/// node start and at every epoch start) and reached `check_for_missing_parents`, which keyed the
/// request by `round - 1`: with overflow checks on and `panic = "abort"` in release, one such
/// request from a committee member aborted the node.
#[tokio::test]
async fn test_vote_fails_round_zero() -> eyre::Result<()> {
    let TestTypes { committee, handler, parent, task_manager: _task_manager, .. } =
        create_test_types();
    let unknown_parent = CertificateDigest::new(BlockHash::random().0);
    let header = committee
        .header_builder_last_authority()
        .round(0)
        .parents([unknown_parent].into_iter().collect())
        .latest_execution_block(BlockNumHash::new(parent.number(), parent.hash()))
        .created_at(1)
        .build();
    let peer = *committee.last_authority().authority().protocol_key();

    let res = handler.vote(peer, header, Vec::new()).await;
    debug!(target: "primary::handler_tests", ?res);
    assert_matches!(
        res,
        Err(PrimaryNetworkError::InvalidHeader(HeaderError::InvalidRound { header_round: 0, .. }))
    );
    Ok(())
}

#[tokio::test]
async fn test_vote_fails_wrong_authority_network_key() -> eyre::Result<()> {
    // common types
    let TestTypes { committee, handler, parent, task_manager: _task_manager, .. } =
        create_test_types();
    let parents = Vec::new();

    // create valid header proposed by last peer in the committee for round 1
    let header = committee
        .header_builder_last_authority()
        .latest_execution_block(BlockNumHash::new(parent.number(), parent.hash()))
        .created_at(1) // parent is 0
        .build();
    let random_key = BlsPublicKey::default();

    // process vote
    let res = handler.vote(random_key, header, parents).await;
    debug!(target: "primary::handler_tests", ?res);
    assert_matches!(res, Err(PrimaryNetworkError::InvalidHeader(HeaderError::PeerNotAuthor)));
    Ok(())
}

#[tokio::test]
async fn test_vote_fails_invalid_genesis_parent() -> eyre::Result<()> {
    // common types
    let TestTypes { committee, handler, parent, task_manager: _task_manager, .. } =
        create_test_types();
    let parents = Vec::new();

    // start with the expected parents in genesis
    let mut expected_parents: Vec<_> =
        Certificate::genesis(&committee.committee()).iter().map(|x| x.digest()).collect();
    let extra_parent = CertificateDigest::new(BlockHash::random().0);
    expected_parents.pop();
    expected_parents.push(extra_parent);
    let wrong_genesis: BTreeSet<_> = expected_parents.into_iter().collect();

    // create header proposed by last peer in the committee for round 1
    let header = committee
        .header_builder_last_authority()
        .latest_execution_block(BlockNumHash::new(parent.number(), parent.hash()))
        .created_at(1) // parent is 0
        .parents(wrong_genesis)
        .build();
    let peer = *committee.last_authority().authority().protocol_key();

    // process vote
    let res = handler.vote(peer, header, parents).await;
    debug!(target: "primary::handler_tests", ?res);
    assert_matches!(res, Err(PrimaryNetworkError::InvalidHeader(HeaderError::InvalidGenesisParent(wrong))) if wrong == extra_parent);
    Ok(())
}

#[tokio::test]
async fn test_vote_fails_unknown_execution_result() -> eyre::Result<()> {
    // common types
    let TestTypes { committee, handler, task_manager: _task_manager, .. } = create_test_types();

    // create header proposed by last peer in the committee for round 1
    let header = committee.header_from_last_authority();
    let parents = Vec::new();
    let peer = *committee.last_authority().authority().protocol_key();

    // process vote
    let res = handler.vote(peer, header, parents).await;
    debug!(target: "primary::handler_tests", ?res);
    assert_matches!(res, Err(PrimaryNetworkError::InvalidHeader(HeaderError::UnknownExecutionResult(wrong_hash))) if wrong_hash.hash == BlockHash::ZERO);
    Ok(())
}

#[tokio::test]
async fn test_vote_fails_invalid_header_digest() -> eyre::Result<()> {
    // common types
    let TestTypes { committee, handler, task_manager: _task_manager, .. } = create_test_types();

    let parents = Vec::new();

    // create header proposed by last peer in the committee for round 1
    let mut header = committee.header_from_last_authority();
    // change values so digest doesn't match
    header.latest_execution_block = BlockNumHash::new(0, BlockHash::random());
    let peer = *committee.last_authority().authority().protocol_key();

    // process vote
    let res = handler.vote(peer, header, parents).await;
    assert_matches!(res, Err(PrimaryNetworkError::InvalidHeader(HeaderError::InvalidHeaderDigest)));
    Ok(())
}

#[tokio::test]
async fn test_vote_fails_invalid_timestamp() -> eyre::Result<()> {
    // common types
    let TestTypes { committee, handler, parent, task_manager: _task_manager, .. } =
        create_test_types();

    let parents = Vec::new();

    // create valid header proposed by last peer in the committee for round 1
    let wrong_time = now() + 100000; // too far in the future
    let header = committee
        .header_builder_last_authority()
        .latest_execution_block(BlockNumHash::new(parent.number(), parent.hash()))
        .created_at(wrong_time)
        .build();
    let peer = *committee.last_authority().authority().protocol_key();

    // process vote
    let res = handler.vote(peer, header, parents).await;
    debug!(target: "primary::handler_tests", ?res);
    assert_matches!(res, Err(PrimaryNetworkError::InvalidHeader(HeaderError::InvalidTimestamp{created: wrong, ..})) if wrong == wrong_time);
    Ok(())
}

#[tokio::test]
async fn test_vote_fails_wrong_epoch() -> eyre::Result<()> {
    // common types
    let TestTypes { committee, handler, parent, task_manager: _task_manager, .. } =
        create_test_types();

    let parents = Vec::new();

    // create valid header proposed by last peer in the committee for round 1
    let wrong_epoch = 3;
    let header = committee
        .header_builder_last_authority()
        .latest_execution_block(BlockNumHash::new(parent.number(), parent.hash()))
        .created_at(1) // parent is 0
        .epoch(wrong_epoch)
        .build();
    let peer = *committee.last_authority().authority().protocol_key();

    // process vote
    let res = handler.vote(peer, header, parents).await;
    debug!(target: "primary::handler_tests", ?res);
    assert_matches!(res, Err(PrimaryNetworkError::InvalidHeader(HeaderError::InvalidEpoch{ theirs: wrong, ours: correct })) if wrong == wrong_epoch && correct == 0 );
    Ok(())
}

#[tokio::test]
async fn test_vote_fails_unknown_authority() -> eyre::Result<()> {
    // common types
    let TestTypes { committee, handler, parent, task_manager: _task_manager, .. } =
        create_test_types();

    let parents = Vec::new();

    // create valid header proposed by last peer in the committee for round 1
    let wrong_authority = AuthorityIdentifier::dummy_for_test(100);
    let header = committee
        .header_builder_last_authority()
        .author(wrong_authority.clone())
        .latest_execution_block(BlockNumHash::new(parent.number(), parent.hash()))
        .created_at(1) // parent is 0
        .build();
    let peer = *committee.last_authority().authority().protocol_key();

    // process vote
    let res = handler.vote(peer, header, parents).await;
    debug!(target: "primary::handler_tests", ?res);
    assert_matches!(res, Err(PrimaryNetworkError::InvalidHeader(HeaderError::UnknownAuthority(wrong))) if wrong == wrong_authority.to_string());
    Ok(())
}

/// A gossiped certificate that is already stored is answered from the memory-tier lookup alone:
/// no signature verification, no `behind_consensus` read. The re-delivered copy here carries no
/// signature; past the gate it would fail verification, which only logs, so the skip counter is
/// what tells the two paths apart.
#[tokio::test]
async fn test_gossip_duplicate_certificate_skips_verification() -> eyre::Result<()> {
    let TestTypes { committee, handler, task_manager: _task_manager, consensus_bus, .. } =
        create_test_types();
    let keys: Vec<_> = committee.authorities().map(|a| (a.id(), a.keypair().copy())).collect();
    let genesis: BTreeSet<_> = committee.genesis().collect();
    let (mut certs, _) =
        make_optimal_signed_certificates(1..=1, &genesis, &committee.committee(), &keys);
    let stored = certs.pop_front().expect("one round of certificates");
    let author = *committee.first_authority().authority().protocol_key();

    // the node accepted this certificate earlier
    committee.first_authority().consensus_config().node_storage().write(stored.clone())?;

    // the same certificate (same digest) comes back on gossip, this time without a signature
    let redelivered = Certificate::new_unsigned_for_test(
        &committee.committee(),
        stored.header().clone(),
        vec![],
    )?;
    assert_eq!(redelivered.digest(), stored.digest());
    let data = encode(&PrimaryGossip::Certificate(Box::new(redelivered)));
    let topic = TopicHash::from_raw(LibP2pConfig::primary_topic());
    let msg = GossipMessage { source: None, data, sequence_number: None, topic };

    let metrics = &consensus_bus.primary_metrics().node_metrics;
    let skipped = metrics.gossip_certificates_skipped_in_memory.get();
    let verified_duplicates = metrics.duplicate_certificates_processed.get();
    handler.process_gossip(&msg, author).await?;
    assert_eq!(
        metrics.gossip_certificates_skipped_in_memory.get(),
        skipped + 1,
        "re-delivery skipped from the memory tier"
    );

    // A signed copy is skipped the same way. Without the gate this one would verify and reach
    // the certificate validator, which counts it as a verified duplicate.
    let data = encode(&PrimaryGossip::Certificate(Box::new(stored)));
    let topic = TopicHash::from_raw(LibP2pConfig::primary_topic());
    let msg = GossipMessage { source: None, data, sequence_number: None, topic };
    handler.process_gossip(&msg, author).await?;
    assert_eq!(metrics.gossip_certificates_skipped_in_memory.get(), skipped + 2);
    assert_eq!(
        metrics.duplicate_certificates_processed.get(),
        verified_duplicates,
        "neither copy reached the verified-duplicate path"
    );
    Ok(())
}

/// Test that primary pub/sub is enforcing topics.
#[tokio::test]
async fn test_primary_batch_gossip_topics() {
    let TestTypes { handler, task_manager, consensus_bus, .. } = create_test_types();

    task_manager.spawn_task("process-gossip-test", async move {
        let mut rx = consensus_bus.new_epoch_votes().subscribe();
        while rx.recv().await.is_some() {}
    });

    // the default payloads name the default key as their signer, so they are published under it
    let author = BlsPublicKey::default();
    let gossip = PrimaryGossip::Certificate(Box::default());
    let data = encode(&gossip);
    let topic = TopicHash::from_raw(LibP2pConfig::primary_topic());
    let goodish_msg =
        GossipMessage { source: None, data: data.clone(), sequence_number: None, topic };
    let res = handler.process_gossip(&goodish_msg, author).await;
    // This will be rejected for other reasons, but make sure not for an invalid topic.
    assert!(!matches!(res, Err(PrimaryNetworkError::InvalidTopic)));

    let gossip = PrimaryGossip::Consensus(Box::default());
    let data = encode(&gossip);
    let topic = TopicHash::from_raw(LibP2pConfig::consensus_output_topic());
    let good_msg = GossipMessage { source: None, data: data.clone(), sequence_number: None, topic };
    assert!(handler.process_gossip(&good_msg, author).await.is_ok());

    let gossip = PrimaryGossip::EpochVote(Box::default());
    let data = encode(&gossip);
    let topic = TopicHash::from_raw(LibP2pConfig::epoch_vote_topic());
    let good_msg = GossipMessage { source: None, data: data.clone(), sequence_number: None, topic };
    assert!(handler.process_gossip(&good_msg, author).await.is_ok());

    let gossip = PrimaryGossip::Certificate(Box::default());
    let data = encode(&gossip);
    let topic = TopicHash::from_raw(LibP2pConfig::epoch_vote_topic());
    let bad_msg = GossipMessage { source: None, data: data.clone(), sequence_number: None, topic };
    let res = handler.process_gossip(&bad_msg, author).await;
    // This will be rejected for other reasons, but make sure it is for an invalid topic.
    assert!(matches!(res, Err(PrimaryNetworkError::InvalidTopic)));

    let gossip = PrimaryGossip::Consensus(Box::default());
    let data = encode(&gossip);
    let topic = TopicHash::from_raw(LibP2pConfig::primary_topic());
    let bad_msg = GossipMessage { source: None, data: data.clone(), sequence_number: None, topic };
    assert!(handler.process_gossip(&bad_msg, author).await.is_err());

    let gossip = PrimaryGossip::EpochVote(Box::default());
    let data = encode(&gossip);
    let topic = TopicHash::from_raw(LibP2pConfig::consensus_output_topic());
    let bad_msg = GossipMessage { source: None, data: data.clone(), sequence_number: None, topic };
    assert!(handler.process_gossip(&bad_msg, author).await.is_err());
}

/// An epoch vote is queued only as a verified committee signature over the digest of a record
/// this node holds uncertified, once per signer and epoch. Unknown or certified records and
/// repeats are dropped without a penalty, outsiders and bad signatures are rejected with one,
/// and the handler never waits on the collector.
#[tokio::test]
async fn test_epoch_vote_admission() -> eyre::Result<()> {
    use rand::{rngs::StdRng, SeedableRng};
    use rayls_infrastructure_storage::EpochStore as _;
    use rayls_infrastructure_types::{
        BlsKeypair, BlsSignature, BlsSigner, EpochCertificate, EpochRecord, Signer as _, B256,
    };
    use std::sync::Arc;

    #[derive(Clone)]
    struct TestSigner(Arc<BlsKeypair>);
    impl BlsSigner for TestSigner {
        fn request_signature_direct(&self, msg: &[u8]) -> BlsSignature {
            self.0.sign(msg)
        }
        fn public_key(&self) -> BlsPublicKey {
            *self.0.public()
        }
    }

    let TestTypes { handler, committee, consensus_bus, .. } = create_test_types();
    let db = committee.first_authority().consensus_config().node_storage().clone();
    let mut queue = consensus_bus.new_epoch_votes().subscribe();
    let mut rng = StdRng::seed_from_u64(5);
    let member = TestSigner(Arc::new(BlsKeypair::generate(&mut rng)));
    let other_member = TestSigner(Arc::new(BlsKeypair::generate(&mut rng)));
    let third_member = TestSigner(Arc::new(BlsKeypair::generate(&mut rng)));
    let fourth_member = TestSigner(Arc::new(BlsKeypair::generate(&mut rng)));
    let outsider = TestSigner(Arc::new(BlsKeypair::generate(&mut rng)));
    let topic = TopicHash::from_raw(LibP2pConfig::epoch_vote_topic());
    let gossip = |vote: EpochVote| GossipMessage {
        source: None,
        data: encode(&PrimaryGossip::EpochVote(Box::new(vote))),
        sequence_number: None,
        topic: topic.clone(),
    };
    let committee_keys = vec![
        member.public_key(),
        other_member.public_key(),
        third_member.public_key(),
        fourth_member.public_key(),
    ];
    // the close writes the uncertified record to the pending table and announces it
    let pending_written =
        || consensus_bus.pending_epoch_records_changed().send_modify(|version| *version += 1);
    let pending = EpochRecord { epoch: 7, committee: committee_keys.clone(), ..Default::default() };
    db.save_pending_epoch_record(&pending)?;
    pending_written();

    // a record this node does not hold: dropped, no penalty
    let unknown = EpochRecord { epoch: 8, committee: committee_keys.clone(), ..Default::default() };
    handler.process_gossip(&gossip(unknown.sign_vote(&member)), member.public_key()).await?;
    assert!(queue.try_recv().is_err());

    // not in the record's committee: rejected with a penalty
    let res =
        handler.process_gossip(&gossip(pending.sign_vote(&outsider)), outsider.public_key()).await;
    assert_matches!(Option::<Penalty>::from(&res.unwrap_err()), Some(Penalty::Fatal));
    assert!(queue.try_recv().is_err());

    // a member's bad signature: rejected with a penalty, and it spends that signer's one
    // admission for the epoch (only the signer can publish a vote naming it), so a member
    // cannot cost this node more than one failed verify per epoch
    let mut forged = pending.sign_vote(&other_member);
    forged.signature = unknown.sign_vote(&other_member).signature;
    let res = handler.process_gossip(&gossip(forged), other_member.public_key()).await;
    assert_matches!(Option::<Penalty>::from(&res.unwrap_err()), Some(Penalty::Fatal));
    assert!(queue.try_recv().is_err());
    let valid = pending.sign_vote(&other_member);
    handler.process_gossip(&gossip(valid), other_member.public_key()).await?;
    assert!(queue.try_recv().is_err(), "dropped as a repeat after the signer's own bad copy");

    // the member's vote: queued as is, and the handler returned without anyone reading it
    let vote = pending.sign_vote(&member);
    handler.process_gossip(&gossip(vote), member.public_key()).await?;
    assert_eq!(queue.try_recv().ok(), Some(vote));

    // a repeat from the same signer: dropped, no penalty
    handler.process_gossip(&gossip(vote), member.public_key()).await?;
    assert!(queue.try_recv().is_err());

    // once the epoch is certified here, further votes for the local record are dropped, even
    // when the network certified a different record for it. The certificate write removes the
    // pending row without touching the counter, so the handler's cache still holds the local
    // record, and the drop comes from the certified-by-epoch check on a hit.
    let networks =
        EpochRecord { epoch: 7, parent_hash: B256::repeat_byte(0xAB), ..pending.clone() };
    assert_ne!(networks.digest(), pending.digest());
    let cert = EpochCertificate {
        epoch_hash: networks.digest(),
        signature: Default::default(),
        signed_authorities: Default::default(),
    };
    db.save_epoch_record_with_cert(&networks, &cert)?;
    handler
        .process_gossip(&gossip(pending.sign_vote(&third_member)), third_member.public_key())
        .await?;
    assert!(
        queue.try_recv().is_err(),
        "epoch certified under another record, stale cache: dropped"
    );
    // and once the table is re-read, from the lookup itself: the row is gone
    let late = EpochRecord { epoch: 9, committee: committee_keys.clone(), ..Default::default() };
    db.save_pending_epoch_record(&late)?;
    pending_written();
    handler
        .process_gossip(&gossip(pending.sign_vote(&fourth_member)), fourth_member.public_key())
        .await?;
    assert!(queue.try_recv().is_err(), "record no longer pending, fresh cache: dropped");
    handler
        .process_gossip(&gossip(late.sign_vote(&other_member)), other_member.public_key())
        .await?;
    assert!(queue.try_recv().is_ok(), "the same signer's vote for a pending record is queued");

    // a full queue refuses the vote without spending the signer's dedup slot, so a republish
    // after the collector drains the queue is admitted
    let filler = late.sign_vote(&other_member);
    while consensus_bus.new_epoch_votes().try_send(filler).is_ok() {}
    let vote = late.sign_vote(&member);
    handler.process_gossip(&gossip(vote), member.public_key()).await?;
    while queue.try_recv().is_ok() {}
    handler.process_gossip(&gossip(vote), member.public_key()).await?;
    assert_eq!(queue.try_recv().ok(), Some(vote), "republished after the refusal: queued");

    // a long stall leaves many epochs pending; dedup still holds for the oldest of them, so a
    // member cannot flood the queue with repeats of its vote for an early epoch
    let stalled: Vec<EpochRecord> = (20..30)
        .map(|epoch| EpochRecord { epoch, committee: committee_keys.clone(), ..Default::default() })
        .collect();
    for record in &stalled {
        db.save_pending_epoch_record(record)?;
        pending_written();
        let vote = record.sign_vote(&third_member);
        handler.process_gossip(&gossip(vote), third_member.public_key()).await?;
        assert_eq!(queue.try_recv().ok(), Some(vote), "first vote for epoch {}", record.epoch);
    }
    let oldest = stalled[0].sign_vote(&third_member);
    handler.process_gossip(&gossip(oldest), third_member.public_key()).await?;
    assert!(queue.try_recv().is_err(), "repeat for the oldest of ten pending epochs: dropped");
    Ok(())
}

/// A consensus result or epoch vote whose signer is not the peer that published it is rejected
/// before the committee lookup and the BLS verify, with a Fatal penalty: honest nodes publish
/// only under their own key, so the mismatch is the publisher's forgery, not a laggard's view.
#[tokio::test]
async fn test_gossip_signer_must_be_publisher() -> eyre::Result<()> {
    let TestTypes { committee, handler, task_manager: _task_manager, .. } = create_test_types();
    let mut authorities = committee.authorities();
    let signer = *authorities.next().expect("first authority").authority().protocol_key();
    let publisher = *authorities.next().expect("second authority").authority().protocol_key();

    // a result naming `signer`, with a junk signature, published by someone else
    let result = ConsensusResult {
        epoch: 0,
        round: 1,
        number: 1,
        hash: BlockHash::random(),
        validator: signer,
        ..Default::default()
    };
    let data = encode(&PrimaryGossip::Consensus(Box::new(result)));
    let topic = TopicHash::from_raw(LibP2pConfig::consensus_output_topic());
    let msg = GossipMessage { source: None, data, sequence_number: None, topic };
    let res = handler.process_gossip(&msg, publisher).await;
    assert_matches!(
        &res,
        Err(PrimaryNetworkError::GossipAuthorMismatch { author, claimed })
            if **author == publisher && **claimed == signer
    );
    assert_matches!(Option::<Penalty>::from(&res.unwrap_err()), Some(Penalty::Fatal));

    // the same result published by its signer gets as far as the signature, which is junk
    let res = handler.process_gossip(&msg, signer).await;
    assert_matches!(res, Err(PrimaryNetworkError::UnknownConsensusHeaderCert(_)));

    // an epoch vote is checked the same way, before it is queued
    let vote = EpochVote { public_key: signer, ..Default::default() };
    let data = encode(&PrimaryGossip::EpochVote(Box::new(vote)));
    let topic = TopicHash::from_raw(LibP2pConfig::epoch_vote_topic());
    let msg = GossipMessage { source: None, data, sequence_number: None, topic };
    assert_matches!(
        handler.process_gossip(&msg, publisher).await,
        Err(PrimaryNetworkError::GossipAuthorMismatch { .. })
    );
    Ok(())
}

/// f+1 committee signatures on one header move the gossip tip and are kept as this node's
/// certified tip, which verifies against the committee and is what the node serves. A lower
/// header reaching f+1 later, as a restarted node can hear before it catches up, does not replace
/// a higher one; a higher one does.
#[tokio::test]
async fn test_quorum_keeps_certified_tip() -> eyre::Result<()> {
    let TestTypes { committee, handler, consensus_bus, task_manager: _task_manager, .. } =
        create_test_types();
    let keys: Vec<BlsPublicKey> =
        committee.authorities().map(|a| *a.authority().protocol_key()).collect();
    // the receiving node is the first authority; f+1 of the others sign
    let quorum = CertifiedTip::quorum(keys.len());
    let signers: Vec<_> = committee.authorities().skip(1).take(quorum).collect();
    let topic = TopicHash::from_raw(LibP2pConfig::consensus_output_topic());
    let certify = |number: u64, hash: BlockHash| {
        let handler = &handler;
        let signers = &signers;
        let topic = topic.clone();
        async move {
            for signer in signers {
                let key = *signer.authority().protocol_key();
                let digest = ConsensusResult::digest_data(0, 1, number, hash);
                let signature = signer.keypair().sign(&encode(&to_intent_message(digest)));
                let result =
                    ConsensusResult { epoch: 0, round: 1, number, hash, validator: key, signature };
                let data = encode(&PrimaryGossip::Consensus(Box::new(result)));
                let msg = GossipMessage {
                    source: None,
                    data,
                    sequence_number: None,
                    topic: topic.clone(),
                };
                handler.process_gossip(&msg, key).await?;
            }
            eyre::Ok(())
        }
    };
    let served = || async {
        match handler.retrieve_certified_head().await {
            Ok(PrimaryResponse::CertifiedHead(None)) => None,
            Ok(PrimaryResponse::CertifiedHead(Some(CertifiedHead::Quorum(tip)))) => Some(tip),
            other => panic!("not an f+1 certified tip reply: {other:?}"),
        }
    };
    assert_eq!(served().await, None, "nothing certified yet");

    let five = BlockHash::random();
    certify(5, five).await?;
    assert_eq!(*consensus_bus.last_published_consensus_num_hash().borrow(), (5, five));
    let tip = served().await.expect("certified at quorum");
    assert_eq!((tip.epoch, tip.round, tip.number, tip.hash), (0, 1, 5, five));
    assert_eq!(tip.signed_authorities.len() as usize, quorum);
    assert!(tip.verify(&keys), "the kept tip verifies against the committee");

    // a restarted node's gossip watch starts empty, so a lower header can reach f+1 again
    consensus_bus.last_published_consensus_num_hash().send_replace((0, BlockHash::ZERO));
    certify(3, BlockHash::random()).await?;
    assert_eq!(served().await.map(|tip| tip.hash), Some(five), "a lower tip never replaces it");

    let nine = BlockHash::random();
    certify(9, nine).await?;
    assert_eq!(served().await.map(|tip| tip.hash), Some(nine), "a higher tip does");

    // a restarted node seeds the mark from the stored row, so a lower tip still cannot replace it
    let config = committee.first_authority().consensus_config();
    let restarted = RequestHandler::new(
        config.clone(),
        consensus_bus.clone(),
        StateSynchronizer::new(config, consensus_bus.clone(), TaskManager::default().get_spawner()),
    );
    consensus_bus.last_published_consensus_num_hash().send_replace((0, BlockHash::ZERO));
    let seven = BlockHash::random();
    for signer in &signers {
        let key = *signer.authority().protocol_key();
        let hash = seven;
        let digest = ConsensusResult::digest_data(0, 1, 7, hash);
        let signature = signer.keypair().sign(&encode(&to_intent_message(digest)));
        let result =
            ConsensusResult { epoch: 0, round: 1, number: 7, hash, validator: key, signature };
        let data = encode(&PrimaryGossip::Consensus(Box::new(result)));
        let msg = GossipMessage { source: None, data, sequence_number: None, topic: topic.clone() };
        restarted.process_gossip(&msg, key).await?;
    }
    assert_eq!(served().await.map(|tip| tip.hash), Some(nine), "kept across a restart");
    Ok(())
}

/// f+1 results for the next epoch, checked against a lookahead that still lists a key ejected
/// since it was read, are not kept as a certified tip: its bitmap would index the lookahead, not
/// the committee followers verify against. The tip waits until that committee is settled.
#[tokio::test]
async fn certified_tip_is_not_built_over_a_stale_lookahead() -> eyre::Result<()> {
    let committee = CommitteeFixture::builder(MemDatabase::default).randomize_ports(true).build();
    let base = committee.first_authority().consensus_config();
    let keys: Vec<BlsPublicKey> =
        committee.authorities().map(|a| *a.authority().protocol_key()).collect();
    // an ejected key sorting below every member shifts every bitmap index
    let ejected = std::iter::repeat_with(|| {
        let other = CommitteeFixture::builder(MemDatabase::default).build();
        *other.first_authority().authority().protocol_key()
    })
    .find(|key| keys.iter().all(|member| key < member))
    .expect("a lower key");
    let mut stale = keys.clone();
    stale.push(ejected);
    let config = ConsensusConfig::new_for_epoch(
        base.config().clone(),
        base.node_storage().clone(),
        base.key_config().clone(),
        base.committee().clone(),
        CommitteeLookahead::from_entries([(1, stale)]),
        base.network_config().clone(),
        u64::MAX,
        true,
    )?;
    assert!(config.get_settled_committee_keys_for_epoch(1).is_none(), "precondition");
    let consensus_bus = ConsensusBus::new();
    let task_manager = TaskManager::default();
    let synchronizer =
        StateSynchronizer::new(config.clone(), consensus_bus.clone(), task_manager.get_spawner());
    let handler = RequestHandler::new(config, consensus_bus, synchronizer);

    let topic = TopicHash::from_raw(LibP2pConfig::consensus_output_topic());
    let hash = BlockHash::random();
    let digest = ConsensusResult::digest_data(1, 1, 5, hash);
    for signer in committee.authorities().skip(1).take(CertifiedTip::quorum(keys.len())) {
        let key = *signer.authority().protocol_key();
        let signature = signer.keypair().sign(&encode(&to_intent_message(digest)));
        let result =
            ConsensusResult { epoch: 1, round: 1, number: 5, hash, validator: key, signature };
        let data = encode(&PrimaryGossip::Consensus(Box::new(result)));
        let msg = GossipMessage { source: None, data, sequence_number: None, topic: topic.clone() };
        handler.process_gossip(&msg, key).await?;
    }
    assert_matches!(
        handler.retrieve_certified_head().await,
        Ok(PrimaryResponse::CertifiedHead(None))
    );
    Ok(())
}

/// Early in epoch 2, before any epoch-2 quorum, f+1 keys of the epoch-1 committee sign epoch-1
/// results: headers that do not exist, at the highest number there is or at a number the node
/// holds, and epoch 1's real last header arriving late. A node in epoch 2 counts none of them, so
/// none moves the gossip tip, which the epoch switch reset. Epoch 1's last header is still served,
/// from the certified record that names it, whether or not any f+1 quorum for it was counted.
/// Epoch 2's first quorum then outranks it.
#[tokio::test]
async fn closed_epoch_results_are_not_counted_and_its_end_is_served_from_the_record(
) -> eyre::Result<()> {
    use rayls_infrastructure_storage::{
        tables::{ConsensusBlockNumbersByDigest, ConsensusBlocks},
        EpochStore as _,
    };
    use rayls_infrastructure_types::{
        ConsensusHeader, Database as _, EpochCertificate, EpochRecord,
    };

    let committee =
        CommitteeFixture::builder(MemDatabase::default).randomize_ports(true).epoch(2).build();
    let config = committee.first_authority().consensus_config();
    let keys: Vec<BlsPublicKey> =
        committee.authorities().map(|a| *a.authority().protocol_key()).collect();
    let db = config.node_storage();
    // epoch 1 closed on header 10, which its record names
    let last = ConsensusHeader { number: 10, ..Default::default() };
    db.insert::<ConsensusBlocks>(&10, &last)?;
    db.insert::<ConsensusBlockNumbersByDigest>(&last.digest(), &10)?;
    for epoch in 0..2 {
        let parent_consensus = if epoch == 1 { last.digest() } else { BlockHash::ZERO };
        let record = EpochRecord {
            epoch,
            committee: keys.clone(),
            next_committee: keys.clone(),
            parent_consensus,
            ..Default::default()
        };
        let cert = EpochCertificate {
            epoch_hash: record.digest(),
            signature: Default::default(),
            signed_authorities: Default::default(),
        };
        db.save_epoch_record_with_cert(&record, &cert)?;
    }
    let consensus_bus = ConsensusBus::new();
    let task_manager = TaskManager::default();
    let synchronizer =
        StateSynchronizer::new(config.clone(), consensus_bus.clone(), task_manager.get_spawner());
    let handler = RequestHandler::new(config, consensus_bus.clone(), synchronizer);

    let topic = TopicHash::from_raw(LibP2pConfig::consensus_output_topic());
    let signers: Vec<_> =
        committee.authorities().skip(1).take(CertifiedTip::quorum(keys.len())).collect();
    let certify = |epoch, number, hash| {
        let (handler, signers, topic) = (&handler, &signers, topic.clone());
        async move {
            let digest = ConsensusResult::digest_data(epoch, 1, number, hash);
            for signer in signers {
                let key = *signer.authority().protocol_key();
                let signature = signer.keypair().sign(&encode(&to_intent_message(digest)));
                let result =
                    ConsensusResult { epoch, round: 1, number, hash, validator: key, signature };
                let data = encode(&PrimaryGossip::Consensus(Box::new(result)));
                let msg = GossipMessage {
                    source: None,
                    data,
                    sequence_number: None,
                    topic: topic.clone(),
                };
                handler.process_gossip(&msg, key).await?;
            }
            eyre::Ok(())
        }
    };
    let served = || async {
        match handler.retrieve_certified_head().await {
            Ok(PrimaryResponse::CertifiedHead(head)) => head.map(|head| {
                (head.epoch(), head.number(), matches!(head, CertifiedHead::EpochEnd { .. }))
            }),
            other => panic!("not a certified tip reply: {other:?}"),
        }
    };

    let end = Some((1, 10, true));
    assert_eq!(served().await, end, "the closed epoch's end, from its record");
    for (number, hash) in
        [(u64::MAX, BlockHash::random()), (10, BlockHash::random()), (10, last.digest())]
    {
        certify(1, number, hash).await?;
        assert_eq!(served().await, end, "epoch 1's results at {number} change nothing served");
        assert_eq!(
            *consensus_bus.last_published_consensus_num_hash().borrow(),
            (0, BlockHash::ZERO),
            "nor the gossip tip"
        );
    }

    let next = BlockHash::random();
    certify(2, 11, next).await?;
    assert_eq!(served().await, Some((2, 11, false)), "epoch 2's first quorum outranks it");
    assert_eq!(*consensus_bus.last_published_consensus_num_hash().borrow(), (11, next));
    Ok(())
}

/// The epoch end a node serves comes only from a certified record whose header it holds, and
/// ranks above a stored tip of the same epoch even with a lower number. An uncertified record,
/// as the epoch-0 placeholder is, or one naming a header the node does not hold, serves nothing,
/// and the stored tip is served instead.
#[tokio::test]
async fn certified_head_serves_an_epoch_end_only_from_a_certified_record_it_holds(
) -> eyre::Result<()> {
    use rayls_infrastructure_storage::{
        tables::{
            CertifiedTips, ConsensusBlockNumbersByDigest, ConsensusBlocks, ConsensusBlocksCache,
        },
        EpochStore as _,
    };
    use rayls_infrastructure_types::{
        ConsensusHeader, Database as _, EpochCertificate, EpochRecord,
    };

    let committee =
        CommitteeFixture::builder(MemDatabase::default).randomize_ports(true).epoch(2).build();
    let config = committee.first_authority().consensus_config();
    let keys: Vec<BlsPublicKey> =
        committee.authorities().map(|a| *a.authority().protocol_key()).collect();
    let db = config.node_storage();
    let held = ConsensusHeader { number: 10, ..Default::default() };
    db.insert::<ConsensusBlocks>(&10, &held)?;
    db.insert::<ConsensusBlockNumbersByDigest>(&held.digest(), &10)?;
    let record = |epoch, parent_consensus| EpochRecord {
        epoch,
        committee: keys.clone(),
        next_committee: keys.clone(),
        parent_consensus,
        ..Default::default()
    };
    let certify = |record: &EpochRecord| EpochCertificate {
        epoch_hash: record.digest(),
        signature: Default::default(),
        signed_authorities: Default::default(),
    };
    let consensus_bus = ConsensusBus::new();
    let task_manager = TaskManager::default();
    let synchronizer =
        StateSynchronizer::new(config.clone(), consensus_bus.clone(), task_manager.get_spawner());
    let handler = RequestHandler::new(config.clone(), consensus_bus, synchronizer);
    let served = || async {
        match handler.retrieve_certified_head().await {
            Ok(PrimaryResponse::CertifiedHead(head)) => head.map(|head| {
                (head.epoch(), head.number(), matches!(head, CertifiedHead::EpochEnd { .. }))
            }),
            other => panic!("not a certified head reply: {other:?}"),
        }
    };

    db.save_epoch_record(&record(0, held.digest()))?;
    assert_eq!(served().await, None, "an uncertified record, as the epoch-0 placeholder");

    let tip = CertifiedTip {
        epoch: 1,
        round: 1,
        number: 50,
        hash: BlockHash::random(),
        signature: Default::default(),
        signed_authorities: Default::default(),
    };
    db.insert::<CertifiedTips>(&0, &tip)?;
    let unheld = record(1, BlockHash::random());
    db.save_epoch_record_with_cert(&unheld, &certify(&unheld))?;
    assert_eq!(served().await, Some((1, 50, false)), "a record whose header it does not hold");

    let ending = record(1, held.digest());
    db.save_epoch_record_with_cert(&ending, &certify(&ending))?;
    assert_eq!(served().await, Some((1, 10, true)), "the end outranks a tip of its epoch");

    // a node catching up holds the end only cached, with its digest indexed: still served
    let cached = ConsensusHeader { number: 12, ..Default::default() };
    db.insert::<ConsensusBlocksCache>(&12, &cached)?;
    db.insert::<ConsensusBlockNumbersByDigest>(&cached.digest(), &12)?;
    let ahead = record(1, cached.digest());
    db.save_epoch_record_with_cert(&ahead, &certify(&ahead))?;
    assert_eq!(served().await, Some((1, 12, true)), "an end it holds only cached");
    Ok(())
}

/// The stored certified tip only moves up, and never back to an earlier epoch or below the
/// floor, even with nothing stored: a retired committee's keys must not pin a forged high number
/// from their epoch.
#[test]
fn certified_tip_only_moves_up_within_or_past_its_epoch() {
    assert!(replaces_certified_tip(None, 0, 0, 1), "nothing stored yet");
    assert!(replaces_certified_tip(None, 20, 20, 1), "nothing stored, at the floor");
    assert!(!replaces_certified_tip(None, 20, 3, 9_999_999), "nothing stored, below the floor");
    assert!(replaces_certified_tip(Some((20, 5000)), 20, 20, 5001), "higher, same epoch");
    assert!(replaces_certified_tip(Some((20, 5000)), 20, 21, 5001), "higher, next epoch");
    assert!(!replaces_certified_tip(Some((20, 5000)), 20, 20, 5000), "the same tip");
    assert!(!replaces_certified_tip(Some((20, 5000)), 20, 20, 4999), "lower, same epoch");
    assert!(
        replaces_certified_tip(Some((20, u64::MAX)), 20, 21, 5001),
        "a later epoch replaces a forged high number"
    );
    assert!(!replaces_certified_tip(Some((20, 5000)), 0, 3, 9_999_999), "earlier epoch");
}

#[test]
fn certified_head_request_and_reply_are_appended_last() {
    // BCS writes the variant index first; appended variants leave every older index unchanged,
    // so an older node still decodes everything else and fails only on these
    assert_eq!(encode(&PrimaryRequest::CertifiedHead)[0], 6);
    assert_eq!(encode(&PrimaryResponse::CertifiedHead(None))[0], 11);
    assert_eq!(encode(&PrimaryResponse::Busy)[0], 10, "Busy keeps its variant index");
    let old = PrimaryResponse::EpochMismatch { expected: 2, received: 3 };
    let old_bytes = encode(&old);
    assert_eq!(old_bytes[0], 9, "EpochMismatch keeps its variant index");
    assert_matches!(
        rayls_infrastructure_types::decode::<PrimaryResponse>(&old_bytes),
        PrimaryResponse::EpochMismatch { expected: 2, received: 3 }
    );
}

/// Gossip `signer`'s signed consensus result for header `number` with `hash`, published by the
/// signer itself.
async fn gossip_consensus_result(
    handler: &RequestHandler<MemDatabase>,
    signer: &AuthorityFixture<MemDatabase>,
    number: u64,
    hash: BlockHash,
) -> eyre::Result<()> {
    let key = *signer.authority().protocol_key();
    let digest = ConsensusResult::digest_data(0, 1, number, hash);
    let signature = signer.keypair().sign(&encode(&to_intent_message(digest)));
    let result = ConsensusResult { epoch: 0, round: 1, number, hash, validator: key, signature };
    let data = encode(&PrimaryGossip::Consensus(Box::new(result)));
    let topic = TopicHash::from_raw(LibP2pConfig::consensus_output_topic());
    let msg = GossipMessage { source: None, data, sequence_number: None, topic };
    handler.process_gossip(&msg, key).await?;
    Ok(())
}

/// The receiving node (the first authority), one member that signs invented digests, and the
/// f+1 honest members whose results should reach quorum.
fn consensus_result_signers(
    committee: &CommitteeFixture<MemDatabase>,
) -> (&AuthorityFixture<MemDatabase>, Vec<&AuthorityFixture<MemDatabase>>) {
    let size = committee.authorities().count();
    let quorum = size / 3 + 1;
    assert!(size >= quorum + 2, "room for the receiver, a spammer and f+1 honest members");
    let mut others = committee.authorities().skip(1);
    let spammer = others.next().expect("a second authority");
    (spammer, others.take(quorum).collect())
}

/// A committee member signing results for invented digests cannot keep the honest f+1 quorum
/// from forming: its results only push out its own older ones, never the honest partial count.
#[tokio::test]
async fn test_consensus_result_spam_cannot_wipe_honest_votes() -> eyre::Result<()> {
    let TestTypes { committee, handler, consensus_bus, task_manager: _task_manager, .. } =
        create_test_types();
    let (spammer, honest) = consensus_result_signers(&committee);
    let real = BlockHash::random();

    gossip_consensus_result(&handler, honest[0], 5, real).await?;
    // validly signed by a member, each above the tip so none is deduplicated away
    for number in 1..=200 {
        gossip_consensus_result(&handler, spammer, number, BlockHash::random()).await?;
    }
    for signer in &honest[1..] {
        gossip_consensus_result(&handler, signer, 5, real).await?;
    }
    assert_eq!(*consensus_bus.last_published_consensus_num_hash().borrow(), (5, real));
    // the certified tip is built from the honest signatures alone
    let keys: Vec<BlsPublicKey> =
        committee.authorities().map(|a| *a.authority().protocol_key()).collect();
    let tip = match handler.retrieve_certified_head().await {
        Ok(PrimaryResponse::CertifiedHead(Some(CertifiedHead::Quorum(tip)))) => tip,
        other => panic!("no certified tip: {other:?}"),
    };
    assert_eq!((tip.number, tip.hash), (5, real));
    assert_eq!(tip.signed_authorities.len() as usize, honest.len());
    assert!(tip.verify(&keys), "the kept tip verifies against the committee");
    Ok(())
}

/// A member that has already moved on to later headers still counts toward an earlier one whose
/// quorum is still forming, as gossip jitter delivers results out of step.
#[tokio::test]
async fn test_consensus_result_counts_a_signer_that_moved_on() -> eyre::Result<()> {
    let TestTypes { committee, handler, consensus_bus, task_manager: _task_manager, .. } =
        create_test_types();
    let (_, honest) = consensus_result_signers(&committee);
    let five = BlockHash::random();

    gossip_consensus_result(&handler, honest[0], 5, five).await?;
    gossip_consensus_result(&handler, honest[0], 6, BlockHash::random()).await?;
    gossip_consensus_result(&handler, honest[0], 7, BlockHash::random()).await?;
    for signer in &honest[1..] {
        gossip_consensus_result(&handler, signer, 5, five).await?;
    }
    assert_eq!(*consensus_bus.last_published_consensus_num_hash().borrow(), (5, five));
    Ok(())
}

/// A quorum drops the results it settled and keeps the ones for later headers, so a later quorum
/// still counts the members that signed it early.
#[tokio::test]
async fn test_consensus_result_quorum_keeps_later_votes() -> eyre::Result<()> {
    let TestTypes { committee, handler, consensus_bus, task_manager: _task_manager, .. } =
        create_test_types();
    let (_, honest) = consensus_result_signers(&committee);
    let (last, early) = honest.split_last().expect("f+1 honest members");
    let (five, six) = (BlockHash::random(), BlockHash::random());

    for signer in early {
        gossip_consensus_result(&handler, signer, 5, five).await?;
        gossip_consensus_result(&handler, signer, 6, six).await?;
    }
    gossip_consensus_result(&handler, last, 5, five).await?;
    assert_eq!(*consensus_bus.last_published_consensus_num_hash().borrow(), (5, five));
    gossip_consensus_result(&handler, last, 6, six).await?;
    assert_eq!(*consensus_bus.last_published_consensus_num_hash().borrow(), (6, six));
    Ok(())
}

#[test]
fn fetch_scope_serves_current_previous_and_nothing_older() {
    // our epoch, or an older requester that does not say: the live tables
    assert_eq!(fetch_scope(Some(485), 485), Some(CertScope::Current));
    assert_eq!(fetch_scope(None, 485), Some(CertScope::Current));
    // the epoch we just closed: the kept tail
    assert_eq!(fetch_scope(Some(484), 485), Some(CertScope::PrevEpoch));
    // anything older, or ahead of us: nothing to serve
    assert_eq!(fetch_scope(Some(483), 485), None);
    assert_eq!(fetch_scope(Some(486), 485), None);
    // no overflow on a crafted epoch
    assert_eq!(fetch_scope(Some(u32::MAX), 0), None);
}

#[test]
fn missing_certificates_in_epoch_is_the_last_request_variant() {
    // BCS writes the variant index first. The epoch-stamped request must stay appended after every
    // older variant so a node that does not know it still decodes all of them; and an encoded
    // older variant must decode unchanged on a node that does.
    let old = PrimaryRequest::MissingCertificates { inner: MissingCertificatesRequest::default() };
    let new = PrimaryRequest::MissingCertificatesInEpoch {
        inner: MissingCertificatesRequest::default(),
        epoch: 484,
    };
    let old_bytes = encode(&old);
    let new_bytes = encode(&new);
    assert_eq!(old_bytes[0], 1, "MissingCertificates keeps its original variant index");
    assert_eq!(new_bytes[0], 5, "MissingCertificatesInEpoch is appended last");
    assert_eq!(rayls_infrastructure_types::decode::<PrimaryRequest>(&old_bytes), old);
    assert_eq!(rayls_infrastructure_types::decode::<PrimaryRequest>(&new_bytes), new);
}

/// Most skip rounds a request may carry per authority, as configured by default.
fn max_skip_rounds() -> usize {
    rayls_infrastructure_config::SyncConfig::default().max_skip_rounds_for_missing_certs
}

/// ULEB128 encoding of `value`, as bcs writes a list length.
fn uleb128(mut value: usize) -> Vec<u8> {
    let mut out = Vec::new();
    loop {
        let byte = (value & 0x7f) as u8;
        value >>= 7;
        if value == 0 {
            out.push(byte);
            return out;
        }
        out.push(byte | 0x80);
    }
}

/// Decoding keeps a bounded number of skip-round entries, and counts every authority named.
///
/// A long list then reaches the handler, which refuses it with the full count.
#[test]
fn test_missing_certs_request_decode_bounds_authority_list() {
    use super::message::MAX_SKIP_ROUND_AUTHORITIES;
    use rayls_infrastructure_types::try_decode;

    // The audit's request named this many invented authorities.
    const AUDIT_AUTHORITIES: usize = 50_000;

    let request = |count: usize| MissingCertificatesRequest {
        skip_rounds: (0..count)
            .map(|i| {
                let mut bytes = [0u8; 32];
                bytes[..size_of::<u64>()].copy_from_slice(&(i as u64).to_le_bytes());
                (AuthorityIdentifier::from(bytes), vec![])
            })
            .collect(),
        ..Default::default()
    };
    // Decode a request, and return how many entries it kept and how many authorities it named.
    let decode = |bytes: &[u8]| {
        let decoded: MissingCertificatesRequest = try_decode(bytes).expect("request decodes");
        (decoded.skip_rounds.kept(), decoded.skip_rounds.named())
    };

    let at_limit = encode(&request(MAX_SKIP_ROUND_AUTHORITIES));
    assert_eq!(decode(&at_limit), (MAX_SKIP_ROUND_AUTHORITIES, MAX_SKIP_ROUND_AUTHORITIES));

    let over = encode(&request(MAX_SKIP_ROUND_AUTHORITIES + 1));
    assert_eq!(decode(&over), (MAX_SKIP_ROUND_AUTHORITIES, MAX_SKIP_ROUND_AUTHORITIES + 1));

    // The audit's request fits under the message limit, and decoding keeps only the bound.
    let attack = encode(&request(AUDIT_AUTHORITIES));
    assert!(attack.len() < LibP2pConfig::default().max_rpc_message_size);
    assert_eq!(decode(&attack), (MAX_SKIP_ROUND_AUTHORITIES, AUDIT_AUTHORITIES));

    // A list that only declares the largest length bcs accepts is not decoded.
    let empty = encode(&request(0));
    // the list length follows the lower bound
    let at = encode(&request(0).exclusive_lower_bound).len();
    assert_eq!(empty[at..at + 1], uleb128(0)[..]);
    let mut declared = empty[..at].to_vec();
    declared.extend(uleb128(bcs::MAX_SEQUENCE_LENGTH));
    declared.extend_from_slice(&empty[at + 1..]);
    assert!(try_decode::<MissingCertificatesRequest>(&declared).is_err());
}

/// The handler's limit on named authorities never passes what decoding keeps.
///
/// Otherwise the handler could accept a list whose extra entries decoding dropped.
#[test]
fn test_requested_authorities_stay_within_the_decoding_limit() {
    use super::{
        handler::{max_requested_authorities, REQUESTED_AUTHORITIES_PER_MEMBER},
        message::MAX_SKIP_ROUND_AUTHORITIES,
    };

    // A committee of this size reaches the decoding limit through the per-member limit.
    let largest_unclamped = MAX_SKIP_ROUND_AUTHORITIES / REQUESTED_AUTHORITIES_PER_MEMBER;
    assert_eq!(max_requested_authorities(largest_unclamped), MAX_SKIP_ROUND_AUTHORITIES);
    assert_eq!(max_requested_authorities(largest_unclamped + 1), MAX_SKIP_ROUND_AUTHORITIES);
    // An honest request names the whole committee, so committees up to the limit still fit.
    for size in [1, largest_unclamped, MAX_SKIP_ROUND_AUTHORITIES] {
        assert!(max_requested_authorities(size) >= size, "a committee of {size} does not fit");
    }
}

/// Issue #456: decoding a vote request refuses more than MAX_VOTE_PARENTS parents, before the
/// sender is known, while a list at the bound still decodes.
#[test]
fn test_vote_request_decode_bounds_parents() {
    use super::message::MAX_VOTE_PARENTS;
    use rayls_infrastructure_types::try_decode;

    let request = |count: usize| PrimaryRequest::Vote {
        header: Default::default(),
        parents: vec![Certificate::default(); count],
    };
    let parents = |bytes: &[u8]| match try_decode::<PrimaryRequest>(bytes) {
        Ok(PrimaryRequest::Vote { parents, .. }) => Ok(parents.len()),
        Ok(other) => panic!("decoded as another request: {other:?}"),
        Err(e) => Err(e.to_string()),
    };
    let refused = |bytes: &[u8], what: &str| {
        let err = parents(bytes).expect_err(what);
        assert!(err.contains("parents"), "{what}: refused for the wrong reason: {err}");
    };

    assert_eq!(parents(&encode(&request(MAX_VOTE_PARENTS))), Ok(MAX_VOTE_PARENTS));

    // One over the bound fits well under the message limit, and is refused.
    let over = encode(&request(MAX_VOTE_PARENTS + 1));
    assert!(over.len() < LibP2pConfig::default().max_rpc_message_size);
    refused(&over, "one parent over the bound");

    // The parents are the last field, so the list length is the last byte of an empty list.
    // A declared length over the bound is refused before any certificate is read, so the
    // refusal names the bound rather than the missing certificates.
    let empty = encode(&request(0));
    assert_eq!(empty.last(), Some(&0));
    for declared in [MAX_VOTE_PARENTS + 1, bcs::MAX_SEQUENCE_LENGTH] {
        let mut bytes = empty[..empty.len() - 1].to_vec();
        bytes.extend(uleb128(declared));
        refused(&bytes, "declared length over the bound");
    }
}

/// Serialized roaring bitmap made of `containers` full run containers.
///
/// Each container holds every value of its 16-bit range, using the portable run-container format.
/// The roaring crate never writes run containers, so the bytes are built by hand.
fn full_run_bitmap(containers: u16) -> Vec<u8> {
    assert!(containers > 0, "a bitmap needs at least one container");
    // header cookie of a bitmap with run containers
    const SERIAL_COOKIE: u32 = 12347;
    // from this many containers on, an offset table follows the descriptions
    const NO_OFFSET_THRESHOLD: usize = 4;
    // a container with one run: the run count, the start and the length minus one
    const ONE_RUN_LEN: usize = 3 * size_of::<u16>();

    let n = containers as usize;
    let mut bytes = Vec::new();
    bytes.extend_from_slice(
        &(SERIAL_COOKIE | (u32::from(containers - 1) << u16::BITS)).to_le_bytes(),
    );
    // every container is a run container
    bytes.extend(std::iter::repeat_n(u8::MAX, n.div_ceil(u8::BITS as usize)));
    for key in 0..containers {
        // the container key, then its value count minus one
        bytes.extend_from_slice(&key.to_le_bytes());
        bytes.extend_from_slice(&u16::MAX.to_le_bytes());
    }
    if n >= NO_OFFSET_THRESHOLD {
        let start = bytes.len() + size_of::<u32>() * n;
        for i in 0..n {
            bytes.extend_from_slice(&((start + ONE_RUN_LEN * i) as u32).to_le_bytes());
        }
    }
    for _ in 0..containers {
        // one run from the first value covering the whole range
        bytes.extend_from_slice(&1_u16.to_le_bytes());
        bytes.extend_from_slice(&0_u16.to_le_bytes());
        bytes.extend_from_slice(&u16::MAX.to_le_bytes());
    }
    bytes
}

/// Serialized roaring bitmap with one run container of `runs` single-value runs in descending
/// order.
///
/// Decoding inserts each run at the front, so the work grows with the square of `runs`.
fn descending_runs_bitmap(runs: u16) -> Vec<u8> {
    assert!(runs > 0, "a container needs at least one run");
    // header cookie of a bitmap with run containers, for one container
    const SERIAL_COOKIE: u32 = 12347;
    let mut bytes = SERIAL_COOKIE.to_le_bytes().to_vec();
    // the only container is a run container
    bytes.push(1);
    // the container key, then its value count minus one
    bytes.extend_from_slice(&0_u16.to_le_bytes());
    bytes.extend_from_slice(&(runs - 1).to_le_bytes());
    bytes.extend_from_slice(&runs.to_le_bytes());
    for start in (0..runs).rev() {
        // a run of one value
        bytes.extend_from_slice(&start.to_le_bytes());
        bytes.extend_from_slice(&0_u16.to_le_bytes());
    }
    bytes
}

/// A skip bitmap that declares too many containers is refused before it is decoded.
///
/// A few hundred bytes can stand for over a million rounds, so the container count is checked
/// first.
#[test]
fn test_skip_bitmap_is_refused_before_decoding() {
    use super::message::MAX_SKIP_ROUND_CONTAINERS;
    use crate::state_sync::CertificateCollector;

    let fixture = CommitteeFixture::builder(MemDatabase::default).build();
    let config = fixture.authorities().next().unwrap().consensus_config();
    // The server decodes a skip bitmap only for committee members, so the origin must be one.
    let origin = fixture.authorities().next().unwrap().id();
    let max_response_size = LibP2pConfig::default().max_rpc_message_size;
    let request = |bitmap: Vec<u8>| MissingCertificatesRequest {
        skip_rounds: [(origin.clone(), bitmap)].into_iter().collect(),
        max_response_size,
        ..Default::default()
    };
    let refusal = |bitmap: Vec<u8>| {
        CertificateCollector::new(request(bitmap), config.clone(), CertScope::Current).err()
    };
    let max_containers = u16::try_from(MAX_SKIP_ROUND_CONTAINERS).expect("fits a container key");

    // One container over the limit stands for over a million rounds.
    let over = full_run_bitmap(max_containers + 1);
    let bitmap = roaring::RoaringBitmap::deserialize_from(&over[..]).expect("valid bitmap");
    assert_eq!(bitmap.len(), u64::from(max_containers + 1) << u16::BITS);
    assert_matches!(refusal(over), Some(PrimaryNetworkError::StdIo(_)));

    // A bitmap written by the roaring crate with one container too many is refused too.
    let mut spread = roaring::RoaringBitmap::new();
    for key in 0..=u32::from(max_containers) {
        spread.insert(key << u16::BITS);
    }
    let mut written = Vec::new();
    spread.serialize_into(&mut written).expect("serialize");
    assert_matches!(refusal(written), Some(PrimaryNetworkError::StdIo(_)));

    // A bitmap longer than any honest one is refused before decoding.
    // Each run takes four bytes, twice what an honest round takes.
    let runs = u16::try_from(max_skip_rounds() + 1).expect("fits a container");
    assert_matches!(
        refusal(descending_runs_bitmap(runs)),
        Some(PrimaryNetworkError::InvalidRequest(reason)) if reason.contains("too long")
    );

    // Within the container limit, a bitmap over the round limit is refused.
    assert_matches!(
        refusal(full_run_bitmap(max_containers)),
        Some(PrimaryNetworkError::InvalidRequest(_))
    );

    // An unknown header is refused.
    assert_matches!(refusal(vec![1, 2, 3]), Some(PrimaryNetworkError::StdIo(_)));

    // An honest bitmap at the round limit is accepted.
    let lower_bound = 10;
    let max_rounds = u32::try_from(max_skip_rounds()).expect("fits a round");
    let honest = MissingCertificatesRequest::default()
        .set_bounds(
            lower_bound,
            [(origin.clone(), (lower_bound + 1..=lower_bound + max_rounds).collect())]
                .into_iter()
                .collect(),
        )
        .expect("bounds")
        .set_max_response_size(max_response_size);
    assert!(CertificateCollector::new(honest, config.clone(), CertScope::Current).is_ok());
}

/// The server decodes a skip bitmap only for an origin it serves.
///
/// That is a member of the committee of the epoch the request is served from.
/// Without a record of the previous committee, the previous epoch's tail keeps every origin.
#[test]
fn test_skip_bitmap_decoded_only_for_served_origins() {
    use crate::state_sync::CertificateCollector;
    use rand::{rngs::StdRng, SeedableRng};
    use rayls_infrastructure_storage::EpochStore;
    use rayls_infrastructure_types::{BlsKeypair, EpochRecord};

    let max_response_size = LibP2pConfig::default().max_rpc_message_size;
    // An unknown header fails to decode, so it shows whether a decode was attempted at all.
    let bad_bitmap = vec![1u8, 2, 3];
    let request = |origin: &AuthorityIdentifier| MissingCertificatesRequest {
        skip_rounds: [(origin.clone(), bad_bitmap.clone())].into_iter().collect(),
        max_response_size,
        ..Default::default()
    };
    // A decode was attempted when the bad bitmap is refused, and skipped when the request passes.
    let decoded = |origin: &AuthorityIdentifier, fixture: &CommitteeFixture<MemDatabase>, scope| {
        let config = fixture.authorities().next().unwrap().consensus_config();
        match CertificateCollector::new(request(origin), config, scope) {
            Err(PrimaryNetworkError::StdIo(_)) => true,
            Ok(_) => false,
            Err(e) => panic!("unexpected error: {e:?}"),
        }
    };

    // Epoch 1, with a record of epoch 0 whose committee had one member that has since left.
    let departed = *BlsKeypair::generate(&mut StdRng::seed_from_u64(7)).public();
    let record = EpochRecord { epoch: 0, committee: vec![departed], ..Default::default() };
    let fixture = CommitteeFixture::builder(move || {
        let db = MemDatabase::default();
        db.save_epoch_record(&record).expect("previous epoch record");
        db
    })
    .epoch(1)
    .build();
    let member = fixture.authorities().next().unwrap().id();
    let departed = AuthorityIdentifier::from(departed);
    let outsider = AuthorityIdentifier::dummy_for_test(200);

    // The current epoch decodes only for current members.
    assert!(decoded(&member, &fixture, CertScope::Current));
    assert!(!decoded(&departed, &fixture, CertScope::Current));
    assert!(!decoded(&outsider, &fixture, CertScope::Current));

    // The previous epoch decodes only for its own members.
    assert!(decoded(&departed, &fixture, CertScope::PrevEpoch));
    assert!(!decoded(&member, &fixture, CertScope::PrevEpoch));
    assert!(!decoded(&outsider, &fixture, CertScope::PrevEpoch));

    // With no record of the previous committee, the previous epoch decodes for every origin.
    let unknown = CommitteeFixture::builder(MemDatabase::default).epoch(1).build();
    assert!(decoded(&outsider, &unknown, CertScope::PrevEpoch));
    assert!(!decoded(&outsider, &unknown, CertScope::Current));
}
