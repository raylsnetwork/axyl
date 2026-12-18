//! Certificate fetcher tests

use crate::{
    certificate_fetcher::{
        CertificateFetcher, STALE_SKIP_ROUNDS_CATCHUP_THRESHOLD,
        STALE_SKIP_ROUNDS_FALLBACK_THRESHOLD,
    },
    consensus_bus::NodeMode,
    error::CertManagerError,
    network::{PrimaryRequest, PrimaryResponse},
    state_sync::StateSynchronizer,
    ConsensusBus,
};
use assert_matches::assert_matches;
use rayls_consensus_network::{
    error::NetworkError,
    types::{NetworkCommand, NetworkHandle},
    OutboundFailure,
};
use rayls_infrastructure_storage::{mem_db::MemDatabase, CertificateStore, PayloadStore};
use rayls_infrastructure_types::{
    BlsSignature, Certificate, CommittedSubDag, ConsensusHeader, Epoch, Hash as _, Header,
    ReputationScores, Round, SignatureVerificationState, TaskManager,
};
use rayls_testing_test_utils_committee::CommitteeFixture;
use std::{collections::BTreeSet, time::Duration};
use tokio::{
    sync::mpsc::{self, error::TryRecvError},
    time::sleep,
};

/// Most skip rounds a request may carry per authority, as configured by default.
fn max_skip_rounds() -> usize {
    rayls_infrastructure_config::SyncConfig::default().max_skip_rounds_for_missing_certs
}

async fn verify_certificates_in_store<DB: CertificateStore>(
    certificate_store: &DB,
    certificates: &[Certificate],
    expected_verified_directly_count: u64,
) {
    let mut missing = None;
    let mut verified_directly = 0;
    for _ in 0..20 {
        missing = None;
        verified_directly = 0;
        for (i, _) in certificates.iter().enumerate() {
            if let Ok(Some(cert)) = certificate_store.read(certificates[i].digest()) {
                match cert.signature_verification_state() {
                    SignatureVerificationState::VerifiedDirectly(_) => verified_directly += 1,
                    _ => panic!(
                        "Found unexpected stored signature state {:?}",
                        cert.signature_verification_state()
                    ),
                };
                continue;
            }
            missing = Some(i);
            break;
        }
        if missing.is_none() {
            break;
        }
        sleep(Duration::from_secs(1)).await;
    }
    if let Some(i) = missing {
        panic!(
            "Missing certificate in store: input index {}, certificate: {:?}",
            i, certificates[i]
        );
    }

    assert_eq!(
        verified_directly,
        expected_verified_directly_count,
        "Verified {verified_directly} certificates directly in the store, expected {expected_verified_directly_count}"
    );
}

fn verify_certificates_not_in_store<DB: CertificateStore>(
    certificate_store: &DB,
    certificates: &[Certificate],
) {
    let found_certificates =
        certificate_store.read_all(certificates.iter().map(|c| c.digest())).unwrap();

    let found_count = found_certificates.iter().filter(|&c| c.is_some()).count();

    assert_eq!(found_count, 0, "Found {found_count} certificates in the store");
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn fetch_certificates_basic() {
    let fixture = CommitteeFixture::builder(MemDatabase::default).randomize_ports(true).build();
    let primary = fixture.authorities().next().unwrap();

    let certificate_store = primary.consensus_config().node_storage().clone();
    let payload_store = primary.consensus_config().node_storage().clone();

    // Signal rounds

    let cb = ConsensusBus::new();
    // Make a synchronizer for certificates.
    let task_manager = TaskManager::default();
    let synchronizer =
        StateSynchronizer::new(primary.consensus_config(), cb.clone(), task_manager.get_spawner());
    synchronizer.spawn(&task_manager);

    let (sender, mut fake_receiver) = mpsc::channel(1000);
    let client_network: NetworkHandle<PrimaryRequest, PrimaryResponse> = NetworkHandle::new(sender);

    // Make a certificate fetcher
    CertificateFetcher::spawn(
        primary.consensus_config(),
        client_network.into(),
        cb.clone(),
        synchronizer.clone(),
        &task_manager,
    );

    // Generate headers and certificates in successive rounds
    let genesis_certs: Vec<_> = Certificate::genesis(&fixture.committee());
    for cert in genesis_certs.iter() {
        certificate_store.write(cert.clone()).expect("Writing certificate to store failed");
    }

    let mut current_round: Vec<_> =
        genesis_certs.into_iter().map(|cert| cert.header().clone()).collect();
    let mut headers = vec![];
    let rounds = 100;
    for i in 0..rounds {
        let parents: BTreeSet<_> =
            current_round.into_iter().map(|header| fixture.certificate(&header).digest()).collect();
        (_, current_round) = fixture.headers_round(i, &parents);
        headers.extend(current_round.clone());
    }

    // Avoid any sort of missing payload by pre-populating the batch
    for (digest, worker_id) in headers.iter().flat_map(|h| h.payload().iter()) {
        payload_store.write_payload(digest, worker_id).unwrap();
    }

    let total_certificates = fixture.authorities().count() * rounds as usize;
    // Create certificates test data.
    let mut certificates = vec![];
    for header in headers.into_iter() {
        certificates.push(fixture.certificate(&header));
    }
    assert_eq!(certificates.len(), total_certificates); // note genesis is not included
    assert_eq!(400, total_certificates);

    let mut num_written = 4;
    for cert in certificates.iter_mut().take(num_written) {
        // Manually writing the certificates to store so we can consider them verified
        // directly
        cert.set_signature_verification_state(SignatureVerificationState::VerifiedDirectly(
            cert.aggregated_signature().expect("Invalid Signature"),
        ));
        certificate_store.write(cert.clone()).expect("Writing certificate to store failed");
    }

    // Send a primary message for a certificate with parents that do not exist locally, to trigger
    // fetching.
    let target_index = 123;
    let expected_digest = certificates[target_index].digest();
    let error = synchronizer.process_peer_certificate(certificates[target_index].clone()).await;
    assert_matches!(error, Err(CertManagerError::Pending(digest)) if digest == expected_digest);

    // Verify the fetch request.
    let mut first_batch_len = 0;
    let mut first_batch_resp = vec![];
    if let Some(NetworkCommand::SendRequest {
        peer: _,
        request: PrimaryRequest::MissingCertificates { inner },
        reply,
    }) = fake_receiver.recv().await
    {
        let (lower_bound, skip_rounds) = inner.get_bounds(max_skip_rounds(), |_| true).unwrap();
        // Every authority has a contiguous prefix up through round 1, so the fetcher
        // tightens exclusive_lower_bound to 1 and prunes the now-redundant skip entries.
        assert_eq!(lower_bound, 1);
        assert_eq!(skip_rounds.len(), fixture.authorities().count());
        for rounds in skip_rounds.values() {
            assert!(rounds.is_empty());
        }

        // Send back another 62 certificates.
        first_batch_len = 62;
        first_batch_resp = certificates
            .iter()
            .skip(num_written)
            .take(first_batch_len)
            .cloned()
            .collect::<Vec<_>>();
        reply.send(Ok(PrimaryResponse::RequestedCertificates(first_batch_resp.clone()))).unwrap();
    }

    // The certificates up to index 66 (4 + 62) should be written to store eventually by core.
    verify_certificates_in_store(
        &certificate_store,
        &certificates[0..(num_written + first_batch_len)],
        66, // 2 fetched certs verified directly + the initial 4 inserted
    )
    .await;
    num_written += first_batch_len;
    // The certificate fetcher should send out another fetch request, because it has not received
    // certificate 123.
    let second_batch_len;
    let second_batch_resp;
    loop {
        match fake_receiver.recv().await {
            Some(NetworkCommand::SendRequest {
                peer: _,
                request: PrimaryRequest::MissingCertificates { inner },
                reply,
            }) => {
                let (lower_bound, skip_rounds) =
                    inner.get_bounds(max_skip_rounds(), |_| true).unwrap();
                if lower_bound < 16 {
                    // Drain the fetch requests sent out before the fetcher finished processing
                    // the first batch (their tightened lower_bound is still below round 16).
                    reply
                        .send(Ok(PrimaryResponse::RequestedCertificates(first_batch_resp.clone())))
                        .unwrap();
                    continue;
                }
                // With the contiguous-prefix optimization, the fetcher's known rounds are
                // split across lower_bound (the common contiguous prefix) and skip_rounds
                // (per-authority entries above the prefix). Combined, each authority must
                // still cover rounds 1..=16 or 1..=17.
                assert!(lower_bound == 16 || lower_bound == 17);
                assert_eq!(skip_rounds.len(), fixture.authorities().count());
                for (_, rounds) in skip_rounds {
                    let combined: Vec<Round> =
                        (1..=lower_bound).chain(rounds.into_iter()).collect();
                    assert!(
                        combined == (1..=16).collect::<Vec<_>>()
                            || combined == (1..=17).collect::<Vec<_>>()
                    );
                }

                // Send back another 123 + 1 - 66 = 58 certificates.
                second_batch_len = target_index + 1 - num_written;
                second_batch_resp = certificates
                    .iter()
                    .skip(num_written)
                    .take(second_batch_len)
                    .cloned()
                    .collect::<Vec<_>>();
                reply
                    .send(Ok(PrimaryResponse::RequestedCertificates(second_batch_resp.clone())))
                    .unwrap();
                break;
            }
            Some(_) => {}
            None => panic!("Unexpected channel closing!"),
        }
    }

    // The certificates up to index 124 (4 + 62 + 58) should become available in store eventually.
    verify_certificates_in_store(
        &certificate_store,
        &certificates[0..(num_written + second_batch_len)],
        124, // 6 fetched certs verified directly + the initial 4 inserted
    )
    .await;
    num_written += second_batch_len;

    // No new fetch request is expected.
    sleep(Duration::from_secs(5)).await;
    loop {
        match fake_receiver.try_recv() {
            Ok(NetworkCommand::SendRequest {
                peer: _,
                request: PrimaryRequest::MissingCertificates { inner },
                reply,
            }) => {
                let (lower_bound, skip_rounds) =
                    inner.get_bounds(max_skip_rounds(), |_| true).unwrap();
                let all_empty = skip_rounds.values().all(|r| r.is_empty());
                if lower_bound < 31 || all_empty {
                    // Drain the fetch requests sent out before the fetcher finished processing
                    // the second batch (tightened lower_bound < target), or benign periodic
                    // probes after the target is satisfied (lower_bound >= target, skip_rounds
                    // fully pruned because every authority has a contiguous prefix).
                    reply
                        .send(Ok(PrimaryResponse::RequestedCertificates(second_batch_resp.clone())))
                        .unwrap();
                    continue;
                }
                panic!("No more fetch request is expected! {inner:#?}");
            }
            Ok(_) => {}
            Err(TryRecvError::Empty) => break,
            Err(TryRecvError::Disconnected) => panic!("Unexpected disconnect!"),
        }
    }

    let target_index = num_written + 204;
    let expected_digest = certificates[target_index].digest();
    let error = synchronizer.process_peer_certificate(certificates[target_index].clone()).await;
    assert_matches!(error, Err(CertManagerError::Pending(digest)) if digest == expected_digest);

    // Verify the fetch request.
    if let Some(req) = fake_receiver.recv().await {
        match req {
            NetworkCommand::SendRequest { peer: _, request, reply } => match request {
                PrimaryRequest::MissingCertificates { inner } => {
                    let (lower_bound, skip_rounds) =
                        inner.get_bounds(max_skip_rounds(), |_| true).unwrap();
                    // All authorities have a contiguous {1..=31} prefix so the tightened
                    // exclusive_lower_bound is 31 and skip_rounds is pruned to empty.
                    assert_eq!(lower_bound, 31);
                    assert_eq!(skip_rounds.len(), fixture.authorities().count());
                    for rounds in skip_rounds.values() {
                        assert!(rounds.is_empty());
                    }

                    // Send out a batch of malformed certificates.
                    let mut certs = Vec::new();
                    // Add cert missing parent info.
                    let mut cert = certificates[num_written].clone();
                    cert.header_mut_for_test().clear_parents_for_test();
                    certs.push(cert);
                    // Add cert with incorrect digest.
                    let mut cert = certificates[num_written].clone();

                    // Use dummy, default header for bad data
                    let wolf_header = Header::default();
                    cert.update_header_for_test(wolf_header);
                    certs.push(cert);
                    // Add cert without all parents in storage.
                    certs.push(certificates[num_written + 1].clone());
                    reply.send(Ok(PrimaryResponse::RequestedCertificates(certs))).unwrap();
                }
                _ => panic!("not missing certs!"),
            },
            _ => panic!("not send request!"),
        }
    } else {
        panic!("no request!")
    }

    // Verify no certificate is written to store.
    sleep(Duration::from_secs(1)).await;
    verify_certificates_not_in_store(&certificate_store, &certificates[num_written..target_index]);

    assert!(!synchronizer
        .identify_unknown_parents(&certificates[target_index].header)
        .await
        .unwrap()
        .is_empty());

    // Verify the fetch request.
    if let Some(req) = fake_receiver.recv().await {
        match req {
            NetworkCommand::SendRequest { peer: _, request, reply } => match request {
                PrimaryRequest::MissingCertificates { inner } => {
                    let (lower_bound, skip_rounds) =
                        inner.get_bounds(max_skip_rounds(), |_| true).unwrap();
                    // All authorities have a contiguous {1..=31} prefix so the tightened
                    // exclusive_lower_bound is 31 and skip_rounds is pruned to empty.
                    assert_eq!(lower_bound, 31);
                    assert_eq!(skip_rounds.len(), fixture.authorities().count());
                    for rounds in skip_rounds.values() {
                        assert!(rounds.is_empty());
                    }

                    // Send out a batch of certificates with bad signatures for all certificates.
                    let mut certs = Vec::new();
                    for cert in certificates.iter().skip(num_written).take(204) {
                        let mut cert = cert.clone();
                        cert.set_signature_verification_state(
                            SignatureVerificationState::Unverified(BlsSignature::default()),
                        );
                        certs.push(cert);
                    }
                    reply.send(Ok(PrimaryResponse::RequestedCertificates(certs))).unwrap();
                }
                _ => panic!("not missing certs!"),
            },
            _ => panic!("not send request!"),
        }
    } else {
        panic!("no request!")
    }

    sleep(Duration::from_secs(1)).await;
    verify_certificates_not_in_store(&certificate_store, &certificates[num_written..target_index]);

    assert!(!synchronizer
        .identify_unknown_parents(&certificates[target_index].header)
        .await
        .unwrap()
        .is_empty());

    // Verify the fetch request.
    if let Some(req) = fake_receiver.recv().await {
        match req {
            NetworkCommand::SendRequest { peer: _, request, reply } => match request {
                PrimaryRequest::MissingCertificates { inner } => {
                    let (lower_bound, skip_rounds) =
                        inner.get_bounds(max_skip_rounds(), |_| true).unwrap();
                    // All authorities have a contiguous {1..=31} prefix so the tightened
                    // exclusive_lower_bound is 31 and skip_rounds is pruned to empty.
                    assert_eq!(lower_bound, 31);
                    assert_eq!(skip_rounds.len(), fixture.authorities().count());
                    for rounds in skip_rounds.values() {
                        assert!(rounds.is_empty());
                    }

                    // Send out a batch of certificates with good signatures.
                    // The certificates 4 + 62 + 58 + 204 = 328 should become available in store
                    // eventually
                    let mut certs = Vec::new();
                    for cert in certificates.iter().skip(num_written).take(204) {
                        certs.push(cert.clone());
                    }
                    reply.send(Ok(PrimaryResponse::RequestedCertificates(certs))).unwrap();
                }
                _ => panic!("not missing certs!"),
            },
            _ => panic!("not send request!"),
        }
    } else {
        panic!("no request!")
    }

    verify_certificates_in_store(
        &certificate_store,
        &certificates[(target_index - 60)..(target_index)],
        60, /* 18,  // 14 fetched certs verified directly + the initial 4 inserted (what's left
             * in the range) */
    )
    .await;
}

#[test]
fn epoch_stamp_follows_the_fork_at_the_next_block() {
    use super::epoch_stamp;
    // Never: always the original request
    assert_eq!(epoch_stamp(None, 0, 484), None);
    assert_eq!(epoch_stamp(None, 1_000_000, 484), None);
    // block-scheduled: stamped once the next block to execute reaches the activation block
    assert_eq!(epoch_stamp(Some(100), 98, 484), None);
    assert_eq!(epoch_stamp(Some(100), 99, 484), Some(484));
    assert_eq!(epoch_stamp(Some(100), 500, 484), Some(484));
    // local networks activate at genesis: stamped before any block executed
    assert_eq!(epoch_stamp(Some(0), 0, 7), Some(7));
    // no overflow at the top of the range
    assert_eq!(epoch_stamp(Some(u64::MAX), u64::MAX, 1), Some(1));
}

/// The highest round the fetcher under test already has from every authority.
const STORED_ROUND: Round = 1;

/// A certificate fetcher for the first authority, and the requests it sends.
struct FetcherUnderTest {
    /// Requests the fetcher sends to peers.
    requests: mpsc::Receiver<NetworkCommand<PrimaryRequest, PrimaryResponse>>,
    /// The fetcher's bus, to change its node mode.
    consensus_bus: ConsensusBus,
    /// Keeps the fetcher's tasks running.
    _task_manager: TaskManager,
}

impl FetcherUnderTest {
    /// Start a fetcher that has round [STORED_ROUND] from every authority, plus `extra`.
    ///
    /// The network tip is in the node's own epoch, so the node fetches in it. It then receives
    /// a certificate whose parents it lacks, so it starts fetching.
    async fn start(
        fixture: &CommitteeFixture<MemDatabase>,
        extra: Vec<Certificate>,
        mode: NodeMode,
    ) -> Self {
        // Rounds of certificates to build, so the trigger is missing its parents.
        const ROUNDS: Round = 3;

        let primary = fixture.authorities().next().unwrap();
        let store = primary.consensus_config().node_storage().clone();
        let cb = ConsensusBus::new();
        cb.node_mode().send_replace(mode);
        publish_network_tip(&cb, fixture.committee().epoch());
        let task_manager = TaskManager::default();
        let synchronizer = StateSynchronizer::new(
            primary.consensus_config(),
            cb.clone(),
            task_manager.get_spawner(),
        );
        synchronizer.spawn(&task_manager);
        let (sender, requests) = mpsc::channel(1000);
        let network: NetworkHandle<PrimaryRequest, PrimaryResponse> = NetworkHandle::new(sender);
        CertificateFetcher::spawn(
            primary.consensus_config(),
            network.into(),
            cb.clone(),
            synchronizer.clone(),
            &task_manager,
        );

        let genesis = Certificate::genesis(&fixture.committee());
        for cert in &genesis {
            store.write(cert.clone()).expect("write genesis");
        }
        let mut parents: BTreeSet<_> = genesis.iter().map(|cert| cert.digest()).collect();
        let mut certificates = vec![];
        for round in 0..ROUNDS {
            let (_, headers) = fixture.headers_round(round, &parents);
            for (digest, worker_id) in headers.iter().flat_map(|h| h.payload().iter()) {
                store.write_payload(digest, worker_id).expect("write payload");
            }
            let round_certs: Vec<_> = headers.iter().map(|h| fixture.certificate(h)).collect();
            parents = round_certs.iter().map(|cert| cert.digest()).collect();
            certificates.push(round_certs);
        }

        for mut cert in certificates[0].clone().into_iter().chain(extra) {
            cert.set_signature_verification_state(SignatureVerificationState::VerifiedDirectly(
                cert.aggregated_signature().expect("signed certificate"),
            ));
            store.write(cert).expect("write certificate");
        }
        let trigger = certificates.last().unwrap()[0].clone();
        let result = synchronizer.process_peer_certificate(trigger).await;
        assert_matches!(result, Err(CertManagerError::Pending(_)));

        Self { requests, consensus_bus: cb, _task_manager: task_manager }
    }

    /// The next missing-certificates request, with the channel for its answer.
    async fn next_request(
        &mut self,
    ) -> (
        crate::network::MissingCertificatesRequest,
        tokio::sync::oneshot::Sender<
            rayls_consensus_network::types::NetworkResult<PrimaryResponse>,
        >,
    ) {
        loop {
            match self.requests.recv().await.expect("fetcher still running") {
                NetworkCommand::SendRequest {
                    request: PrimaryRequest::MissingCertificates { inner },
                    reply,
                    ..
                } => return (inner, reply),
                _ => continue,
            }
        }
    }

    /// Fail if the fetcher asks for certificates within `period`, or has stopped.
    async fn assert_no_fetch(&mut self, period: Duration) {
        sleep(period).await;
        loop {
            let command = match self.requests.try_recv() {
                Ok(command) => command,
                Err(TryRecvError::Empty) => return,
                Err(TryRecvError::Disconnected) => panic!("fetcher stopped"),
            };
            if let NetworkCommand::SendRequest { request, .. } = command {
                assert!(
                    !matches!(
                        request,
                        PrimaryRequest::MissingCertificates { .. }
                            | PrimaryRequest::MissingCertificatesInEpoch { .. }
                    ),
                    "fetched certificates in an epoch the network has left"
                );
            }
        }
    }

    /// Publish a network tip whose leader is in `epoch`, as the state-sync walk does.
    fn set_network_tip(&self, epoch: Epoch) {
        publish_network_tip(&self.consensus_bus, epoch);
    }
}

/// Publish a network tip whose leader is in `epoch` on `consensus_bus`.
fn publish_network_tip(consensus_bus: &ConsensusBus, epoch: Epoch) {
    let mut leader = Certificate::default();
    leader.header.epoch = epoch;
    let sub_dag = CommittedSubDag::new(vec![], leader, 1, ReputationScores::default(), None);
    let tip = ConsensusHeader { sub_dag, number: 1, ..Default::default() };
    consensus_bus.last_consensus_header().send_replace(tip);
}

/// Long enough for several periodic probes while catching up.
const SEVERAL_PROBES: Duration = Duration::from_secs(60);

/// A node catching up does not fetch certificates in an epoch the network has left.
///
/// It replays that epoch from consensus headers and cannot rejoin in it. Peers would only
/// send the epoch's kept tail, whose oldest parents no one holds, again on every fetch.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_catching_up_node_does_not_fetch_in_an_epoch_the_network_left() {
    let fixture = CommitteeFixture::builder(MemDatabase::default).randomize_ports(true).build();
    let epoch = fixture.committee().epoch();
    let peers = fixture.committee().size() - 1;

    let mut fetcher = FetcherUnderTest::start(&fixture, vec![], NodeMode::CvvInactive).await;
    // a tip in the node's own epoch does not stop it; a catching-up node asks every peer at once
    let mut replies = vec![];
    for _ in 0..peers {
        let (_, reply) = tokio::time::timeout(SEVERAL_PROBES, fetcher.next_request())
            .await
            .expect("the node did not fetch in its own epoch");
        replies.push(reply);
    }

    // the network moves on while the node is still catching up in this epoch
    fetcher.set_network_tip(epoch + 1);
    for reply in replies {
        let _ = reply.send(Ok(PrimaryResponse::RequestedCertificates(vec![])));
    }
    fetcher.assert_no_fetch(SEVERAL_PROBES).await;
}

/// An active validator still finishing an epoch the network has left keeps fetching.
///
/// Peers keep the closed epoch's tail for it.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn an_active_node_fetches_in_an_epoch_the_network_left() {
    let fixture = CommitteeFixture::builder(MemDatabase::default).randomize_ports(true).build();
    let epoch = fixture.committee().epoch();
    let peers = fixture.committee().size() - 1;

    let mut fetcher = FetcherUnderTest::start(&fixture, vec![], NodeMode::CvvActive).await;
    // the network moves on; an active node asks one peer at a time, none has anything
    fetcher.set_network_tip(epoch + 1);
    for _ in 0..peers {
        let (_, reply) = fetcher.next_request().await;
        let _ = reply.send(Ok(PrimaryResponse::RequestedCertificates(vec![])));
    }

    // a later fetch, which goes through the epoch check, still asks
    tokio::time::timeout(SEVERAL_PROBES, fetcher.next_request())
        .await
        .expect("the active node stopped fetching");
}

/// A request names only committee members, even when the store holds other origins.
///
/// Peers skip other origins, and a longer list could pass the limit peers enforce.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn fetch_request_names_only_committee_members() {
    let fixture = CommitteeFixture::builder(MemDatabase::default).randomize_ports(true).build();
    let outsiders = CommitteeFixture::builder(MemDatabase::default).randomize_ports(true).build();
    let genesis: BTreeSet<_> =
        Certificate::genesis(&outsiders.committee()).iter().map(|cert| cert.digest()).collect();
    let (_, headers) = outsiders.headers_round(0, &genesis);
    let outsider_cert = outsiders.certificate(&headers[0]);

    let mut fetcher =
        FetcherUnderTest::start(&fixture, vec![outsider_cert], NodeMode::CvvActive).await;
    let (request, _reply) = fetcher.next_request().await;
    let (_, skip_rounds) = request.get_bounds(max_skip_rounds(), |_| true).unwrap();
    let committee = fixture.committee();
    assert_eq!(skip_rounds.len(), committee.size());
    assert!(skip_rounds.keys().all(|origin| committee.is_authority(origin)));
}

/// Busy peers are not failures, so the fetcher keeps its skip rounds.
///
/// Repeated failures make the fetcher drop its skip rounds and ask for everything.
/// Doing that because peers are busy would only add to their load.
/// An active node asks one peer at a time, and a catching-up node asks every peer at once.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn busy_peers_do_not_trigger_the_stale_session_fallback() {
    let fixture = CommitteeFixture::builder(MemDatabase::default).randomize_ports(true).build();
    let peers = fixture.committee().size() - 1;
    // Answer busy for more fetch rounds than the fallback needs, in either node mode.
    let threshold = STALE_SKIP_ROUNDS_FALLBACK_THRESHOLD.max(STALE_SKIP_ROUNDS_CATCHUP_THRESHOLD);
    let busy_answers = (threshold as usize + 1) * peers;

    for mode in [NodeMode::CvvActive, NodeMode::CvvInactive] {
        let mut fetcher = FetcherUnderTest::start(&fixture, vec![], mode).await;
        for _ in 0..busy_answers {
            let (request, reply) = fetcher.next_request().await;
            let (lower_bound, _) = request.get_bounds(max_skip_rounds(), |_| true).unwrap();
            assert_eq!(lower_bound, STORED_ROUND, "{mode:?}: busy answers dropped the skip rounds");
            let _ = reply.send(Ok(PrimaryResponse::Busy));
        }
    }
}

/// Busy rounds slow an active node down, as failed rounds do.
///
/// Otherwise one member that always answers busy would stop it from backing off.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn busy_rounds_grow_the_backoff() {
    // Enough rounds for the backoff to outlast one fetch round.
    const ROUNDS: usize = 12;

    let fixture = CommitteeFixture::builder(MemDatabase::default).randomize_ports(true).build();
    let peers = fixture.committee().size() - 1;
    let mut fetcher = FetcherUnderTest::start(&fixture, vec![], NodeMode::CvvActive).await;

    // When each fetch round sends its first request.
    let mut starts = vec![];
    for _ in 0..ROUNDS {
        for peer in 0..peers {
            let (_, reply) = fetcher.next_request().await;
            if peer == 0 {
                starts.push(tokio::time::Instant::now());
            }
            let _ = reply.send(Ok(PrimaryResponse::Busy));
        }
    }
    let gaps: Vec<_> = starts.windows(2).map(|pair| pair[1] - pair[0]).collect();
    assert!(gaps.last() > gaps.first(), "busy rounds did not grow the backoff: {gaps:?}");
    let metrics = &fetcher.consensus_bus.primary_metrics().node_metrics;
    assert!(metrics.certificate_fetcher_consecutive_busy.get() > 0, "busy rounds not shown");
}

/// Busy rounds while catching up do not delay the first fetch once active.
///
/// Catching up never backs off, so those rounds must not count once active.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn busy_rounds_while_catching_up_do_not_delay_the_active_node() {
    // Enough rounds to reach the backoff cap, had they counted.
    const ROUNDS: usize = 20;
    // Well under the backoff cap, and above one fetch round.
    const FIRST_FETCH_WITHIN: Duration = Duration::from_secs(20);

    let fixture = CommitteeFixture::builder(MemDatabase::default).randomize_ports(true).build();
    let peers = fixture.committee().size() - 1;
    let mut fetcher = FetcherUnderTest::start(&fixture, vec![], NodeMode::CvvInactive).await;
    let busy = || Ok(PrimaryResponse::Busy);

    // A catching-up node asks every peer at once, and every peer is busy.
    for _ in 0..ROUNDS * peers {
        let (_, reply) = fetcher.next_request().await;
        let _ = reply.send(busy());
    }

    // The node becomes active, e.g. from certificates it got by gossip.
    fetcher.consensus_bus.node_mode().send_replace(NodeMode::CvvActive);
    let switched = tokio::time::Instant::now();
    let _ = fetcher.next_request().await;
    let waited = switched.elapsed();
    assert!(waited < FIRST_FETCH_WITHIN, "first active fetch waited {waited:?}");
}

/// One busy peer does not hide that the other peers sent nothing usable.
///
/// Peers that have nothing to send is the case the stale-session fallback is for.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn one_busy_peer_does_not_hide_empty_answers() {
    let fixture = CommitteeFixture::builder(MemDatabase::default).randomize_ports(true).build();
    let peers = fixture.committee().size() - 1;

    // The other peers send an empty answer, or one we cannot decode.
    for malformed in [false, true] {
        let mut fetcher = FetcherUnderTest::start(&fixture, vec![], NodeMode::CvvInactive).await;

        // A catching-up node asks every peer at once, so each fetch round is `peers` requests.
        // The first peer of each round is busy.
        // Nothing is garbage collected in this test, so the fallback asks from round 0.
        let gc_round = 0;
        'rounds: for fetch_round in 0..=STALE_SKIP_ROUNDS_CATCHUP_THRESHOLD {
            for peer in 0..peers {
                let (request, reply) = fetcher.next_request().await;
                let (lower_bound, _) = request.get_bounds(max_skip_rounds(), |_| true).unwrap();
                if fetch_round == STALE_SKIP_ROUNDS_CATCHUP_THRESHOLD {
                    assert_eq!(lower_bound, gc_round, "no fallback, malformed {malformed}");
                    break 'rounds;
                }
                assert_eq!(lower_bound, STORED_ROUND);
                let answer = if peer == 0 {
                    Ok(PrimaryResponse::Busy)
                } else if malformed {
                    let io = std::io::Error::new(std::io::ErrorKind::InvalidData, "bad answer");
                    Err(NetworkError::Outbound(OutboundFailure::Io(io)))
                } else {
                    Ok(PrimaryResponse::RequestedCertificates(vec![]))
                };
                let _ = reply.send(answer);
            }
        }
    }
}

/// An unreachable peer or a local send error does not hide busy answers.
///
/// One validator down is common, often while the others are busy.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn an_unreachable_peer_does_not_hide_busy_answers() {
    let fixture = CommitteeFixture::builder(MemDatabase::default).randomize_ports(true).build();
    let peers = fixture.committee().size() - 1;
    let threshold = STALE_SKIP_ROUNDS_FALLBACK_THRESHOLD.max(STALE_SKIP_ROUNDS_CATCHUP_THRESHOLD);

    // How the first peer fails: no error means it never answers.
    type Failure = fn() -> Option<NetworkError>;
    let failures: [(&str, Failure); 6] = [
        ("disconnected", || Some(NetworkError::Disconnected)),
        ("dial", || Some(NetworkError::Dial("refused".into()))),
        ("channel closed", || Some(NetworkError::ChannelSender("closed".into()))),
        ("queue overflow", || Some(NetworkError::RequestQueueOverflow)),
        ("ack closed", || Some(NetworkError::AckChannelClosed("dropped".into()))),
        ("silent", || None),
    ];

    for mode in [NodeMode::CvvActive, NodeMode::CvvInactive] {
        for (case, failure) in failures {
            let mut fetcher = FetcherUnderTest::start(&fixture, vec![], mode).await;
            // Requests the silent peer never answers, kept open so they time out.
            let mut unanswered = vec![];
            // In each fetch round the first peer is unreachable and the rest busy.
            for _ in 0..=threshold {
                for peer in 0..peers {
                    let (request, reply) = fetcher.next_request().await;
                    let (lower_bound, _) = request.get_bounds(max_skip_rounds(), |_| true).unwrap();
                    assert_eq!(lower_bound, STORED_ROUND, "{mode:?}, {case}");
                    if peer > 0 {
                        let busy = PrimaryResponse::Busy;
                        let _ = reply.send(Ok(busy));
                    } else if let Some(error) = failure() {
                        let _ = reply.send(Err(error));
                    } else {
                        unanswered.push(reply);
                    }
                }
            }
        }
    }
}

/// Peers that all have nothing to send still lead to the stale-session fallback while a
/// certificate is missing, in either node mode.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn empty_answers_for_a_missing_certificate_reach_the_stale_session_fallback() {
    let fixture = CommitteeFixture::builder(MemDatabase::default).randomize_ports(true).build();
    let peers = fixture.committee().size() - 1;
    // Nothing is garbage collected in this test, so the fallback asks from round 0.
    let gc_round = 0;

    for (mode, threshold) in [
        (NodeMode::CvvActive, STALE_SKIP_ROUNDS_FALLBACK_THRESHOLD),
        (NodeMode::CvvInactive, STALE_SKIP_ROUNDS_CATCHUP_THRESHOLD),
    ] {
        let mut fetcher = FetcherUnderTest::start(&fixture, vec![], mode).await;
        // Each fetch round asks every peer, one at a time when active, at once when catching up.
        'rounds: for fetch_round in 0..=threshold {
            for _ in 0..peers {
                let (request, reply) = fetcher.next_request().await;
                let (lower_bound, _) = request.get_bounds(max_skip_rounds(), |_| true).unwrap();
                if fetch_round == threshold {
                    assert_eq!(lower_bound, gc_round, "{mode:?}: no fallback");
                    break 'rounds;
                }
                assert_eq!(lower_bound, STORED_ROUND, "{mode:?}: fallback too early");
                let _ = reply.send(Ok(PrimaryResponse::RequestedCertificates(vec![])));
            }
        }
    }
}
