//! RLCodec tests used by the consensus network libp2p req/res protocol.

use super::*;
use crate::{
    admission::{AdmissionClass, ClassValues, RequestLimits},
    common::{TestPrimaryRequest, TestPrimaryResponse},
    NetworkMetrics, RLCodec,
};
use libp2p::StreamProtocol;
use rand::{rngs::StdRng, SeedableRng};
use rayls_infrastructure_types::{BlsKeypair, Certificate, CertificateDigest, Header};
use std::{
    collections::HashSet,
    num::NonZeroUsize,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};

/// A peer that never reads: every write waits forever.
struct NeverReads;

impl futures::AsyncWrite for NeverReads {
    fn poll_write(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
        _: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        Poll::Pending
    }

    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Poll::Pending
    }

    fn poll_close(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Poll::Pending
    }
}

/// An answer keeps its answer-class permits while it is written, also while the peer does not
/// read, and gives them back when the write ends: written, or dropped as libp2p drops it at the
/// request timeout.
#[tokio::test]
async fn answer_holds_its_permits_until_the_write_ends() {
    const RESPONSES: AdmissionClass = AdmissionClass::MissingCertificateResponses;
    let one = NonZeroUsize::MIN;
    let limits = RequestLimits::new(
        [(RESPONSES, ClassValues { jobs_per_peer: one, jobs_others: one })],
        Arc::new(NetworkMetrics::default()),
        "test",
    );
    // No committee yet, so the peer is an outsider and its answer takes an outsider slot.
    let slots = limits.for_members(&HashSet::new());
    let held_slots = || limits.class(RESPONSES).expect("declared").tracked_outsiders();
    let peer = *BlsKeypair::generate(&mut StdRng::seed_from_u64(0)).public();
    let mut codec = RLCodec::<TestPrimaryRequest, TestPrimaryResponse>::new(1024 * 1024);
    let protocol = StreamProtocol::new("/rayls-test");
    let held = |guard| HeldResponse {
        msg: TestPrimaryResponse::MissingCertificates(vec![Certificate::default()]),
        guard: Some(guard),
    };

    // A peer that does not read: the slot stays taken while the write waits.
    let permits = slots.acquire(RESPONSES, peer).expect("room");
    let mut stalled = NeverReads;
    let write = codec.write_response(&protocol, &mut stalled, held(permits));
    let timed_out = tokio::time::timeout(Duration::from_millis(50), async {
        let write = write;
        futures::pin_mut!(write);
        let pending = futures::poll!(write.as_mut());
        assert!(pending.is_pending(), "a peer that does not read cannot finish the write");
        assert_eq!(held_slots(), 1, "the stalled answer holds its slot");
        assert!(slots.acquire(RESPONSES, peer).is_err(), "the peer has no second answer");
        write.await
    })
    .await;
    assert!(timed_out.is_err(), "the write cannot finish");
    // The timeout dropped the write, as libp2p does at the request timeout.
    assert_eq!(held_slots(), 0, "the dropped write gave the slot back");

    // A peer that reads: the slot is given back once the answer is written.
    let permits = slots.acquire(RESPONSES, peer).expect("room again");
    let mut wire = Vec::new();
    codec.write_response(&protocol, &mut wire, held(permits)).await.expect("written");
    assert_eq!(held_slots(), 0, "the written answer gave the slot back");
}

#[tokio::test]
async fn test_encode_decode_same_message() {
    let max_chunk_size = 1024 * 1024; // 1mb
    let mut codec = RLCodec::<TestPrimaryRequest, TestPrimaryResponse>::new(max_chunk_size);
    let protocol = StreamProtocol::new("/rayls-test");

    let mut encoded = Vec::new();
    let request = TestPrimaryRequest::Vote {
        header: Header::default(),
        parents: vec![Certificate::default()],
    };
    codec
        .write_request(&protocol, &mut encoded, request.clone())
        .await
        .expect("write valid request");

    let decoded =
        codec.read_request(&protocol, &mut encoded.as_ref()).await.expect("read valid request");
    assert_eq!(decoded, request);

    let mut encoded = Vec::new();
    let response = TestPrimaryResponse::MissingParents(vec![CertificateDigest::new([b'a'; 32])]);
    codec
        .write_response(&protocol, &mut encoded, response.clone().into())
        .await
        .expect("write valid response");

    let decoded =
        codec.read_response(&protocol, &mut encoded.as_ref()).await.expect("read valid response");
    assert_eq!(decoded.into_inner(), response);
}

#[tokio::test]
async fn test_fail_to_write_message_too_big() {
    let max_chunk_size = 100; // 100 bytes is too small
    let mut codec = RLCodec::<TestPrimaryRequest, TestPrimaryResponse>::new(max_chunk_size);
    let protocol = StreamProtocol::new("/rayls-test");

    let mut encoded = Vec::new();
    let request = TestPrimaryRequest::Vote {
        header: Header::default(),
        parents: vec![Certificate::default()],
    };
    let res = codec.write_request(&protocol, &mut encoded, request).await;
    assert!(res.is_err());

    let mut encoded = Vec::new();
    let response = TestPrimaryResponse::MissingCertificates(vec![Certificate::default()]);
    let res = codec.write_response(&protocol, &mut encoded, response.into()).await;
    assert!(res.is_err());
}

#[tokio::test]
async fn test_reject_message_prefix_too_big() {
    let max_chunk_size = 344; // 344 bytes
    let mut honest_peer = RLCodec::<TestPrimaryRequest, TestPrimaryResponse>::new(max_chunk_size);
    let protocol = StreamProtocol::new("/rayls-test");
    // malicious peer writes legit messages that are too big
    // "legit" means correct prefix and valid data. the only problem is message too big for
    // receiving peer
    let mut malicious_peer = RLCodec::<TestPrimaryRequest, TestPrimaryResponse>::new(1024 * 1024);

    //
    // test requests first
    //
    // sanity check
    let mut encoded = Vec::new();

    // this is 344 bytes uncompressed (max chunk size)
    let request = TestPrimaryRequest::Vote {
        header: Header::default(),
        parents: vec![Certificate::default()],
    };
    malicious_peer
        .write_request(&protocol, &mut encoded, request.clone())
        .await
        .expect("write legit and valid request");
    let decoded = honest_peer
        .read_request(&protocol, &mut encoded.as_ref())
        .await
        .expect("read valid request");
    assert_eq!(decoded, request);

    // now encode legit message that's too big for honest peer
    let mut encoded = Vec::new();
    // this is 344 bytes uncompressed
    let big_request = TestPrimaryRequest::Vote {
        header: Header::default(),
        parents: vec![Certificate::default(), Certificate::default()],
    };
    malicious_peer
        .write_request(&protocol, &mut encoded, big_request)
        .await
        .expect("write legit request");
    // prefix length should cause error
    let res = honest_peer.read_request(&protocol, &mut encoded.as_ref()).await;
    assert!(res.is_err());

    //
    // test the same for responses
    //
    // sanity check that block within bounds works
    let mut encoded = Vec::new();
    // 138 bytes uncompressed
    let response = TestPrimaryResponse::MissingCertificates(vec![Certificate::default()]);
    malicious_peer
        .write_response(&protocol, &mut encoded, response.clone().into())
        .await
        .expect("write legit and valid response");
    let decoded = honest_peer
        .read_response(&protocol, &mut encoded.as_ref())
        .await
        .expect("read valid response");
    assert_eq!(decoded.into_inner(), response);

    // now encode legit message that's too big for honest peer
    let mut encoded = Vec::new();
    // > 416 bytes uncompressed
    let big_response = TestPrimaryResponse::MissingCertificates(vec![
        Certificate::default(),
        Certificate::default(),
        Certificate::default(),
        Certificate::default(),
    ]);
    malicious_peer
        .write_response(&protocol, &mut encoded, big_response.into())
        .await
        .expect("write legit response");
    // prefix length should cause error
    let res = honest_peer.read_response(&protocol, &mut encoded.as_ref()).await;
    assert!(res.is_err())
}

#[tokio::test]
async fn test_malicious_prefix_deceives_peer_to_read_message_and_fails() {
    let max_chunk_size = 208; // 208 bytes max message size
    let mut honest_peer = RLCodec::<TestPrimaryRequest, TestPrimaryResponse>::new(max_chunk_size);
    let protocol = StreamProtocol::new("/rayls-test");
    // malicious peer writes legit messages that are too big
    // "legit" means correct prefix and valid data. the only problem is message too big
    let mut malicious_peer = RLCodec::<TestPrimaryRequest, TestPrimaryResponse>::new(1024 * 1024);

    //
    // test requests first
    //
    // encode valid message that's too big and change prefix to deceive peer into trying to read
    // content
    let mut encoded = Vec::new();
    // this is 344 bytes uncompressed
    // but only 74 bytes compressed (within max size)
    let big_request = TestPrimaryRequest::Vote {
        header: Header::default(),
        parents: vec![Certificate::default(), Certificate::default()],
    };
    malicious_peer
        .write_request(&protocol, &mut encoded, big_request)
        .await
        .expect("write legit request");
    // assert prefix is greater than peer's max chunk size
    let mut actual_prefix = [0; 4];
    actual_prefix.clone_from_slice(&encoded[0..4]);
    let honest_length = u32::from_le_bytes(actual_prefix) as usize;

    // sanity check
    assert!(honest_length > max_chunk_size);
    assert!(encoded.len() < max_chunk_size);

    // manipulate prefix to obfuscate actual message size is too big
    // this sets prefix to the honest peer's max message length,
    // which is considered valid and within message size bounds
    encoded[0..4].clone_from_slice(&100u32.to_le_bytes());

    // should cause an unexpected EOF
    let res = honest_peer.read_request(&protocol, &mut encoded.as_ref()).await;
    assert!(res.is_err());

    //
    // test responses first
    //
    // encode valid message that's too big and change prefix to deceive peer into trying to read
    // content
    let mut encoded = Vec::new();
    // this is 274 bytes uncompressed (more than max)
    // but only 62 bytes compressed (within max size)
    let big_response = TestPrimaryResponse::MissingCertificates(vec![
        Certificate::default(),
        Certificate::default(),
    ]);
    malicious_peer
        .write_response(&protocol, &mut encoded, big_response.into())
        .await
        .expect("write legit response");
    // assert prefix is greater than peer's max chunk size
    let mut actual_prefix = [0; 4];
    actual_prefix.clone_from_slice(&encoded[0..4]);
    let honest_length = u32::from_le_bytes(actual_prefix) as usize;

    // sanity check
    assert!(honest_length > max_chunk_size);
    assert!(encoded.len() < max_chunk_size);

    // manipulate prefix to obfuscate actual message size is too big
    // this sets prefix to the honest peer's max message length,
    // which is considered valid and within message size bounds
    encoded[0..4].clone_from_slice(&100u32.to_le_bytes());

    // should cause an unexpected EOF
    let res = honest_peer.read_response(&protocol, &mut encoded.as_ref()).await;
    assert!(res.is_err());
}

/// A request that sends only the 4-byte length prefix and then closes the stream must be
/// rejected as a protocol violation.
#[tokio::test]
async fn test_prefix_only_request_is_rejected() {
    let max_chunk_size = 2 * 1024 * 1024; // 2 MiB
    let mut codec = RLCodec::<TestPrimaryRequest, TestPrimaryResponse>::new(max_chunk_size);
    let protocol = StreamProtocol::new("/rayls-test");

    // A 4-byte prefix declaring the maximum size, with no body following.
    let mut prefix_only = vec![0u8; 4];
    prefix_only[..].copy_from_slice(&(max_chunk_size as u32).to_le_bytes());

    let error = codec
        .read_request(&protocol, &mut prefix_only.as_slice())
        .await
        .expect_err("prefix-only request should be rejected");
    assert_eq!(error.kind(), std::io::ErrorKind::UnexpectedEof);
}
