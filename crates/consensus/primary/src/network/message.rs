//! Messages exchanged between primaries.

use crate::error::{PrimaryNetworkError, PrimaryNetworkResult};
use rayls_consensus_network::{
    admission::{AdmissionClass, ClassValues},
    types::IntoRpcError,
    PeerExchangeMap, RLMessage,
};
use rayls_infrastructure_config::SyncConfig;
use rayls_infrastructure_types::{
    error::HeaderError,
    serde::{deserialize_normalized_bounded, roaring_header, MAX_SIGNER_COUNT},
    AuthorityIdentifier, BlockHash, BlsPublicKey, BlsSignature, Certificate, CertificateDigest,
    CertifiedHead, CertifiedTip, ConsensusHeader, Epoch, EpochCertificate, EpochRecord, EpochVote,
    Header, Round, Vote,
};
use roaring::RoaringBitmap;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

/// Info that is published (via gossip) by validators once they reach consensus.
#[derive(Copy, Clone, Debug, PartialEq, Serialize, Deserialize, Default)]
pub struct ConsensusResult {
    // epoch for this result (i.e. the current epoch)
    pub epoch: Epoch,
    // reound for epoch that consensus was reached on
    pub round: Round,
    /// the consensus header block number
    pub number: u64,
    /// hash of the consensus header that was reached
    pub hash: BlockHash,
    /// the validator that produced this result
    pub validator: BlsPublicKey,
    /// the signature of the validator publishing this record
    /// see digest() below, this is a signature over the has of the epoch, round, number and hash
    /// fields
    pub signature: BlsSignature,
}

impl ConsensusResult {
    /// Return the digest of the data fields (epoch, round, number and hash).
    /// This will be the same for all validadors and is what signature signs
    /// (verifying all the data fields not just the hash).
    pub fn digest(&self) -> BlockHash {
        Self::digest_data(self.epoch, self.round, self.number, self.hash)
    }

    /// Return the digest of the data fields (epoch, round, number and hash).
    /// Used for generating the signature of the raw data.
    /// This will be the same for all validadors and is what signature signs
    /// (verifying all the data fields not just the hash).
    pub fn digest_data(epoch: Epoch, round: Round, number: u64, hash: BlockHash) -> BlockHash {
        CertifiedTip::digest_data(epoch, round, number, hash)
    }
}

/// Primary messages on the gossip network.
#[derive(Debug, PartialEq, Serialize, Deserialize)]
pub(super) enum PrimaryGossip {
    /// A new certificate broadcast from peer.
    ///
    /// Certificates are small and okay to gossip uncompressed:
    /// - 3 signatures ~= 0.3kb
    /// - 99 signatures ~= 3.5kb
    ///
    /// NOTE: `snappy` is slightly larger than uncompressed.
    Certificate(Box<Certificate>),
    /// Consensus output reached- publish the consensus chain height and new block hash.
    Consensus(Box<ConsensusResult>),
    /// Signed hash sent out by committee memebers at epoch start.
    EpochVote(Box<EpochVote>),
}

/// The classes the primary network admits, with their values from `sync_config`.
///
/// Handed to the primary swarm when it is built, so the limits follow the node's network
/// config file. A new class adds its entry here and the requests it covers in
/// `PrimaryRequest::admission_class` below.
pub fn admission_classes(sync_config: &SyncConfig) -> Vec<(AdmissionClass, ClassValues)> {
    vec![
        (
            AdmissionClass::MissingCertificates,
            ClassValues {
                jobs_per_peer: sync_config.max_missing_cert_jobs_per_peer,
                jobs_others: sync_config.max_missing_cert_jobs_others,
            },
        ),
        (
            AdmissionClass::MissingCertificateResponses,
            ClassValues {
                jobs_per_peer: sync_config.max_missing_cert_responses_per_peer,
                jobs_others: sync_config.max_missing_cert_responses_others,
            },
        ),
    ]
}

// impl RLMessage trait for types
impl RLMessage for PrimaryRequest {
    fn peer_exchange_msg(&self) -> Option<PeerExchangeMap> {
        match self {
            Self::PeerExchange { peers } => Some(peers.clone()),
            _ => None,
        }
    }

    fn admission_class(&self) -> Option<AdmissionClass> {
        match self {
            Self::MissingCertificates { .. } | Self::MissingCertificatesInEpoch { .. } => {
                Some(AdmissionClass::MissingCertificates)
            }
            _ => None,
        }
    }

    fn response_admission_class(&self) -> Option<AdmissionClass> {
        match self {
            Self::MissingCertificates { .. } | Self::MissingCertificatesInEpoch { .. } => {
                Some(AdmissionClass::MissingCertificateResponses)
            }
            _ => None,
        }
    }
}
impl RLMessage for PrimaryResponse {
    fn peer_exchange_msg(&self) -> Option<PeerExchangeMap> {
        None
    }

    fn busy() -> Option<Self> {
        Some(Self::Busy)
    }
}

/// Requests from Primary.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum PrimaryRequest {
    /// Primary request for vote on new header.
    Vote {
        /// This primary's header for the round.
        header: Arc<Header>,
        /// Parent certificates provided by the requesting peer in case the primary's peer is
        /// missing them. The peer requires parent certs in order to vote.
        ///
        /// Decoding refuses a list longer than [`MAX_VOTE_PARENTS`].
        #[serde(deserialize_with = "deserialize_vote_parents")]
        parents: Vec<Certificate>,
    },
    /// Request for missing certificates.
    MissingCertificates {
        /// Inner type with specific helper methods for requesting missing certificates.
        inner: MissingCertificatesRequest,
    },
    /// Request a consensus chain header with consensus output.
    ///
    /// If both number and hash are set they should match (no need to set them both).
    /// If neither number or hash are set then will return the latest consensus chain header.
    ConsensusHeader {
        /// Block number requesting if not None.
        number: Option<u64>,
        /// Block hash requesting if not None.
        hash: Option<BlockHash>,
    },
    /// Exchange peer information.
    ///
    /// This "request" is sent to peers when this node disconnects
    /// due to excess peers. The peer exchange is intended to support
    /// discovery.
    PeerExchange { peers: PeerExchangeMap },
    /// Request an ['EpochRecord'] with ['EpochCertificate'].
    ///
    /// If both number and hash are set they should match (no need to set them both).
    /// If neither number or hash are set then will return the latest epoch record the node has
    /// available.
    EpochRecord {
        /// Block number requesting if not None.
        epoch: Option<Epoch>,
        /// Block hash requesting if not None.
        hash: Option<BlockHash>,
    },
    /// [`PrimaryRequest::MissingCertificates`] with the epoch the rounds refer to. A peer that
    /// has already closed that epoch serves it from the tail it kept, so a validator still
    /// finishing the epoch can fetch what the transition clear removed.
    ///
    /// Appended after every older variant so the BCS variant indexes of the others are
    /// unchanged: a node that does not know this variant still decodes all of them. Sent only
    /// once the `CertificateFetchEpochV2` fork is active; accepted regardless.
    MissingCertificatesInEpoch {
        /// The request.
        inner: MissingCertificatesRequest,
        /// The epoch the request's rounds belong to.
        epoch: Epoch,
    },
    /// Request the peer's certified head: the newest consensus header it saw f+1 committee members
    /// sign, or the last header of the newest epoch it holds a certified record for. Appended
    /// after every older variant for the same reason as
    /// [`PrimaryRequest::MissingCertificatesInEpoch`]. Sent only once the `CertifiedTipV1`
    /// fork is active; served regardless.
    CertifiedHead,
}

/// Most parent certificates a decoded vote request may carry.
///
/// A vote's parents are at most one certificate per committee member, and
/// [`MAX_SIGNER_COUNT`] is the committee-size policy bound, so no honest request carries more.
/// The handler still checks the exact committee size. This bound runs while the request is
/// decoded, before the sender is known, so a crafted list is refused before it is allocated in
/// full (issue #456).
pub(crate) const MAX_VOTE_PARENTS: usize = MAX_SIGNER_COUNT as usize;

/// Most parents [`deserialize_vote_parents`] allocates for before it has read them.
///
/// Covers an honest vote of a committee up to this size without regrowth; a larger one grows
/// the list as its certificates arrive.
const VOTE_PARENTS_PREALLOC: usize = 32;

/// Decode [`PrimaryRequest::Vote`] parents, refusing a list longer than [`MAX_VOTE_PARENTS`].
///
/// The wire format is a plain list. A declared length over the bound is refused before any
/// certificate is decoded. The declared length is otherwise not trusted: the up-front
/// allocation is capped at [`VOTE_PARENTS_PREALLOC`], so a request of a few bytes cannot
/// reserve the full bound, and a list that holds more than it declared is refused at the first
/// certificate past the bound.
fn deserialize_vote_parents<'de, D>(deserializer: D) -> Result<Vec<Certificate>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    struct ParentsVisitor;

    impl<'de> serde::de::Visitor<'de> for ParentsVisitor {
        type Value = Vec<Certificate>;

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "at most {MAX_VOTE_PARENTS} parent certificates")
        }

        fn visit_seq<A: serde::de::SeqAccess<'de>>(
            self,
            mut seq: A,
        ) -> Result<Self::Value, A::Error> {
            let too_many = || {
                serde::de::Error::custom(format!(
                    "vote request carries more than {MAX_VOTE_PARENTS} parents"
                ))
            };
            let declared = seq.size_hint().unwrap_or(0);
            if declared > MAX_VOTE_PARENTS {
                return Err(too_many());
            }
            let mut parents = Vec::with_capacity(declared.min(VOTE_PARENTS_PREALLOC));
            while let Some(parent) = seq.next_element()? {
                if parents.len() == MAX_VOTE_PARENTS {
                    return Err(too_many());
                }
                parents.push(parent);
            }
            Ok(parents)
        }
    }

    deserializer.deserialize_seq(ParentsVisitor)
}

// unit test for this struct in primary::src::tests::network_tests::test_missing_certs_request
/// Used by the primary to fetch certificates from other primaries.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MissingCertificatesRequest {
    /// The request is for certificates AFTER this round (non-inclusive). The boundary indicates
    /// the difference between the requestor's GC round and is the last round for which this peer
    /// has sufficient certificates.
    pub exclusive_lower_bound: Round,
    /// Rounds that should be skipped while processing this request (by authority). The rounds are
    /// serialized as [RoaringBitmap]s.
    pub skip_rounds: SkipRoundList,
    /// The maximum size of the uncompressed response message (in bytes). The caller shares this so
    /// the response doesn't get rejected by the request_response codec.
    pub max_response_size: usize,
    /// Optional exclusive upper bound for the requested round range. When set, only certificates
    /// with round strictly less than this value will be returned. This allows fetching
    /// certificates in chunks. `None` means no upper bound (fetch from lower bound as far as
    /// possible).
    #[serde(default)]
    pub exclusive_upper_bound: Option<Round>,
}

/// Most skip-round entries a decoded request keeps.
///
/// The handler refuses any request that names more authorities than this.
/// So entries past this bound are never used, and decoding drops them.
pub(crate) const MAX_SKIP_ROUND_AUTHORITIES: usize = 1024;

/// The skip-round list of a missing-certificates request.
///
/// On the wire it is a plain list, so the message format does not change.
/// Decoding keeps at most 1,024 entries and counts the rest.
/// A long list then still reaches the handler, which refuses it with a clear error.
/// Encoding writes only the kept entries, so a shortened list does not encode back to the original.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SkipRoundList {
    /// The entries kept.
    entries: Vec<(AuthorityIdentifier, Vec<u8>)>,
    /// How many authorities the list named, including entries that were dropped.
    named: usize,
}

impl SkipRoundList {
    /// How many authorities the list named.
    pub fn named(&self) -> usize {
        self.named
    }

    /// How many entries the list kept.
    #[cfg(test)]
    pub(crate) fn kept(&self) -> usize {
        self.entries.len()
    }
}

impl FromIterator<(AuthorityIdentifier, Vec<u8>)> for SkipRoundList {
    fn from_iter<I: IntoIterator<Item = (AuthorityIdentifier, Vec<u8>)>>(iter: I) -> Self {
        let entries: Vec<_> = iter.into_iter().collect();
        Self { named: entries.len(), entries }
    }
}

impl Serialize for SkipRoundList {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.entries.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for SkipRoundList {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct SkipRoundVisitor;

        impl<'de> serde::de::Visitor<'de> for SkipRoundVisitor {
            type Value = SkipRoundList;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                write!(f, "a list of skip-round entries")
            }

            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> Result<Self::Value, A::Error> {
                // The declared length is not trusted, so it only sizes the kept entries.
                let declared = seq.size_hint().unwrap_or(0);
                let mut entries = Vec::with_capacity(declared.min(MAX_SKIP_ROUND_AUTHORITIES));
                let mut named = 0;
                // Each entry is decoded, so a list cannot declare more entries than it holds.
                while let Some(entry) = seq.next_element()? {
                    named += 1;
                    // An entry past the cap is still decoded, then dropped.
                    // bcs cannot skip one unread: it has no `deserialize_any` or `IgnoredAny`.
                    // The cost is bounded by the message size.
                    if entries.len() < MAX_SKIP_ROUND_AUTHORITIES {
                        entries.push(entry);
                    }
                }
                Ok(SkipRoundList { entries, named })
            }
        }

        deserializer.deserialize_seq(SkipRoundVisitor)
    }
}

/// Most containers a skip-round bitmap may declare.
///
/// Rounds count up from the request's lower bound, so honest bitmaps use one container.
/// A container can stand for 65,536 rounds in 14 bytes, so the count is checked before decoding.
pub(crate) const MAX_SKIP_ROUND_CONTAINERS: usize = 16;

/// Most bytes a skip bitmap may take when it holds at most `max_rounds` rounds.
///
/// An honest bitmap stores each round in two bytes, after a header and an entry per container.
/// Capping the length bounds the decoding work, whatever containers the bitmap declares.
fn max_skip_bitmap_len(max_rounds: usize) -> usize {
    // the cookie and the container count
    const HEADER: usize = 2 * size_of::<u32>();
    // a container's key, its count and its offset
    const PER_CONTAINER: usize = 2 * size_of::<u32>();
    HEADER + PER_CONTAINER * MAX_SKIP_ROUND_CONTAINERS + size_of::<u16>() * max_rounds
}

impl MissingCertificatesRequest {
    /// Deserialize the [RoaringBitmap] representing the difference between the requesting peer's
    /// lower boundary and their GC round.
    ///
    /// Each bitmap is checked for its container count and length before it is decoded, and for
    /// `max_rounds` before its rounds are collected, so a small bitmap cannot stand for billions
    /// of rounds.
    ///
    /// `keep` decides which origins are decoded. The caller passes committee membership, so a
    /// bitmap is never decoded for an origin this node does not serve, and a repeated origin is
    /// decoded once: the filtering and the dedup both happen before any bitmap is decoded.
    pub(crate) fn get_bounds(
        &self,
        max_rounds: usize,
        keep: impl Fn(&AuthorityIdentifier) -> bool,
    ) -> PrimaryNetworkResult<(Round, BTreeMap<AuthorityIdentifier, BTreeSet<Round>>)> {
        let mut skip_rounds: BTreeMap<AuthorityIdentifier, BTreeSet<Round>> = BTreeMap::new();
        for (k, serialized) in &self.skip_rounds.entries {
            // Skip before decoding: an origin this node does not serve, or one already decoded.
            // A crafted list of unwanted or repeated ids then costs no bitmap decode.
            if !keep(k) || skip_rounds.contains_key(k) {
                continue;
            }
            // The portable header is parsed by the same helper the signer-bitmap bound uses, so
            // both bounds track the roaring format in one place.
            let (containers, _) = roaring_header(serialized).ok_or_else(|| {
                std::io::Error::new(std::io::ErrorKind::InvalidData, "unknown skip bitmap")
            })?;
            if containers as usize > MAX_SKIP_ROUND_CONTAINERS {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "skip bitmap declares too many containers",
                )
                .into());
            }
            if serialized.len() > max_skip_bitmap_len(max_rounds) {
                return Err(PrimaryNetworkError::InvalidRequest("Skip bitmap is too long".into()));
            }
            // A crafted bitmap can stand for many more rounds than it has bytes.
            // The count is checked before the bitmap is expanded.
            let Some(bitmap) = deserialize_normalized_bounded(&serialized[..], max_rounds as u64)?
            else {
                return Err(PrimaryNetworkError::InvalidRequest(
                    "Request for rounds out of bounds".into(),
                ));
            };
            // Both operands are peer-supplied. A plain `+` overflows `Round` on a crafted request
            // and, with `overflow-checks = true` and `panic = "abort"` in release, takes the node
            // down. Reject instead; the io error maps to a penalty.
            let rounds = bitmap
                .into_iter()
                .map(|r| {
                    self.exclusive_lower_bound.checked_add(r as Round).ok_or_else(|| {
                        std::io::Error::new(
                            std::io::ErrorKind::InvalidData,
                            "skip round overflows the round range",
                        )
                    })
                })
                .collect::<std::io::Result<BTreeSet<Round>>>()?;
            skip_rounds.insert(k.clone(), rounds);
        }
        Ok((self.exclusive_lower_bound, skip_rounds))
    }

    /// Set the bounds for requesting missing certificates based on the current GC round.
    ///
    /// This method specifies which rounds should be skipped because they are already in storage.
    pub(crate) fn set_bounds(
        mut self,
        gc_round: Round,
        skip_rounds: BTreeMap<AuthorityIdentifier, BTreeSet<Round>>,
    ) -> PrimaryNetworkResult<Self> {
        self.exclusive_lower_bound = gc_round;
        self.skip_rounds = skip_rounds
            .into_iter()
            .map(|(k, rounds)| {
                let mut serialized = Vec::new();
                rounds
                    .into_iter()
                    .map(|v| {
                        v.checked_sub(gc_round).unwrap_or_else(|| {
                            // A skip round below the exclusive lower bound means the chunk's
                            // lower bound was computed above one of its own skip rounds (see
                            // `chunk_skip_rounds`). Encoding the delta would underflow `Round`
                            // and panic; clamp to 0 (the server treats it as the inert lower
                            // bound, so the cert is simply re-fetched) and log loudly so this
                            // is greppable instead of a bare "subtract with overflow" panic.
                            tracing::error!(
                                target: "primary::network::message",
                                authority = %k,
                                skip_round = v,
                                exclusive_lower_bound = gc_round,
                                "set_bounds: skip round is below the exclusive lower bound; \
                                 clamping delta to 0 (chunk lower bound exceeds a skip round)"
                            );
                            0
                        })
                    })
                    .collect::<RoaringBitmap>()
                    .serialize_into(&mut serialized)?;

                Ok((k, serialized))
            })
            .collect::<PrimaryNetworkResult<SkipRoundList>>()?;

        Ok(self)
    }

    /// Specify the maximum number of expected certificates in the peer's response.
    pub fn set_max_response_size(mut self, max_size: usize) -> Self {
        self.max_response_size = max_size;
        self
    }

    /// Set an exclusive upper bound for the requested round range.
    pub fn set_exclusive_upper_bound(mut self, exclusive_upper_bound: Round) -> Self {
        self.exclusive_upper_bound = Some(exclusive_upper_bound);
        self
    }
}

impl From<PeerExchangeMap> for PrimaryRequest {
    fn from(value: PeerExchangeMap) -> Self {
        Self::PeerExchange { peers: value }
    }
}

//
//
//=== Response types
//
//

/// Response to primary requests.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum PrimaryResponse {
    /// The peer's vote if the peer considered the proposed header valid.
    Vote(Vote),
    /// The requested certificates requested by a peer.
    RequestedCertificates(Vec<Certificate>),
    /// Missing certificates in order to vote.
    ///
    /// If the peer was unable to verify parents for a proposed header, they respond requesting
    /// the missing certificate by digest.
    MissingParents(Vec<CertificateDigest>),
    /// The requested consensus header.
    ConsensusHeader(Arc<ConsensusHeader>),
    /// The requested epoch record and certificate.
    EpochRecord { record: EpochRecord, certificate: EpochCertificate },
    /// Exchange peer information.
    PeerExchange { peers: PeerExchangeMap },
    /// RPC error while handling request.
    ///
    /// This is an application-layer error response.
    Error(PrimaryRPCError),
    /// RPC error while handling request.
    ///
    /// This is an application-layer error response.
    /// This error is likely to succeed in the future and can be retried.
    RecoverableError(PrimaryRPCError),
    /// The proposed header is too old for the responding peer.
    TooOld {
        /// The round of the header that was rejected.
        header_round: Round,
        /// The responding peer's limit round (below which headers are rejected).
        limit_round: Round,
    },
    /// The proposed header belongs to a different epoch than the responding peer.
    EpochMismatch {
        /// The epoch the responding peer expected.
        expected: Epoch,
        /// The epoch of the proposed header.
        received: Epoch,
    },
    /// Too many jobs are running, so ask another peer and retry later.
    /// Appended, so the older variants keep their BCS indexes.
    Busy,
    /// The responding peer's certified head, `None` while it has none.
    CertifiedHead(Option<CertifiedHead>),
}

impl PrimaryResponse {
    /// Helper method if the response is an error.
    pub fn is_err(&self) -> bool {
        matches!(
            self,
            PrimaryResponse::Error(_)
                | PrimaryResponse::TooOld { .. }
                | PrimaryResponse::EpochMismatch { .. }
                | PrimaryResponse::Busy
        )
    }

    pub(crate) fn into_error_ref(error: &PrimaryNetworkError) -> Self {
        match error {
            PrimaryNetworkError::InvalidHeader(HeaderError::TooOld {
                header_round,
                max_round,
                ..
            }) => Self::TooOld { header_round: *header_round, limit_round: *max_round },
            PrimaryNetworkError::InvalidHeader(HeaderError::InvalidEpoch { ours, theirs })
                if *theirs == ours + 1 =>
            {
                // This is a common race condition on epoch restart so report as recoverable.
                Self::RecoverableError(PrimaryRPCError(error.to_string()))
            }
            PrimaryNetworkError::InvalidHeader(HeaderError::InvalidEpoch { ours, theirs }) => {
                Self::EpochMismatch { expected: *ours, received: *theirs }
            }
            PrimaryNetworkError::InvalidHeader(_)
            | PrimaryNetworkError::Decode(_)
            | PrimaryNetworkError::Certificate(_)
            | PrimaryNetworkError::StdIo(_)
            | PrimaryNetworkError::Storage(_)
            | PrimaryNetworkError::InvalidRequest(_)
            | PrimaryNetworkError::Internal(_)
            | PrimaryNetworkError::PeerNotInCommittee(_)
            | PrimaryNetworkError::UnavailableEpoch(_)
            | PrimaryNetworkError::UnavailableEpochDigest(_)
            | PrimaryNetworkError::InvalidTopic
            | PrimaryNetworkError::GossipAuthorMismatch { .. }
            | PrimaryNetworkError::UnknownConsensusHeaderNumber(_)
            | PrimaryNetworkError::UnknownConsensusHeaderDigest(_)
            | PrimaryNetworkError::UnknownConsensusHeaderCert(_)
            | PrimaryNetworkError::InvalidEpochRequest
            | PrimaryNetworkError::TooManyAuthorities(..) => {
                Self::Error(PrimaryRPCError(error.to_string()))
            }
        }
    }
}

impl IntoRpcError<PrimaryNetworkError> for PrimaryResponse {
    fn into_error(error: PrimaryNetworkError) -> Self {
        Self::into_error_ref(&error)
    }
}

impl From<PrimaryRPCError> for PrimaryResponse {
    fn from(value: PrimaryRPCError) -> Self {
        Self::Error(value)
    }
}

/// Application-specific error type while handling Primary request.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct PrimaryRPCError(pub String);

impl From<PeerExchangeMap> for PrimaryResponse {
    fn from(value: PeerExchangeMap) -> Self {
        Self::PeerExchange { peers: value }
    }
}
