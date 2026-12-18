//! Configuration for network variables.

use crate::{ConfigFmt, ConfigTrait, RaylsDirs};
use libp2p::{kad::K_VALUE, request_response::ProtocolSupport, StreamProtocol};
use rayls_infrastructure_types::Round;
use serde::{Deserialize, Serialize};
use std::{num::NonZeroUsize, time::Duration};

/// topic to be sent with the transactions batch gossip
pub const GOSSIP_TOPIC_TXN: &str = "rayls-batch";

impl ConfigTrait for NetworkConfig {}

/// The container for all network configurations.
#[derive(Serialize, Deserialize, Debug, Default, Clone)]
pub struct NetworkConfig {
    /// The configurations for libp2p library.
    ///
    /// This holds parameters for configuring gossipsub and request/response.
    libp2p_config: LibP2pConfig,
    /// The configurations for incoming requests from peers missing certificates.
    sync_config: SyncConfig,
    /// The configurations for quic protocol.
    quic_config: QuicConfig,
    /// The configuration for managing peers.
    peer_config: PeerConfig,
    /// The hostname for the validator.
    hostname: String,
}

impl NetworkConfig {
    /// Return a reference to the [SyncConfig].
    pub fn sync_config(&self) -> &SyncConfig {
        &self.sync_config
    }

    /// Return a reference to the [LibP2pConfig].
    pub fn libp2p_config(&self) -> &LibP2pConfig {
        &self.libp2p_config
    }

    /// Return a mutable reference to the [LibP2pConfig].
    #[cfg(feature = "test-utils")]
    pub fn libp2p_config_mut(&mut self) -> &mut LibP2pConfig {
        &mut self.libp2p_config
    }

    /// Return a reference to the [QuicConfig].
    pub fn quic_config(&self) -> &QuicConfig {
        &self.quic_config
    }

    /// Return a mutable reference to the [QuicConfig].
    #[cfg(feature = "test-utils")]
    pub fn quic_config_mut(&mut self) -> &mut QuicConfig {
        &mut self.quic_config
    }

    /// Return a reference to the [PeerConfig].
    pub fn peer_config(&self) -> &PeerConfig {
        &self.peer_config
    }

    /// The human-readable identity for this node.
    pub fn hostname(&self) -> &str {
        &self.hostname
    }

    /// Return a mutable reference to the [PeerConfig].
    #[cfg(feature = "test-utils")]
    pub fn peer_config_mut(&mut self) -> &mut PeerConfig {
        &mut self.peer_config
    }

    /// Read a network config file.
    pub fn read_config<RLD: RaylsDirs>(rayls_datadir: &RLD) -> eyre::Result<Self> {
        let path = rayls_datadir.network_config_path();
        Self::load_from_path_or_default(path, ConfigFmt::YAML)
    }

    /// Write the current network config to file.
    pub fn write_config<RLD: RaylsDirs>(&self, rayls_datadir: &RLD) -> eyre::Result<()> {
        let path = rayls_datadir.network_config_path();
        Self::write_to_path(path, self, ConfigFmt::YAML)
    }
}

/// Configurations for libp2p library.
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct LibP2pConfig {
    /// The supported inbound/outbound protocols for request/response behavior.
    /// - ex) "/rayls-network/mainnet/0.0.1"
    #[serde(with = "protocol_vec")]
    pub supported_req_res_protocols: Vec<(StreamProtocol, ProtocolSupport)>,
    /// Maximum message size between request/response network messages in bytes.
    pub max_rpc_message_size: usize,
    /// Maximum message size for gossipped messages request/response network messages in bytes.
    ///
    /// The largest gossip message is the `ConsensusHeader`, which influenced the default max.
    ///
    /// Consensus headers are created based on subdag commits which can be several rounds deep.
    /// More benchmarking is needed, but this should be a safe number for a 4-member committee.
    /// - 6 round max between commits
    /// - 4 certificate max per round
    /// - ~300 bytes size per empty certificate
    /// - 5 batch digests max per certificate (32 bytes each)
    /// - (6 * 4)(300 + (5 * 32)) = 11,040
    pub max_gossip_message_size: usize,
    /// The maximum duration to keep an idle connection alive between peers.
    ///
    /// The strategy for Rayls is to rely on QUIC to send keep alive messages instead of adding
    /// another behaviour to the swarm.
    pub max_idle_connection_timeout: Duration,
    /// The maximum number of pending peer-exchance disconnect messages before this node
    /// immediately disconnects.
    ///
    /// When Self::target_num_peers is reached, this node disconnects gracefully from the connected
    /// peer and exchanges peer information to faciliate discovery. The current solution
    /// requires an async task to wait for an ack before timing out. This is a workaround until
    /// a custom RPC NetworkBehaviour is implemented. The ideal approach is to use a custom
    /// `ConnectionHandler` and support an event that disconnects as soon as the message is
    /// sent.
    ///
    /// This limit is set to prevent a node from spawning too many disconnect tasks.
    pub max_px_disconnects: usize,
    /// The maximum amount of time to wait for a peer's ack during a px_disconnect before forcing
    /// the disconnect.
    pub px_disconnect_timeout: Duration,
    /// The k-bucket size for kademlia.
    pub k_bucket_size: NonZeroUsize,
}

impl LibP2pConfig {
    /// Return topics for primary.
    pub fn primary_topic() -> String {
        String::from("rayls-consensus-primary")
    }

    /// Return topics for primary.
    pub fn consensus_output_topic() -> String {
        String::from("rayls-consensus-output")
    }

    /// Return topics for epoch votes.
    pub fn epoch_vote_topic() -> String {
        String::from("rayls-epoch-vote")
    }

    /// Return topics for worker.
    pub fn worker_batch_topic() -> String {
        String::from("rayls-consensus-worker")
    }

    /// Return topics for worker.
    pub fn worker_txn_topic() -> String {
        String::from(GOSSIP_TOPIC_TXN)
    }

    /// Protocol for identify behavior.
    pub fn identify_protocol(&self) -> &'static str {
        Self::protocol()
    }

    /// Return the protocol string.
    pub fn protocol() -> &'static str {
        "/rayls-network/0.0.0"
    }
}

impl Default for LibP2pConfig {
    fn default() -> Self {
        Self {
            supported_req_res_protocols: vec![(
                StreamProtocol::new(Self::protocol()),
                ProtocolSupport::Full,
            )],
            max_rpc_message_size: 2 * 1024 * 1024, // 2 MiB
            max_gossip_message_size: 12_000,       // 12kb
            max_idle_connection_timeout: Duration::from_secs(65), // same as quic handshake
            max_px_disconnects: 10,
            px_disconnect_timeout: Duration::from_secs(3),
            k_bucket_size: K_VALUE,
        }
    }
}

/// Configuration for state syncing operations.
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct SyncConfig {
    /// Maximum number of rounds that can be skipped for a single authority when requesting missing
    /// certificates.
    pub max_skip_rounds_for_missing_certs: usize,
    /// Maximum time to spend collecting certificates from the local storage.
    pub max_db_read_time_for_fetching_certificates: Duration,
    /// Controls how far ahead of the local node's progress external certificates are allowed to
    /// be. When a certificate arrives from another node, its round number is compared against
    /// the highest round that this node has processed locally. If the difference exceeds this
    /// limit, the certificate is rejected to prevent memory exhaustion from storing too many
    /// future certificates.
    ///
    /// For example, if the local node has processed up to round 1000 and this limit is set to 500,
    /// certificates from round 1501 or higher will be rejected. This creates a sliding window of
    /// acceptable rounds that moves forward as the node processes more certificates.
    ///
    /// Memory Impact:
    /// The memory footprint scales with the number of validators (N), this limit (L), and the
    /// certificate size (S). The approximate maximum memory usage is: N * L * S.
    /// With typical values:
    ///   - 100 validators
    ///   - 1000 round limit
    ///   - 3.3KB per certificate
    ///
    /// The maximum memory usage would be: 100 * 1000 * 3.3KB = 330MB
    pub max_diff_between_external_cert_round_and_highest_local_round: u32,
    /// Maximum duration for a round to update before the GC requests certificates from peers.
    ///
    /// On the happy path, this duration should never be reached. It is a safety measure for the
    /// node to try and recover after enough parents weren't received for a round within time.
    #[serde(alias = "max_consenus_round_timeout")]
    pub max_consensus_round_timeout: Duration,
    /// The maximum number of rounds that a proposed header can be behind the node's local round.
    pub max_proposed_header_age_limit: Round,
    /// The tolerable amount of time to wait if a header is proposed before the current time.
    ///
    /// This accounts for small drifts in time keeping between nodes. The timestamp for headers is
    /// currently measured in secs.
    pub max_header_time_drift_tolerance: u64,
    /// The maximum number of missing certificates a CVV peer can request within GC window.
    ///
    /// NOTE: this DOES NOT affect nodes that are syncing full state.
    pub max_num_missing_certs_within_gc_round: usize,
    /// The periodic interval between rounds to directly verify certificates when verifying bulk
    /// sync transfers.
    ///
    /// This value is used by `CertificateValidator::requires_direct_verification`
    pub certificate_verification_round_interval: Round,
    /// The number of certificates to verify within each partitioned chunk.
    ///
    /// This value is used by `CertificateValidator::requires_direct_verification`
    pub certificate_verification_chunk_size: usize,
    /// Missing-certificate jobs a node runs at once for one committee member.
    /// Older config files lack it, so it falls back to the default.
    #[serde(default = "SyncConfig::default_max_missing_cert_jobs_per_peer")]
    pub max_missing_cert_jobs_per_peer: NonZeroUsize,
    /// Missing-certificate jobs a node runs at once, in total, for all peers outside
    /// the current and previous committees. At 1, a single such peer can take them all.
    #[serde(default = "SyncConfig::default_max_missing_cert_jobs_others")]
    pub max_missing_cert_jobs_others: NonZeroUsize,
    /// Missing-certificate responses a node holds at once for one committee member, from the
    /// request's admission until the answer is written. A member that does not read its answers
    /// holds at most this many in memory. Older config files lack it, so it falls back to the
    /// default.
    #[serde(default = "SyncConfig::default_max_missing_cert_responses_per_peer")]
    pub max_missing_cert_responses_per_peer: NonZeroUsize,
    /// Missing-certificate responses a node holds at once, in total, for all peers outside the
    /// current and previous committees, at one per peer. Above the number of such peers usually
    /// connected at once, so peers that do not read do not fill it in the usual case; a full
    /// pool only delays outside peers, never the committee. Older config files lack it, so it
    /// falls back to the default.
    #[serde(default = "SyncConfig::default_max_missing_cert_responses_others")]
    pub max_missing_cert_responses_others: NonZeroUsize,
    /// Reported batches a worker validates at once for one committee member.
    /// Older config files lack it, so it falls back to the default.
    #[serde(default = "SyncConfig::default_max_report_batch_jobs_per_peer")]
    pub max_report_batch_jobs_per_peer: NonZeroUsize,
    /// Reported batches a worker validates at once, in total, for all peers outside the current
    /// and previous committees. Older config files lack it, so it falls back to the default.
    #[serde(default = "SyncConfig::default_max_report_batch_jobs_others")]
    pub max_report_batch_jobs_others: NonZeroUsize,
}

impl SyncConfig {
    /// One answer being written while the next request is served.
    fn default_max_missing_cert_responses_per_peer() -> NonZeroUsize {
        NonZeroUsize::new(2).expect("2 is not zero")
    }

    /// More than the 39 peers the inbound gate admits by default, so outside peers usually
    /// cannot fill it; peers this node dials itself can add a few more.
    fn default_max_missing_cert_responses_others() -> NonZeroUsize {
        NonZeroUsize::new(64).expect("64 is not zero")
    }

    /// One live lookup per member, plus one it gave up on that is still running.
    fn default_max_missing_cert_jobs_per_peer() -> NonZeroUsize {
        NonZeroUsize::new(2).expect("2 is not zero")
    }

    /// Room for a few validators catching up that a node does not see as members.
    fn default_max_missing_cert_jobs_others() -> NonZeroUsize {
        NonZeroUsize::new(4).expect("4 is not zero")
    }

    /// One live report per member, plus one it gave up on that is still validating. A receiver
    /// further behind answers `Busy` and fetches the batch before it votes on it.
    fn default_max_report_batch_jobs_per_peer() -> NonZeroUsize {
        NonZeroUsize::new(2).expect("2 is not zero")
    }

    /// Honest peers outside the committee never report batches, and their reports are refused.
    fn default_max_report_batch_jobs_others() -> NonZeroUsize {
        NonZeroUsize::new(1).expect("1 is not zero")
    }
}

impl Default for SyncConfig {
    fn default() -> Self {
        Self {
            max_skip_rounds_for_missing_certs: 1_000,
            max_db_read_time_for_fetching_certificates: Duration::from_secs(3),
            max_diff_between_external_cert_round_and_highest_local_round: 1_000,
            max_consensus_round_timeout: Duration::from_secs(30),
            max_proposed_header_age_limit: 3,
            max_header_time_drift_tolerance: 1,
            max_num_missing_certs_within_gc_round: 50,
            certificate_verification_round_interval: 50,
            certificate_verification_chunk_size: 50,
            max_missing_cert_jobs_per_peer: SyncConfig::default_max_missing_cert_jobs_per_peer(),
            max_missing_cert_jobs_others: SyncConfig::default_max_missing_cert_jobs_others(),
            max_missing_cert_responses_per_peer:
                SyncConfig::default_max_missing_cert_responses_per_peer(),
            max_missing_cert_responses_others:
                SyncConfig::default_max_missing_cert_responses_others(),
            max_report_batch_jobs_per_peer: SyncConfig::default_max_report_batch_jobs_per_peer(),
            max_report_batch_jobs_others: SyncConfig::default_max_report_batch_jobs_others(),
        }
    }
}

/// Configure the quic transport for libp2p.
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct QuicConfig {
    /// Timeout for the initial handshake when establishing a connection.
    /// The actual timeout is the minimum of this and the [`Config::max_idle_timeout`].
    pub handshake_timeout: Duration,
    /// Maximum duration of inactivity in ms to accept before timing out the connection.
    pub max_idle_timeout: u32,
    /// Period of inactivity before sending a keep-alive packet.
    /// Must be set lower than the idle_timeout of both
    /// peers to be effective.
    ///
    /// See [`quinn::TransportConfig::keep_alive_interval`] for more
    /// info.
    pub keep_alive_interval: Duration,
    /// Maximum number of incoming bidirectional streams that may be open
    /// concurrently by the remote peer.
    pub max_concurrent_stream_limit: u32,
    /// Max unacknowledged data in bytes that may be sent on a single stream.
    pub max_stream_data: u32,
    /// Max unacknowledged data in bytes that may be sent in total on all streams
    /// of a connection.
    pub max_connection_data: u32,
}

impl Default for QuicConfig {
    fn default() -> Self {
        Self {
            handshake_timeout: Duration::from_secs(65),
            max_idle_timeout: 30 * 1_000, // 30s
            keep_alive_interval: Duration::from_secs(5),
            max_concurrent_stream_limit: 10_000,
            // may need to increase these based on RTT
            //
            // maximum throughput = (buffer size / round-trip time)
            max_stream_data: 50 * 1024 * 1024,      // 50MiB
            max_connection_data: 100 * 1024 * 1024, // 100MiB
        }
    }
}

impl QuicConfig {
    /// Applies these limits to a libp2p QUIC transport config.
    ///
    /// The single source of the QuicConfig-to-transport field MAPPING; the values still come
    /// from the caller's instance. The test relay applies `QuicConfig::default()` and does not
    /// read a node's config file, so an operator tuning `quic_config` above the defaults must
    /// retune the relay too or it becomes the flow-control bottleneck for circuit traffic.
    pub fn apply(&self, mut config: libp2p::quic::Config) -> libp2p::quic::Config {
        config.handshake_timeout = self.handshake_timeout;
        config.max_idle_timeout = self.max_idle_timeout;
        config.keep_alive_interval = self.keep_alive_interval;
        config.max_concurrent_stream_limit = self.max_concurrent_stream_limit;
        config.max_stream_data = self.max_stream_data;
        config.max_connection_data = self.max_connection_data;
        config
    }
}

/// Configurations for network peers.
#[derive(Serialize, Deserialize, Debug, Clone, Copy)]
pub struct PeerConfig {
    /// The interval (secs) for updating peer status.
    pub heartbeat_interval: u64,
    /// The target number of connected peers.
    pub target_num_peers: usize,
    /// The timeout for dialing a peer.
    pub dial_timeout: Duration,
    /// A fraction of `Self::target_num_peers` that is allowed to connect to this node in excess of
    /// `PeerManager::target_num_peers`.
    ///
    /// NOTE: If `Self::target_num_peers` is 20 and peer_excess_factor = 0.1 this node allows 10%
    /// more peers, i.e 22.
    pub peer_excess_factor: f32,
    /// The fraction of extra peers beyond the Self::peer_excess_factor that this node is allowed
    /// to dial for requiring subnet peers.
    ///
    /// NOTE: If the target peer limit is 50, and the excess peer limit is 55, and this node
    /// already has 55 peers, this value provisions a few more slots for dialing priority peers
    /// for validator responsibilities.
    pub priority_peer_excess: f32,
    /// A fraction of `Self::target_num_peers` that are outbound-only connections.
    pub target_outbound_only_factor: f32,
    /// A fraction of `Self::target_num_peers` that sets a threshold before the node tries to
    /// discovery peers.
    ///
    /// NOTE: Self::min_outbound_only_factor must be < Self::target_outbound_only_factor.
    pub min_outbound_only_factor: f32,
    /// The minimum amount of time before peers are allowed to reconnect after this node
    /// disconnects due to too many peers.
    ///
    /// If peers try to connect before the reconnection timeout passes, the swarm denies the
    /// connection attempt. This essentially results in a temporary ban at the swarm level.
    pub excess_peers_reconnection_timeout: Duration,
    /// The maximum number of banned peers to maintain before pruning.
    pub max_banned_peers: usize,
    /// The maximum number of disconnected peers to maintain before pruning.
    pub max_disconnected_peers: usize,
    /// The config for scoring peers.
    pub score_config: ScoreConfig,
    /// Connections one validator or trusted peer may hold with this node at once.
    ///
    /// Counts connections in both directions, this node's own dials included; only an inbound
    /// connection over the share is refused.
    ///
    /// An honest peer holds one, two during a simultaneous dial or a reconnect; the rest is
    /// slack so an important peer is never refused. Older config files lack it, so it falls
    /// back to the default.
    #[serde(default = "PeerConfig::default_max_connections_per_important_peer")]
    pub max_connections_per_important_peer: NonZeroUsize,
    /// Connections any other peer may hold with this node at once.
    ///
    /// Counts connections in both directions, this node's own dials included; only an inbound
    /// connection over the share is refused.
    ///
    /// Each connection can hold up to the QUIC send window of answers the peer has not
    /// acknowledged, so this bounds what one peer can pin. Older config files lack it, so it
    /// falls back to the default.
    #[serde(default = "PeerConfig::default_max_connections_per_peer")]
    pub max_connections_per_peer: NonZeroUsize,
}

impl Default for PeerConfig {
    fn default() -> Self {
        // 50% more than kademlia target
        let target_num_peers = (K_VALUE.get() / 2) + K_VALUE.get();

        Self {
            heartbeat_interval: 30,
            target_num_peers,
            dial_timeout: Duration::from_secs(15),
            peer_excess_factor: 0.3,
            priority_peer_excess: 0.2,
            target_outbound_only_factor: 0.3,
            min_outbound_only_factor: 0.2,
            excess_peers_reconnection_timeout: Duration::from_secs(600),
            max_banned_peers: 100,
            max_disconnected_peers: 100,
            score_config: ScoreConfig::default(),
            max_connections_per_important_peer:
                PeerConfig::default_max_connections_per_important_peer(),
            max_connections_per_peer: PeerConfig::default_max_connections_per_peer(),
        }
    }
}

impl PeerConfig {
    /// Room for reconnect races and relay circuits, with slack.
    fn default_max_connections_per_important_peer() -> NonZeroUsize {
        NonZeroUsize::new(8).expect("8 is not zero")
    }

    /// A direct connection, a relay circuit and one reconnect race.
    fn default_max_connections_per_peer() -> NonZeroUsize {
        NonZeroUsize::new(3).expect("3 is not zero")
    }

    /// The maximum number of peers allowed to connect to this node.
    pub fn max_peers(&self) -> usize {
        (self.target_num_peers as f32 * (1.0 + self.peer_excess_factor)).ceil() as usize
    }

    /// The maximum number of peers allowed when dialing a priority peer.
    ///
    /// Priority peers are known validators that dialed this node or a peer that is explicitly
    /// dialed.
    pub fn max_priority_peers(&self) -> usize {
        (self.target_num_peers as f32 * (1.0 + self.peer_excess_factor + self.priority_peer_excess))
            .ceil() as usize
    }

    /// The max number of peers to maintain for potential discovery attempts.
    pub fn max_discovery_peers(&self) -> usize {
        self.target_num_peers * 2
    }

    /// The minimum number of outbound peers that we reach before we start another discovery query.
    pub fn min_outbound_only_peers(&self) -> usize {
        (self.target_num_peers as f32 * self.min_outbound_only_factor).ceil() as usize
    }

    /// The minimum number of outbound peers that we reach before we start another discovery query.
    pub fn target_outbound_peers(&self) -> usize {
        (self.target_num_peers as f32 * self.target_outbound_only_factor).ceil() as usize
    }

    /// The maximum number of peers that are connected or dialing before we refuse to do another
    /// discovery search for more outbound peers. We can use up to half the priority peer excess
    /// allocation.
    pub fn max_outbound_dialing_peers(&self) -> usize {
        (self.target_num_peers as f32
            * (1.0 + self.peer_excess_factor + self.priority_peer_excess / 2.0))
            .ceil() as usize
    }
}

/// Configuration for peer scoring parameters
#[derive(Serialize, Deserialize, Clone, Debug, Copy)]
pub struct ScoreConfig {
    /// The default score for new peers.
    pub default_score: f64,
    /// The threshold for a peer's score before they are banned, regardless of any other scoring
    /// parameters.
    pub min_application_score_before_ban: f64,
    /// The maximum score a peer can obtain.
    pub max_score: f64,
    /// The minimum score a peer can obtain.
    pub min_score: f64,
    /// The halflife of a peer's score in seconds.
    pub score_halflife: f64,
    /// The minimum amount of time (seconds) a peer is banned before their score begins to decay.
    pub banned_before_decay_secs: u64,
    /// Minimum score before a peer is disconnected.
    pub min_score_before_disconnect: f64,
    /// Minimum score before a peer is banned.
    pub min_score_before_ban: f64,
}

impl Default for ScoreConfig {
    fn default() -> Self {
        ScoreConfig {
            default_score: 0.0,
            min_application_score_before_ban: -60.0,
            max_score: 100.0,
            min_score: -100.0,
            score_halflife: 600.0,
            banned_before_decay_secs: 3600, // 1 hour
            min_score_before_disconnect: -20.0,
            min_score_before_ban: -50.0,
        }
    }
}

impl ScoreConfig {
    /// Returns the banned before decay duration
    pub fn banned_before_decay(&self) -> Duration {
        Duration::from_secs(self.banned_before_decay_secs)
    }

    /// Calculate the halflife decay constant, `-ln(2) / score_halflife`.
    ///
    /// Computed from `self` on every call: a process-wide cache would freeze the constant at the
    /// first configuration it ever saw and ignore every later one.
    pub fn halflife_decay(&self) -> f64 {
        -(2.0f64.ln()) / self.score_halflife
    }
}

// Serialize and deserialize for tuples of protocols
mod protocol_vec {
    use super::*;
    use serde::{de::Error, Deserialize, Deserializer, Serialize, Serializer};

    pub(crate) fn serialize<S>(
        protocols: &[(StreamProtocol, ProtocolSupport)],
        serializer: S,
    ) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        // Simply convert to a Vec of string tuples
        let string_tuples: Vec<(String, String)> = protocols
            .iter()
            .map(|(protocol, support)| {
                let support_str = match support {
                    ProtocolSupport::Inbound => "inbound".to_string(),
                    ProtocolSupport::Outbound => "outbound".to_string(),
                    ProtocolSupport::Full => "full".to_string(),
                };
                (protocol.as_ref().to_string(), support_str)
            })
            .collect();

        string_tuples.serialize(serializer)
    }

    pub(crate) fn deserialize<'de, D>(
        deserializer: D,
    ) -> Result<Vec<(StreamProtocol, ProtocolSupport)>, D::Error>
    where
        D: Deserializer<'de>,
    {
        let string_tuples: Vec<(String, String)> = Vec::deserialize(deserializer)?;

        string_tuples
            .into_iter()
            .map(|(protocol_str, support_str)| {
                // Convert the protocol string to StreamProtocol
                let protocol = StreamProtocol::try_from_owned(protocol_str).map_err(|_| {
                    D::Error::custom("Invalid protocol: must start with a forward slash")
                })?;

                // Convert the support string to ProtocolSupport
                let support = match support_str.as_str() {
                    "inbound" => ProtocolSupport::Inbound,
                    "outbound" => ProtocolSupport::Outbound,
                    "full" => ProtocolSupport::Full,
                    _ => {
                        return Err(D::Error::custom(format!(
                            "Invalid protocol support: {support_str}, expected inbound, outbound, or full"
                        )))
                    }
                };

                Ok((protocol, support))
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn network_config_without_missing_cert_job_limits_uses_the_defaults() {
        // Every node already has a network-config file written before these fields.
        let yaml = serde_yaml::to_string(&NetworkConfig::default()).expect("serializes");
        let old_file: String = yaml
            .lines()
            .filter(|line| !line.contains("max_missing_cert_jobs_"))
            .map(|line| format!("{line}\n"))
            .collect();
        assert_eq!(old_file.lines().count() + 2, yaml.lines().count(), "both fields removed");
        let config: NetworkConfig = serde_yaml::from_str(&old_file).expect("parses an old file");
        assert_eq!(config.sync_config().max_missing_cert_jobs_per_peer.get(), 2);
        assert_eq!(config.sync_config().max_missing_cert_jobs_others.get(), 4);
    }

    #[test]
    fn network_config_reads_missing_cert_job_limits_and_refuses_zero() {
        let yaml = serde_yaml::to_string(&NetworkConfig::default()).expect("serializes");
        let with = |field: &str, default: usize, value: usize| {
            let file = yaml.replace(&format!("{field}: {default}"), &format!("{field}: {value}"));
            assert_ne!(file, yaml, "{field} must be in the file");
            serde_yaml::from_str::<NetworkConfig>(&file)
        };
        let config = with("max_missing_cert_jobs_per_peer", 2, 3).expect("parses 3");
        assert_eq!(config.sync_config().max_missing_cert_jobs_per_peer.get(), 3);
        let config = with("max_missing_cert_jobs_others", 4, 6).expect("parses 6");
        assert_eq!(config.sync_config().max_missing_cert_jobs_others.get(), 6);
        assert!(with("max_missing_cert_jobs_per_peer", 2, 0).is_err(), "0 must be refused");
        assert!(with("max_missing_cert_jobs_others", 4, 0).is_err(), "0 must be refused");
    }

    #[test]
    fn network_config_without_report_batch_job_limits_uses_the_defaults() {
        // Every node already has a network-config file written before these fields.
        let yaml = serde_yaml::to_string(&NetworkConfig::default()).expect("serializes");
        let old_file: String = yaml
            .lines()
            .filter(|line| !line.contains("max_report_batch_jobs_"))
            .map(|line| format!("{line}\n"))
            .collect();
        assert_eq!(old_file.lines().count() + 2, yaml.lines().count(), "both fields removed");
        let config: NetworkConfig = serde_yaml::from_str(&old_file).expect("parses an old file");
        assert_eq!(config.sync_config().max_report_batch_jobs_per_peer.get(), 2);
        assert_eq!(config.sync_config().max_report_batch_jobs_others.get(), 1);
    }

    #[test]
    fn network_config_reads_report_batch_job_limits_and_refuses_zero() {
        let yaml = serde_yaml::to_string(&NetworkConfig::default()).expect("serializes");
        let with = |field: &str, default: usize, value: usize| {
            let file =
                yaml.replace(&format!("{field}: {default}\n"), &format!("{field}: {value}\n"));
            assert_ne!(file, yaml, "{field} must be in the file");
            serde_yaml::from_str::<NetworkConfig>(&file)
        };
        let config = with("max_report_batch_jobs_per_peer", 2, 3).expect("parses 3");
        assert_eq!(config.sync_config().max_report_batch_jobs_per_peer.get(), 3);
        let config = with("max_report_batch_jobs_others", 1, 2).expect("parses 2");
        assert_eq!(config.sync_config().max_report_batch_jobs_others.get(), 2);
        assert!(with("max_report_batch_jobs_per_peer", 2, 0).is_err(), "0 must be refused");
        assert!(with("max_report_batch_jobs_others", 1, 0).is_err(), "0 must be refused");
    }

    #[test]
    fn network_config_without_response_and_connection_limits_uses_the_defaults() {
        // Every node already has a network-config file written before these fields.
        let fields = [
            "max_missing_cert_responses_per_peer",
            "max_missing_cert_responses_others",
            "max_connections_per_important_peer",
            "max_connections_per_peer",
        ];
        let yaml = serde_yaml::to_string(&NetworkConfig::default()).expect("serializes");
        let old_file: String = yaml
            .lines()
            .filter(|line| !fields.iter().any(|field| line.contains(&format!("{field}:"))))
            .map(|line| format!("{line}\n"))
            .collect();
        assert_eq!(old_file.lines().count() + 4, yaml.lines().count(), "all fields removed");
        let config: NetworkConfig = serde_yaml::from_str(&old_file).expect("parses an old file");
        assert_eq!(config.sync_config().max_missing_cert_responses_per_peer.get(), 2);
        assert_eq!(config.sync_config().max_missing_cert_responses_others.get(), 64);
        assert_eq!(config.peer_config().max_connections_per_important_peer.get(), 8);
        assert_eq!(config.peer_config().max_connections_per_peer.get(), 3);
    }

    #[test]
    fn network_config_reads_response_and_connection_limits_and_refuses_zero() {
        let yaml = serde_yaml::to_string(&NetworkConfig::default()).expect("serializes");
        let with = |field: &str, default: usize, value: usize| {
            let file =
                yaml.replace(&format!("{field}: {default}\n"), &format!("{field}: {value}\n"));
            assert_ne!(file, yaml, "{field} must be in the file");
            serde_yaml::from_str::<NetworkConfig>(&file)
        };
        let config = with("max_missing_cert_responses_per_peer", 2, 3).expect("parses 3");
        assert_eq!(config.sync_config().max_missing_cert_responses_per_peer.get(), 3);
        let config = with("max_missing_cert_responses_others", 64, 80).expect("parses 80");
        assert_eq!(config.sync_config().max_missing_cert_responses_others.get(), 80);
        let config = with("max_connections_per_important_peer", 8, 10).expect("parses 10");
        assert_eq!(config.peer_config().max_connections_per_important_peer.get(), 10);
        let config = with("max_connections_per_peer", 3, 2).expect("parses 2");
        assert_eq!(config.peer_config().max_connections_per_peer.get(), 2);
        for (field, default) in [
            ("max_missing_cert_responses_per_peer", 2),
            ("max_missing_cert_responses_others", 64),
            ("max_connections_per_important_peer", 8),
            ("max_connections_per_peer", 3),
        ] {
            assert!(with(field, default, 0).is_err(), "{field}: 0 must be refused");
        }
    }
}
