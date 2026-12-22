//! Back-off for peers whose dials keep failing, and the point at which such a peer leaves the kad
//! routing table.
//!
//! A peer gets into the kad routing table when it connects, with the address of that connection.
//! The table keeps a peer's last address even after every dial to it failed: kad only drops an
//! entry when a full bucket needs the slot, and a small network never fills a bucket. Kad's
//! periodic bootstrap and its lookups then dial a peer that left the network for as long as this
//! node runs. If a different node later listens on the same address, the dial reaches it and fails
//! with a wrong peer id, which kad does not count against the address at all.
//!
//! [`DialBackoff`] bounds that. Each dial that found nobody starts a back-off that doubles with
//! every consecutive failure, up to [`DIAL_BACKOFF_MAX`]. While it runs, dials to the peer are
//! refused before anything is sent. After [`ROUTING_REMOVAL_FAILURES`] consecutive failures the
//! peer is removed from the kad routing table. An established connection, in either direction,
//! clears the peer's state, and the connection puts it back into the table.
//!
//! A dial that reached another peer is not tracked here. The handshake proves only that the
//! address it was made to does not lead to the peer, and that address may not even be one the
//! peer gave: kad also dials addresses other nodes named for it in their answers. So such a dial
//! removes that one address from the kad routing table and counts nothing against the peer (see
//! [`FailedDial::WrongPeer`]).
//!
//! Which peers are exempt is decided by the peer manager, not here.

use libp2p::PeerId;
use std::{
    collections::HashMap,
    time::{Duration, Instant},
};

#[cfg(test)]
#[path = "../tests/dial_backoff.rs"]
mod dial_backoff_tests;

/// Back-off after the first failed dial. Doubles with each consecutive failure.
pub(crate) const DIAL_BACKOFF_BASE: Duration = Duration::from_secs(30);

/// Longest back-off between two dials to a peer.
pub(crate) const DIAL_BACKOFF_MAX: Duration = Duration::from_secs(2 * 60);

/// Consecutive failed dials after which the peer is removed from the kad routing table.
pub(crate) const ROUTING_REMOVAL_FAILURES: u32 = 3;

/// How long after its back-off ended a peer with no further failed dial is forgotten.
///
/// Well beyond the interval of kad's periodic bootstrap (5 min), so a peer that only kad keeps
/// dialing builds up its failures instead of starting over between two bootstraps.
pub(crate) const FORGET_AFTER: Duration = Duration::from_secs(30 * 60);

/// Most peers tracked at once. Past this, the peers already due to be forgotten go first, then the
/// peer whose back-off ends first.
const MAX_TRACKED_PEERS: usize = 1024;

/// A dial that reached the network and failed there.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum FailedDial {
    /// No connection: unreachable, refused, or the handshake timed out. Counts against the peer.
    Unreachable,
    /// A connection was made, but the handshake proved the remote to be another peer.
    ///
    /// Proves only that `address` does not lead to the peer, nothing about the peer itself:
    /// the address may have come from another node's answer, and a node can name its own address
    /// for any peer. So the address is removed from the routing table and nothing is counted
    /// against the peer.
    WrongPeer {
        /// The address the other peer answered at.
        address: libp2p::Multiaddr,
    },
}

/// The failed dials of one peer.
#[derive(Debug, Clone, Copy)]
struct FailureState {
    /// Consecutive failed dials since the last established connection.
    failures: u32,
    /// No dial to the peer before this instant.
    retry_at: Instant,
}

/// What the peer manager does after a failed dial is recorded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct FailureOutcome {
    /// Consecutive failed dials, this one included.
    pub(crate) failures: u32,
    /// How long dials to the peer are refused from now.
    pub(crate) backoff: Duration,
    /// Remove the peer from the kad routing table: its dials failed
    /// [`ROUTING_REMOVAL_FAILURES`] times in a row or more.
    pub(crate) remove_peer: bool,
}

/// Consecutive failed dials per peer and the back-off they impose.
#[derive(Debug, Default)]
pub(crate) struct DialBackoff {
    /// Peers with at least one failed dial since their last established connection.
    peers: HashMap<PeerId, FailureState>,
}

impl DialBackoff {
    /// Record a dial to `peer_id` that found nobody, at `now`.
    ///
    /// From [`ROUTING_REMOVAL_FAILURES`] failures on, every failure asks for the peer to be
    /// removed: once it is gone the removal is a no-op, and repeating it covers a peer that came
    /// back into the table without a connection in between.
    pub(crate) fn record_failure(&mut self, peer_id: PeerId, now: Instant) -> FailureOutcome {
        let state =
            self.peers.entry(peer_id).or_insert(FailureState { failures: 0, retry_at: now });
        state.failures = state.failures.saturating_add(1);
        let backoff = backoff_for(state.failures);
        state.retry_at = now + backoff;
        let failures = state.failures;

        if self.peers.len() > MAX_TRACKED_PEERS {
            // entries past the forget window are dead state the heartbeat has not pruned yet:
            // drop them before a peer that is still backing off
            self.prune(now);
            if self.peers.len() > MAX_TRACKED_PEERS {
                self.drop_earliest_except(&peer_id);
            }
        }

        FailureOutcome { failures, backoff, remove_peer: failures >= ROUTING_REMOVAL_FAILURES }
    }

    /// Whether dials to `peer_id` are refused at `now`.
    pub(crate) fn is_backing_off(&self, peer_id: &PeerId, now: Instant) -> bool {
        self.peers.get(peer_id).is_some_and(|state| now < state.retry_at)
    }

    /// Forget `peer_id`: a connection to it was established.
    pub(crate) fn clear(&mut self, peer_id: &PeerId) -> bool {
        self.peers.remove(peer_id).is_some()
    }

    /// Forget the peers whose back-off ended more than [`FORGET_AFTER`] ago without another
    /// failed dial. Such a peer is no longer dialed, or nothing tried; either way its count
    /// starts over.
    pub(crate) fn prune(&mut self, now: Instant) {
        self.peers.retain(|_, state| now < state.retry_at + FORGET_AFTER);
    }

    /// Peers currently tracked.
    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.peers.len()
    }

    /// Drop the tracked peer whose back-off ends first, other than `keep`.
    fn drop_earliest_except(&mut self, keep: &PeerId) {
        let earliest = self
            .peers
            .iter()
            .filter(|(peer_id, _)| *peer_id != keep)
            .min_by_key(|(_, state)| state.retry_at)
            .map(|(peer_id, _)| *peer_id);
        if let Some(peer_id) = earliest {
            self.peers.remove(&peer_id);
        }
    }
}

/// The back-off after `failures` consecutive failed dials: [`DIAL_BACKOFF_BASE`] doubled for each
/// failure after the first, capped at [`DIAL_BACKOFF_MAX`].
pub(crate) fn backoff_for(failures: u32) -> Duration {
    let doublings = failures.saturating_sub(1).min(16);
    DIAL_BACKOFF_BASE.saturating_mul(1 << doublings).min(DIAL_BACKOFF_MAX)
}
