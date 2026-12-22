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
//! [`DialBackoff`] bounds that. Each failed dial starts a back-off that doubles with every
//! consecutive failure, up to [`DIAL_BACKOFF_MAX`]. While it runs, dials to the peer are refused
//! before anything is sent. A remote that answered with another peer id has the address it was
//! reached at removed from the kad routing table at once; after [`ROUTING_REMOVAL_FAILURES`]
//! consecutive failures the whole peer is removed. An established connection, in either
//! direction, clears the peer's state, and the connection puts it back into the table.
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

/// Most peers tracked at once. Past this, the peer whose back-off ends first is dropped.
const MAX_TRACKED_PEERS: usize = 1024;

/// How a dial failed, as far as the back-off is concerned.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DialFailureKind {
    /// No connection: unreachable, refused, or the handshake timed out.
    Unreachable,
    /// A connection was made, but the remote proved to be another peer.
    WrongPeerId,
}

/// The failed dials of one peer.
#[derive(Debug, Clone, Copy)]
struct FailureState {
    /// Consecutive failed dials since the last established connection.
    failures: u32,
    /// No dial to the peer before this instant.
    retry_at: Instant,
}

/// What to remove from the kad routing table after a failed dial.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RoutingRemoval {
    /// Nothing: too few failures yet.
    Keep,
    /// The address the dial reached another peer at. The peer goes with it if it was its last.
    ///
    /// Only that address: the swarm dials a peer's addresses at once and checks the peer id on
    /// the first one that connects, so a good address may have lost the race.
    Address,
    /// The whole peer: its dials failed [`ROUTING_REMOVAL_FAILURES`] times in a row.
    Peer,
}

/// What the peer manager does after a failed dial is recorded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct FailureOutcome {
    /// Consecutive failed dials, this one included.
    pub(crate) failures: u32,
    /// How long dials to the peer are refused from now.
    pub(crate) backoff: Duration,
    /// What to remove from the kad routing table.
    pub(crate) routing: RoutingRemoval,
}

/// Consecutive failed dials per peer and the back-off they impose.
#[derive(Debug, Default)]
pub(crate) struct DialBackoff {
    /// Peers with at least one failed dial since their last established connection.
    peers: HashMap<PeerId, FailureState>,
}

impl DialBackoff {
    /// Record a failed dial to `peer_id` at `now`.
    ///
    /// From [`ROUTING_REMOVAL_FAILURES`] failures on, every failure asks for the whole peer to be
    /// removed: an earlier removal may have taken only one of its addresses, and once the peer is
    /// gone the removal is a no-op. Below that, a wrong peer id removes the address it was
    /// reached at: that address belongs to someone else, however few times that was seen.
    pub(crate) fn record_failure(
        &mut self,
        peer_id: PeerId,
        kind: DialFailureKind,
        now: Instant,
    ) -> FailureOutcome {
        let state =
            self.peers.entry(peer_id).or_insert(FailureState { failures: 0, retry_at: now });
        state.failures = state.failures.saturating_add(1);
        let backoff = backoff_for(state.failures);
        state.retry_at = now + backoff;
        let failures = state.failures;

        if self.peers.len() > MAX_TRACKED_PEERS {
            self.drop_earliest_except(&peer_id);
        }

        let routing = if failures >= ROUTING_REMOVAL_FAILURES {
            RoutingRemoval::Peer
        } else if kind == DialFailureKind::WrongPeerId {
            RoutingRemoval::Address
        } else {
            RoutingRemoval::Keep
        };
        FailureOutcome { failures, backoff, routing }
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
