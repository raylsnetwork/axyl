//! Unit tests for the dial back-off.

use super::*;

/// The back-off starts at the base and doubles per consecutive failure, up to the cap.
#[test]
fn backoff_doubles_up_to_the_cap() {
    assert_eq!(backoff_for(1), DIAL_BACKOFF_BASE);
    assert_eq!(backoff_for(2), DIAL_BACKOFF_BASE * 2);
    assert_eq!(backoff_for(3), DIAL_BACKOFF_BASE * 4);
    assert_eq!(backoff_for(3), DIAL_BACKOFF_MAX, "the cap is reached at the third failure");
    assert_eq!(backoff_for(4), DIAL_BACKOFF_MAX);
    assert_eq!(backoff_for(u32::MAX), DIAL_BACKOFF_MAX);
}

/// The forget window outlasts kad's bootstrap interval, or a peer only kad dials would never reach
/// the routing removal threshold.
#[test]
fn forget_window_outlasts_kad_bootstrap() {
    let kad_bootstrap_interval = Duration::from_secs(5 * 60);
    assert!(FORGET_AFTER > kad_bootstrap_interval);
}

/// A failed dial refuses dials until its back-off ends, and not after.
#[test]
fn failure_backs_off_until_retry() {
    let mut backoff = DialBackoff::default();
    let peer_id = PeerId::random();
    let now = Instant::now();

    assert!(!backoff.is_backing_off(&peer_id, now));
    let outcome = backoff.record_failure(peer_id, DialFailureKind::Unreachable, now);
    assert_eq!(outcome.failures, 1);
    assert_eq!(outcome.backoff, DIAL_BACKOFF_BASE);
    assert_eq!(outcome.routing, RoutingRemoval::Keep, "one failure does not remove the peer");

    assert!(backoff.is_backing_off(&peer_id, now));
    assert!(backoff.is_backing_off(&peer_id, now + DIAL_BACKOFF_BASE - Duration::from_millis(1)));
    assert!(!backoff.is_backing_off(&peer_id, now + DIAL_BACKOFF_BASE));
    assert!(!backoff.is_backing_off(&PeerId::random(), now), "other peers are not affected");
}

/// An unreachable peer is kept below the threshold, and its removal is asked for on every failure
/// from the threshold on.
#[test]
fn unreachable_peer_is_removed_from_the_threshold_on() {
    let mut backoff = DialBackoff::default();
    let peer_id = PeerId::random();
    let mut now = Instant::now();

    let mut removals = Vec::new();
    for _ in 0..ROUTING_REMOVAL_FAILURES + 2 {
        let outcome = backoff.record_failure(peer_id, DialFailureKind::Unreachable, now);
        removals.push(outcome.routing);
        now += outcome.backoff;
    }

    let expected: Vec<RoutingRemoval> = (1..=ROUTING_REMOVAL_FAILURES + 2)
        .map(|failures| {
            if failures >= ROUTING_REMOVAL_FAILURES {
                RoutingRemoval::Peer
            } else {
                RoutingRemoval::Keep
            }
        })
        .collect();
    assert_eq!(removals, expected);
}

/// A wrong peer id removes the address it was reached at below the threshold, and the whole peer
/// from the threshold on.
#[test]
fn wrong_peer_id_removes_the_address_then_the_peer() {
    let mut backoff = DialBackoff::default();
    let peer_id = PeerId::random();
    let now = Instant::now();

    let outcome = backoff.record_failure(peer_id, DialFailureKind::WrongPeerId, now);
    assert_eq!(outcome.failures, 1);
    assert_eq!(outcome.routing, RoutingRemoval::Address);
    assert!(backoff.is_backing_off(&peer_id, now), "a wrong peer id backs off as well");

    for _ in 1..ROUTING_REMOVAL_FAILURES - 1 {
        backoff.record_failure(peer_id, DialFailureKind::WrongPeerId, now);
    }
    let outcome = backoff.record_failure(peer_id, DialFailureKind::WrongPeerId, now);
    assert_eq!(outcome.failures, ROUTING_REMOVAL_FAILURES);
    assert_eq!(outcome.routing, RoutingRemoval::Peer, "the threshold removes the whole peer");
}

/// An established connection clears the count: the next failure starts over at the base.
#[test]
fn clear_starts_over() {
    let mut backoff = DialBackoff::default();
    let peer_id = PeerId::random();
    let now = Instant::now();

    backoff.record_failure(peer_id, DialFailureKind::Unreachable, now);
    backoff.record_failure(peer_id, DialFailureKind::Unreachable, now);
    assert!(backoff.clear(&peer_id));
    assert!(!backoff.is_backing_off(&peer_id, now));
    assert!(!backoff.clear(&peer_id), "nothing left to clear");

    let outcome = backoff.record_failure(peer_id, DialFailureKind::Unreachable, now);
    assert_eq!(outcome.failures, 1);
    assert_eq!(outcome.backoff, DIAL_BACKOFF_BASE);
}

/// A peer is forgotten once its back-off ended more than the forget window ago, and kept until
/// then.
#[test]
fn prune_forgets_idle_peers() {
    let mut backoff = DialBackoff::default();
    let peer_id = PeerId::random();
    let now = Instant::now();
    backoff.record_failure(peer_id, DialFailureKind::Unreachable, now);
    let retry_at = now + DIAL_BACKOFF_BASE;

    backoff.prune(retry_at + FORGET_AFTER - Duration::from_millis(1));
    assert_eq!(backoff.len(), 1, "kept within the forget window");

    backoff.prune(retry_at + FORGET_AFTER);
    assert_eq!(backoff.len(), 0, "forgotten past the forget window");
}

/// The tracked set is bounded: past the limit, the peer whose back-off ends first goes, never the
/// peer just recorded.
#[test]
fn tracked_peers_are_bounded() {
    let mut backoff = DialBackoff::default();
    let start = Instant::now();
    let first = PeerId::random();
    backoff.record_failure(first, DialFailureKind::Unreachable, start);
    for i in 1..MAX_TRACKED_PEERS {
        backoff.record_failure(
            PeerId::random(),
            DialFailureKind::Unreachable,
            start + Duration::from_millis(i as u64),
        );
    }
    assert_eq!(backoff.len(), MAX_TRACKED_PEERS);

    let last = PeerId::random();
    let late = start + Duration::from_secs(1);
    backoff.record_failure(last, DialFailureKind::Unreachable, late);
    assert_eq!(backoff.len(), MAX_TRACKED_PEERS);
    assert!(!backoff.is_backing_off(&first, start), "the earliest back-off was dropped");
    assert!(backoff.is_backing_off(&last, late), "the peer just recorded is kept");
}
