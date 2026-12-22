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
    let outcome = backoff.record_failure(peer_id, now);
    assert_eq!(outcome.failures, 1);
    assert_eq!(outcome.backoff, DIAL_BACKOFF_BASE);
    assert!(!outcome.remove_peer, "one failure does not remove the peer");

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
        let outcome = backoff.record_failure(peer_id, now);
        removals.push(outcome.remove_peer);
        now += outcome.backoff;
    }

    let expected: Vec<bool> = (1..=ROUTING_REMOVAL_FAILURES + 2)
        .map(|failures| failures >= ROUTING_REMOVAL_FAILURES)
        .collect();
    assert_eq!(removals, expected);
}

/// An established connection clears the count: the next failure starts over at the base.
#[test]
fn clear_starts_over() {
    let mut backoff = DialBackoff::default();
    let peer_id = PeerId::random();
    let now = Instant::now();

    backoff.record_failure(peer_id, now);
    backoff.record_failure(peer_id, now);
    assert!(backoff.clear(&peer_id));
    assert!(!backoff.is_backing_off(&peer_id, now));
    assert!(!backoff.clear(&peer_id), "nothing left to clear");

    let outcome = backoff.record_failure(peer_id, now);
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
    backoff.record_failure(peer_id, now);
    let retry_at = now + DIAL_BACKOFF_BASE;

    backoff.prune(retry_at + FORGET_AFTER - Duration::from_millis(1));
    assert_eq!(backoff.len(), 1, "kept within the forget window");

    backoff.prune(retry_at + FORGET_AFTER);
    assert_eq!(backoff.len(), 0, "forgotten past the forget window");
}

/// When the tracked set is full, peers already past the forget window are dropped before any
/// peer that is still backing off.
#[test]
fn full_set_drops_forgotten_peers_first() {
    let mut backoff = DialBackoff::default();
    let start = Instant::now();
    let stale = PeerId::random();
    backoff.record_failure(stale, start);

    // the others fail much later, still backing off when the set fills up
    let later = start + DIAL_BACKOFF_BASE + FORGET_AFTER;
    let live: Vec<PeerId> = (1..MAX_TRACKED_PEERS).map(|_| PeerId::random()).collect();
    for peer_id in &live {
        backoff.record_failure(*peer_id, later);
    }
    assert_eq!(backoff.len(), MAX_TRACKED_PEERS);

    let newest = PeerId::random();
    backoff.record_failure(newest, later);
    assert_eq!(backoff.len(), MAX_TRACKED_PEERS, "only the stale peer made room");
    assert!(live.iter().all(|peer_id| backoff.is_backing_off(peer_id, later)), "no live peer lost");
    assert!(backoff.is_backing_off(&newest, later));
}

/// The tracked set is bounded: past the limit, the peer whose back-off ends first goes, never the
/// peer just recorded.
#[test]
fn tracked_peers_are_bounded() {
    let mut backoff = DialBackoff::default();
    let start = Instant::now();
    let first = PeerId::random();
    backoff.record_failure(first, start);
    for i in 1..MAX_TRACKED_PEERS {
        backoff.record_failure(PeerId::random(), start + Duration::from_millis(i as u64));
    }
    assert_eq!(backoff.len(), MAX_TRACKED_PEERS);

    let last = PeerId::random();
    let late = start + Duration::from_secs(1);
    backoff.record_failure(last, late);
    assert_eq!(backoff.len(), MAX_TRACKED_PEERS);
    assert!(!backoff.is_backing_off(&first, start), "the earliest back-off was dropped");
    assert!(backoff.is_backing_off(&last, late), "the peer just recorded is kept");
}
