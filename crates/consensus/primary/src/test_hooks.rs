//! Test-only fault injection, compiled only with the `cert-gossip-drop-hook` feature. NOT FOR
//! PRODUCTION.
//!
//! Drops one round of certificate gossip, both sent and received, when the e2e test asks for
//! it: the file named by `RAYLS_TEST_CERT_GOSSIP_DROP_FILE` appearing arms the hook for the
//! second round after the certificate being handled (a round whose gossip has not started yet),
//! and the hook removes the file. It re-arms only after the chain has moved past that round.

use rayls_infrastructure_types::{Epoch, Round};
use std::{
    path::PathBuf,
    sync::{
        atomic::{AtomicU64, Ordering},
        LazyLock,
    },
};
use tracing::warn;

/// Rounds between the certificate that finds the trigger file and the round dropped.
const ARM_AHEAD: Round = 2;

/// Value of [`ARMED`] when no round is armed.
const DISARMED: u64 = u64::MAX;

/// The round whose certificate gossip is dropped, once armed, packed as `epoch << 32 | round`.
static ARMED: AtomicU64 = AtomicU64::new(DISARMED);

/// The trigger file, read once from `RAYLS_TEST_CERT_GOSSIP_DROP_FILE`.
static TRIGGER: LazyLock<Option<PathBuf>> =
    LazyLock::new(|| std::env::var_os("RAYLS_TEST_CERT_GOSSIP_DROP_FILE").map(PathBuf::from));

/// Whether the certificate gossip (sent or received) of `epoch`/`round` must be dropped.
pub(crate) fn drop_certificate_gossip(epoch: Epoch, round: Round, sending: bool) -> bool {
    let Some(trigger) = TRIGGER.as_ref() else {
        return false;
    };
    let armed = ARMED.load(Ordering::Acquire);
    if armed != DISARMED {
        let (armed_epoch, armed_round) = ((armed >> 32) as Epoch, armed as Round);
        if armed_epoch == epoch && armed_round == round {
            let direction = if sending { "sent" } else { "received" };
            warn!(target: "primary::test_hook", epoch, round, "test hook: dropping {direction} certificate gossip");
            return true;
        }
        if armed_epoch == epoch && round <= armed_round + ARM_AHEAD {
            return false;
        }
        // the chain moved past the armed round; keep a newer arm made meanwhile
        let _ = ARMED.compare_exchange(armed, DISARMED, Ordering::AcqRel, Ordering::Acquire);
    }
    if std::fs::remove_file(trigger).is_ok() {
        let target = round + ARM_AHEAD;
        warn!(target: "primary::test_hook", epoch, round = target, "test hook: armed certificate gossip drop");
        ARMED.store(u64::from(epoch) << 32 | u64::from(target), Ordering::Release);
    }
    false
}
