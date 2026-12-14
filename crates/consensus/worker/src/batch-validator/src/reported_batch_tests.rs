//! What validating a peer's reported batch costs the node: where its CPU work runs, and how much
//! of it a batch that cannot be valid gets.
//!
//! Each test uses a real [`BatchValidator`] and a batch of forged legacy transactions that need no
//! key. The tests that hold every global rayon worker release them from a plain thread after a
//! bounded wait, so a validation stuck behind them still ends.

use super::{tests::test_tools, *};
use rayls_execution_evm::{error::RaylsRethError, EthApiError};
use rayls_infrastructure_types::{Address, Batch, TaskManager, MIN_PROTOCOL_BASE_FEE};
use serial_test::serial;
use std::{
    sync::{mpsc, Arc},
    time::Duration,
};
use tempfile::TempDir;

/// Legacy, every field empty, v=27, r=1, s=1: no key needed, and signer recovery succeeds.
const FORGED_TX: [u8; 10] = [0xc9, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x1b, 0x01, 0x01];

/// Legacy, every field empty, v=27, r=0, s=0: decodes, but its signature recovers no signer.
const ZERO_SIG_TX: [u8; 10] = [0xc9, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x1b, 0x80, 0x80];

/// The least gas any transaction costs.
const MIN_TRANSACTION_GAS: u64 = 21_000;

/// Entries in the batches that only need to be valid, small enough for a debug build.
const ENTRIES: usize = 1_000;

/// How long a test waits before it releases the held global rayon workers.
const GUARD: Duration = Duration::from_secs(10);

/// A sealed batch for the test validator (epoch 0, worker 0) holding `entries` copies of `tx`.
fn forged_batch(tx: &'static [u8], entries: usize) -> SealedBatch {
    Batch {
        transactions: vec![Bytes::from_static(tx); entries],
        epoch: 0,
        beneficiary: Address::ZERO,
        base_fee_per_gas: MIN_PROTOCOL_BASE_FEE,
        worker_id: 0,
        seq: 0,
        received_at: None,
    }
    .seal_slow()
}

/// Hold every global rayon worker until the returned senders are dropped.
fn hold_global_rayon_workers() -> Vec<mpsc::SyncSender<()>> {
    let workers = rayon::current_num_threads();
    let (started_tx, started_rx) = mpsc::channel();
    let mut release = Vec::with_capacity(workers);
    for _ in 0..workers {
        let (release_tx, release_rx) = mpsc::sync_channel::<()>(0);
        release.push(release_tx);
        let started = started_tx.clone();
        rayon::spawn(move || {
            let _ = started.send(());
            let _ = release_rx.recv();
        });
    }
    for _ in 0..workers {
        started_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("every global rayon worker is held");
    }
    release
}

/// Hold every thread of the dedicated batch-recovery pool until the returned senders are dropped.
fn hold_batch_recovery_pool() -> Vec<mpsc::SyncSender<()>> {
    let (started_tx, started_rx) = mpsc::channel();
    let mut release = Vec::with_capacity(REPORTED_BATCH_THREADS);
    for _ in 0..REPORTED_BATCH_THREADS {
        let (release_tx, release_rx) = mpsc::sync_channel::<()>(0);
        release.push(release_tx);
        let started = started_tx.clone();
        REPORTED_BATCH_POOL.spawn(move || {
            let _ = started.send(());
            let _ = release_rx.recv();
        });
    }
    for _ in 0..REPORTED_BATCH_THREADS {
        started_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("every batch-recovery thread is held");
    }
    release
}

/// Fails on main.
/// Validating a reported batch recovers the signer of every entry. Run inline in the request's
/// task, that work holds an async runtime thread until it ends, so a flood of reports stalls the
/// node's other tasks. On a single-thread runtime, a timer must still fire while a validation
/// waits for rayon.
#[serial]
#[tokio::test]
async fn batch_validation_does_not_block_the_async_runtime() {
    let tmp_dir = TempDir::new().unwrap();
    let task_manager = TaskManager::default();
    let validator = Arc::new(test_tools(tmp_dir.path(), &task_manager).await.validator);
    let batch = forged_batch(&FORGED_TX, ENTRIES);

    let release = hold_global_rayon_workers();
    let (fired_tx, fired_rx) = mpsc::channel();
    // release the held workers once the timer fires, or after the guard
    let watchdog = std::thread::spawn(move || {
        let fired = fired_rx.recv_timeout(GUARD).is_ok();
        drop(release);
        fired
    });

    let validation = tokio::spawn(async move { validator.validate_reported_batch(&batch).await });
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(50)).await;
        let _ = fired_tx.send(());
    });
    let result = validation.await.expect("validation task");
    let fired = tokio::task::spawn_blocking(move || watchdog.join().expect("watchdog"))
        .await
        .expect("watchdog join");

    assert!(
        fired,
        "a 50 ms timer could not fire while batch validation waited for rayon: validation held \
         the async runtime thread"
    );
    assert!(result.is_ok(), "the forged batch is valid: {result:?}");
}

/// Fails on main.
/// Validation of reported batches runs on the global rayon pool, which block execution also uses,
/// so a member's forged reports queue ahead of the node's own work and the other way round. With
/// every global rayon worker busy, validation of a reported batch must still finish.
#[serial]
#[tokio::test(flavor = "multi_thread")]
async fn batch_validation_does_not_queue_on_the_global_rayon_pool() {
    let tmp_dir = TempDir::new().unwrap();
    let task_manager = TaskManager::default();
    let validator = test_tools(tmp_dir.path(), &task_manager).await.validator;
    let batch = forged_batch(&FORGED_TX, ENTRIES);

    let release = hold_global_rayon_workers();
    let (done_tx, done_rx) = mpsc::channel();
    // release the held workers once validation ends, or after the guard
    let watchdog = std::thread::spawn(move || {
        let done = done_rx.recv_timeout(GUARD).is_ok();
        drop(release);
        done
    });

    let result = validator.validate_reported_batch(&batch).await;
    let _ = done_tx.send(());
    let finished = tokio::task::spawn_blocking(move || watchdog.join().expect("watchdog"))
        .await
        .expect("watchdog join");

    assert!(
        finished,
        "validation of a reported batch waited {GUARD:?} on the busy global rayon pool"
    );
    assert!(result.is_ok(), "the forged batch is valid: {result:?}");
}

/// Fails on main.
/// Every transaction costs at least 21,000 gas, so a batch with more entries than
/// gas limit / 21,000 cannot be valid. The receiver must refuse it from the count alone, before it
/// pays for signer recovery of every entry.
#[serial]
#[tokio::test]
async fn batch_over_the_gas_limit_by_count_is_refused_before_signer_recovery() {
    // a failed decode would be FailedToDecodeSignedTransaction
    assert!(
        matches!(
            recover_signed_transaction(&ZERO_SIG_TX),
            Err(RaylsRethError::RecoverTransactionBytes(EthApiError::InvalidTransactionSignature))
        ),
        "the r=0, s=0 entry decodes and then fails signer recovery"
    );

    let tmp_dir = TempDir::new().unwrap();
    let task_manager = TaskManager::default();
    let validator = test_tools(tmp_dir.path(), &task_manager).await.validator;
    let entries = usize::try_from(validator.gas_limit / MIN_TRANSACTION_GAS).unwrap() + 1;
    let batch = forged_batch(&ZERO_SIG_TX, entries);

    let result = validator.validate_reported_batch(&batch).await;

    assert!(result.is_err(), "a batch of {entries} entries cannot fit the gas limit");
    assert!(
        !matches!(result, Err(BatchValidationError::RecoverTransaction(..))),
        "the receiver ran signer recovery on a batch of {entries} entries, more than gas limit / \
         {MIN_TRANSACTION_GAS} allows: {result:?}"
    );
}

/// Recovery runs on the dedicated batch-recovery pool, off the async runtime. With both of its
/// threads held, a 50 ms timer must still fire on a single-thread runtime: a validation that ran
/// recovery inline, rather than through `spawn_blocking`, would block that runtime thread instead.
/// (Fix-only: the global-pool tests above pass whether recovery is inline or spawned, so neither
/// pins that the work is moved off the runtime.)
#[serial]
#[tokio::test]
async fn batch_validation_recovers_off_the_runtime_on_the_dedicated_pool() {
    let tmp_dir = TempDir::new().unwrap();
    let task_manager = TaskManager::default();
    let validator = Arc::new(test_tools(tmp_dir.path(), &task_manager).await.validator);
    let batch = forged_batch(&FORGED_TX, ENTRIES);

    let release = hold_batch_recovery_pool();
    let (fired_tx, fired_rx) = mpsc::channel();
    // release the held threads once the timer fires, or after the guard
    let watchdog = std::thread::spawn(move || {
        let fired = fired_rx.recv_timeout(GUARD).is_ok();
        drop(release);
        fired
    });

    let validation = tokio::spawn(async move { validator.validate_reported_batch(&batch).await });
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(50)).await;
        let _ = fired_tx.send(());
    });
    let result = validation.await.expect("validation task");
    let fired = tokio::task::spawn_blocking(move || watchdog.join().expect("watchdog"))
        .await
        .expect("watchdog join");

    assert!(
        fired,
        "a 50 ms timer could not fire while both batch-recovery threads were held: validation \
         recovered signers inline on the async runtime thread"
    );
    assert!(result.is_ok(), "the forged batch is valid: {result:?}");
}

/// The vote path recovers on the global pool, not the dedicated reported-batch pool, so a member
/// flooding reports and holding every reported-batch thread cannot delay validation of a batch the
/// node needs in order to vote. With both dedicated threads held, `validate_batch` must still
/// finish well under the guard.
#[serial]
#[tokio::test(flavor = "multi_thread")]
async fn the_vote_path_does_not_wait_on_the_reported_batch_pool() {
    let tmp_dir = TempDir::new().unwrap();
    let task_manager = TaskManager::default();
    let validator = test_tools(tmp_dir.path(), &task_manager).await.validator;
    let batch = forged_batch(&FORGED_TX, ENTRIES);

    // hold every dedicated reported-batch thread, as a sustained report flood would
    let _release = hold_batch_recovery_pool();

    let result = tokio::time::timeout(GUARD, validator.validate_batch(&batch)).await;

    assert!(
        result.is_ok(),
        "the vote path waited {GUARD:?} on the held reported-batch pool: it is not isolated from a \
         report flood"
    );
    assert!(result.unwrap().is_ok(), "the forged batch is valid");
}
