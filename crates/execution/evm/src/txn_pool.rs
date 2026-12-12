//! Worker-side wrapper around the reth transaction pool.
//!
//! Keeps reth pool internals out of the batch builder and RPC paths, and owns the pieces reth
//! does not: the in-flight mark tracker.

use crate::rls_flavour;
use alloy::{
    consensus::{
        constants::{
            EIP1559_TX_TYPE_ID, EIP2930_TX_TYPE_ID, EIP7702_TX_TYPE_ID, LEGACY_TX_TYPE_ID,
        },
        BlockHeader as _, Transaction as _,
    },
    eips::Typed2718 as _,
};
use eyre::Error;
use futures::StreamExt as _;
use rayls_infrastructure_types::{
    Address, B256Set, EnvKzgSettings, Recovered, TaskSpawner, TransactionSigned, TxHash,
    MIN_PROTOCOL_BASE_FEE, U256,
};
use reth::transaction_pool::{
    blobstore::DiskFileBlobStore, BlockInfo as RethBlockInfo, TransactionValidationTaskExecutor,
};
use reth_chainspec::{ChainSpec, EthChainSpec, EthereumHardforks};
use reth_evm::ConfigureEvm;
use reth_node_builder::{NodeConfig, RethTransactionPoolConfig};
use reth_primitives_traits::{
    transaction::error::InvalidTransactionError, GotExpected, SealedBlock, SignedTransaction,
};
use reth_provider::{
    providers::BlockchainProvider, AccountReader as _, BlockReaderIdExt as _,
    CanonStateSubscriptions as _, ChainSpecProvider, StateProvider as _, StateProviderFactory,
};
use reth_revm::primitives::KECCAK_EMPTY;
use reth_rpc_eth_types::utils::recover_raw_transaction as reth_recover_raw_transaction;
use reth_transaction_pool::{
    error::{
        Eip4844PoolTransactionError, Eip7702PoolTransactionError, InvalidPoolTransactionError,
        PoolError, PoolErrorKind, PoolTransactionError,
    },
    identifier::TransactionId,
    maintain::{maintain_transaction_pool_future, MaintainPoolConfig},
    validate::{ensure_intrinsic_gas, ValidTransaction},
    AddedTransactionOutcome, BestTransactions, CoinbaseTipOrdering, EthPooledTransaction,
    EthTransactionValidator, Pool, PoolSize, PoolTransaction, TransactionEvents,
    TransactionListenerKind, TransactionOrigin, TransactionPool as _, TransactionPoolExt as _,
    TransactionValidationOutcome, TransactionValidator, ValidPoolTransaction,
};
use std::{
    collections::HashMap,
    sync::{atomic::Ordering, Arc, Mutex, OnceLock, Weak},
    time::{Duration, Instant},
};
use tracing::{debug, info, warn};

use crate::{error::RaylsRethResult, in_flight::InFlightTracker, traits::RaylsNode};

/// A pooled transaction id.
pub type PoolTxnId = TransactionId;
/// A pooled transaction.
pub type PoolTxn = ValidPoolTransaction<EthPooledTransaction>;
/// A recovered pooled transaction.
pub type RecoveredPoolTxn = Recovered<EthPooledTransaction>;

pub use reth_primitives_traits::InMemorySize as TxnSize;

/// Builds a pooled transaction from an eth transaction and id.
pub fn new_pool_txn(transaction: EthPooledTransaction, transaction_id: PoolTxnId) -> PoolTxn {
    ValidPoolTransaction {
        transaction,
        transaction_id,
        propagate: false,
        timestamp: Instant::now(),
        origin: TransactionOrigin::External,
        authority_ids: None,
    }
}

/// Decodes EIP-2718 transaction bytes into a pooled transaction.
pub fn bytes_to_txn(tx_bytes: &[u8]) -> eyre::Result<EthPooledTransaction> {
    let transaction = decode_transaction::<TransactionSigned>(&tx_bytes)
        .map_err(|_| eyre::eyre!("failed to recover transaction"))?;
    let tx_hash = *transaction.hash();
    let pooled_tx = transaction
        .try_into_pooled()
        .map_err(|_| PoolError::other(tx_hash, "Not into pooled".to_string()))?;
    let recovered = pooled_tx
        .try_into_recovered()
        .map_err(|_| PoolError::other(tx_hash, "Failed to recover ec tx".to_string()))?;
    let eth_tx = EthPooledTransaction::from_pooled(recovered);

    Ok(eth_tx)
}

fn decode_transaction<T: SignedTransaction>(mut data: &[u8]) -> Result<T, Error> {
    if data.is_empty() {
        return Err(eyre::eyre!("empty transaction data"));
    }

    let transaction = T::decode_2718(&mut data)
        .map_err(|_| eyre::eyre!("failed to decode signed transaction"))?;

    Ok(transaction)
}

/// The pool surface the batch builder seals from.
pub trait TxPool {
    /// Returns an iterator over the best transactions in the pool.
    fn best_transactions(&self) -> BestTxns;
    /// Returns the pending base fee.
    fn get_pending_base_fee(&self) -> u64;
    /// Removes EIP-4844 blob transactions from the pool and deletes their sidecars from the blob
    /// store.
    fn remove_eip4844_txs(&mut self, blobs: Vec<TxHash>);
    /// Returns whether the hash is sealed into a batch still in flight, so the sealer skips it.
    fn is_in_flight(&self, tx_hash: &TxHash) -> bool;
}

/// The reth transaction validator used by this pool.
type EthValidator = reth_transaction_pool::EthTransactionValidator<
    BlockchainProvider<RaylsNode>,
    EthPooledTransaction,
    crate::evm::RaylsEvmConfig,
>;

/// The validator wrapped in reth's validation task executor.
type RaylsValidator = TransactionValidationTaskExecutor<RlsFlavourValidator>;

/// Validates RLS-flavour transactions itself and hands every other transaction to reth's
/// validator, which rejects any chain id but the chain's own.
#[derive(Debug)]
pub struct RlsFlavourValidator {
    inner: EthValidator,
    /// The pool this validator feeds, set once the pool exists. Used to refuse a replacement
    /// that switches flavour at the same nonce, and to count the sender's waiting RLS. Weak: the
    /// pool owns this validator, so a strong handle would be a reference cycle and the pool would
    /// never drop. [`WorkerTxPool`] holds the strong one.
    pool: Arc<OnceLock<Weak<RaylsTransactionPool>>>,
    /// Senders this validator admitted RLS-flavour transactions for; the after-block re-check
    /// walks only these instead of the whole pool.
    rls_senders: RlsSenders,
}

/// Senders with RLS-flavour transactions, and when the validator last admitted one for each.
type RlsSenders = Arc<Mutex<HashMap<Address, Instant>>>;

/// How long a sender stays tracked with no RLS-flavour transaction in the pool. It covers the gap
/// between validation and insertion into the pool, so a just-admitted transaction isn't missed.
/// A sender whose insert then failed (underpriced replacement, full pool) also stays tracked this
/// long. Untracking only runs after a block, so with no blocks the set only grows (bounded by how
/// many funded RLS senders get validated).
const RLS_SENDER_GRACE: Duration = Duration::from_secs(60);

fn lock_senders(senders: &RlsSenders) -> std::sync::MutexGuard<'_, HashMap<Address, Instant>> {
    senders.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Why an RLS-flavour transaction was refused, where reth has no matching error.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
struct RlsFlavourError(&'static str);

impl PoolTransactionError for RlsFlavourError {
    fn is_bad_transaction(&self) -> bool {
        false
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

/// The most RLS an RLS-flavour transaction can take: max fee for its gas limit plus its value.
/// `U256::MAX` if that overflows, which no balance covers.
fn rls_max_cost(transaction: &EthPooledTransaction) -> U256 {
    // gas_limit (u64) times max fee (u128) fits in a U256; adding the value can overflow
    (U256::from(transaction.gas_limit()) * U256::from(transaction.max_fee_per_gas()))
        .checked_add(transaction.value())
        .unwrap_or(U256::MAX)
}

/// The RLS base fee of the next block: the USDr base fee execution will use (computed from the
/// latest header, as `resolve_base_fee` does) times the rate. The latest header's own base fee can
/// be up to 12.5% lower, which would let through fee caps that then fail at execution. (On a chain
/// without EIP-1559, `resolve_base_fee` uses the batch's base fee instead; every Rayls network has
/// EIP-1559 active.)
fn next_rls_base_fee(
    provider: &BlockchainProvider<RaylsNode>,
) -> reth_provider::ProviderResult<u128> {
    let usdr_base_fee = match provider.latest_header()? {
        Some(header) => provider.chain_spec().compute_next_base_fee(
            header.gas_used(),
            header.gas_limit(),
            header.base_fee_per_gas(),
            header.number() + 1,
        ),
        None => MIN_PROTOCOL_BASE_FEE,
    };
    Ok(rls_flavour::rls_base_fee(usdr_base_fee))
}

/// Whether `to` may receive RLS value: a call (not a creation) to an account without code that is
/// not a precompile. The handler applies the same rule at execution.
fn rls_value_recipient_ok(
    state: &dyn reth_provider::StateProvider,
    to: Option<Address>,
) -> reth_provider::ProviderResult<bool> {
    let Some(to) = to else { return Ok(false) };
    if rls_flavour::is_precompile_range(to) {
        return Ok(false);
    }
    let code_hash = state.basic_account(&to)?.and_then(|a| a.bytecode_hash);
    Ok(code_hash.is_none_or(|hash| hash == KECCAK_EMPTY))
}

/// Drops waiting RLS-flavour transactions that can no longer execute: those their sender can no
/// longer pay for (in nonce order), those whose fee cap is under the next block's RLS base fee, and
/// those whose value recipient has gained code (a CREATE2 deploy or an EIP-7702 delegation).
/// Reth's pool re-checks balances and fee caps after each block, but against USDr only, and an
/// RLS transaction that fails at execution is skipped without paying and would stay pending.
///
/// Transactions below the sender's state nonce were just mined and are skipped: this task and
/// reth's maintenance task read separate canonical streams, so they may still be in the pool, and
/// counting them again would drop the sender's next, payable, transactions.
///
/// Removal is by hash, so the sender's later transactions (either flavour) are left nonce-gapped
/// in the queued sub-pool until a replacement fills the gap or `max_tx_lifetime` (5 min) evicts
/// them. MetaMask fills the gap itself: it reads the latest-block nonce for the next send.
///
/// Only the senders the validator tracks are walked, so a block costs nothing when no RLS
/// transaction is waiting. A sender with no RLS transaction left is untracked once
/// [`RLS_SENDER_GRACE`] has passed since its last admission.
fn drop_unexecutable_rls_txns(
    pool: &RaylsTransactionPool,
    provider: &BlockchainProvider<RaylsNode>,
    senders: &RlsSenders,
) -> eyre::Result<usize> {
    let tracked: Vec<(Address, Instant)> =
        lock_senders(senders).iter().map(|(sender, at)| (*sender, *at)).collect();
    if tracked.is_empty() {
        return Ok(0);
    }
    let chain_id = provider.chain_spec().chain().id();
    let mut by_sender: std::collections::BTreeMap<Address, Vec<Arc<PoolTxn>>> = Default::default();
    let mut idle = Vec::new();
    for (sender, admitted_at) in tracked {
        let txs: Vec<_> = pool
            .get_transactions_by_sender(sender)
            .into_iter()
            .filter(|tx| rls_flavour::is_rls(tx.transaction.chain_id(), chain_id))
            .collect();
        if !txs.is_empty() {
            by_sender.insert(sender, txs);
        } else if admitted_at.elapsed() > RLS_SENDER_GRACE {
            idle.push((sender, admitted_at));
        }
    }
    {
        let mut senders = lock_senders(senders);
        for (sender, admitted_at) in idle {
            // untrack only if nothing was admitted for this sender since the snapshot
            if senders.get(&sender) == Some(&admitted_at) {
                senders.remove(&sender);
            }
        }
    }
    if by_sender.is_empty() {
        return Ok(0);
    }
    let rls_base_fee = next_rls_base_fee(provider)?;
    let state = provider.latest()?;
    // while RLS is paused, no RLS-flavour transaction can execute
    let paused = rls_flavour::is_paused(
        state.storage(rls_flavour::RLS_TOKEN, rls_flavour::PAUSED_SLOT.into())?.unwrap_or_default(),
    );
    let mut unexecutable = Vec::new();
    for (sender, mut txs) in by_sender {
        txs.sort_by_key(|t| t.nonce());
        let state_nonce = state.basic_account(&sender)?.map_or(0, |a| a.nonce);
        let balance = state
            .storage(rls_flavour::RLS_TOKEN, rls_flavour::balance_slot(sender).into())?
            .unwrap_or_default();
        let mut spent = U256::ZERO;
        for tx in txs.into_iter().filter(|t| t.nonce() >= state_nonce) {
            let with_this = spent.saturating_add(rls_max_cost(&tx.transaction));
            let recipient_ok = tx.transaction.value().is_zero()
                || rls_value_recipient_ok(state.as_ref(), tx.transaction.to())?;
            if paused
                || with_this > balance
                || tx.transaction.max_fee_per_gas() < rls_base_fee
                || !recipient_ok
            {
                // a dropped transaction spends nothing, so later ones are judged without it
                unexecutable.push(*tx.hash());
            } else {
                spent = with_this;
            }
        }
    }
    let dropped = unexecutable.len();
    if dropped > 0 {
        pool.remove_transactions(unexecutable);
    }
    Ok(dropped)
}

/// The stateless checks reth's validator runs (`EthTransactionValidator::validate_stateless`)
/// except the chain id and the local USDr fee cap, with the minimum tip scaled to RLS. A
/// transaction that passes the pool but fails in revm is skipped without paying, so these must
/// match. `rls_stateless_matches_reth` pins the known checks against reth's own; it can't see a
/// check reth adds later, so re-diff this against `validate_stateless` on every reth bump.
/// Checked against reth 2.0. reth's optional `additional_stateless_validation` hook is not run
/// here: axyl doesn't set one.
fn rls_stateless_checks<Client, Evm>(
    inner: &EthTransactionValidator<Client, EthPooledTransaction, Evm>,
    origin: TransactionOrigin,
    transaction: &EthPooledTransaction,
) -> Result<(), InvalidPoolTransactionError>
where
    Client: ChainSpecProvider<ChainSpec: EthChainSpec + EthereumHardforks> + StateProviderFactory,
    Evm: ConfigureEvm,
{
    // EIP-7702 works as in the USDr flavour: inside an RLS-flavour transaction revm checks
    // each authorization's chain id against the RLS chain id (or 0)
    if !matches!(
        transaction.ty(),
        LEGACY_TX_TYPE_ID | EIP2930_TX_TYPE_ID | EIP1559_TX_TYPE_ID | EIP7702_TX_TYPE_ID
    ) {
        return Err(InvalidTransactionError::TxTypeNotSupported.into());
    }
    // EIP-2681: revm refuses a nonce of u64::MAX
    if transaction.nonce() == u64::MAX {
        return Err(InvalidPoolTransactionError::Eip2681);
    }
    let tx_size = transaction.encoded_length();
    if tx_size > inner.max_tx_input_bytes() {
        return Err(InvalidPoolTransactionError::OversizedData {
            size: tx_size,
            limit: inner.max_tx_input_bytes(),
        });
    }
    let fork_tracker = inner.fork_tracker();
    if fork_tracker.is_shanghai_activated() {
        let max_initcode_size = fork_tracker.max_initcode_size.load(Ordering::Relaxed);
        transaction.ensure_max_init_code_size(max_initcode_size)?;
    }
    let gas_limit = transaction.gas_limit();
    if gas_limit > inner.block_gas_limit() {
        return Err(InvalidPoolTransactionError::ExceedsGasLimit(
            gas_limit,
            inner.block_gas_limit(),
        ));
    }
    let tx_gas_limit_cap = fork_tracker.tx_gas_limit_cap.load(Ordering::Relaxed);
    if tx_gas_limit_cap != 0 && gas_limit > tx_gas_limit_cap {
        return Err(InvalidPoolTransactionError::MaxTxGasLimitExceeded(
            gas_limit,
            tx_gas_limit_cap,
        ));
    }
    if transaction.max_priority_fee_per_gas() > Some(transaction.max_fee_per_gas()) {
        return Err(InvalidTransactionError::TipAboveFeeCap.into());
    }
    // the minimum is set in USDr per gas; an RLS tip is in RLS per gas
    let minimum_rls_tip =
        inner.minimum_priority_fee().map(|min| min.saturating_mul(rls_flavour::RLS_PER_USDR));
    if !inner.local_transactions_config().is_local(origin, transaction.sender_ref())
        && transaction.is_dynamic_fee()
        && transaction.max_priority_fee_per_gas() < minimum_rls_tip
    {
        return Err(InvalidPoolTransactionError::PriorityFeeBelowMinimum {
            minimum_priority_fee: minimum_rls_tip.unwrap_or_default(),
        });
    }
    if transaction.ty() == EIP7702_TX_TYPE_ID {
        if !fork_tracker.is_prague_activated() {
            return Err(InvalidTransactionError::TxTypeNotSupported.into());
        }
        if transaction.authorization_list().is_none_or(|list| list.is_empty()) {
            return Err(Eip7702PoolTransactionError::MissingEip7702AuthorizationList.into());
        }
    }
    ensure_intrinsic_gas(transaction, fork_tracker)
}

impl RlsFlavourValidator {
    /// Whether `transaction`'s nonce is below its sender's current state nonce. A state read
    /// error counts as not mined, so the caller's guard still applies.
    fn nonce_already_mined(&self, transaction: &EthPooledTransaction) -> bool {
        self.inner
            .client()
            .latest()
            .and_then(|state| state.basic_account(transaction.sender_ref()))
            .is_ok_and(|account| transaction.nonce() < account.map_or(0, |a| a.nonce))
    }

    /// See [`rls_stateless_checks`].
    fn stateless_checks(
        &self,
        origin: TransactionOrigin,
        transaction: &EthPooledTransaction,
    ) -> Result<(), InvalidPoolTransactionError> {
        rls_stateless_checks(&self.inner, origin, transaction)
    }

    /// Checks an RLS-flavour transaction: the same nonce, gas and fee rules, with the cost
    /// checked against the sender's RLS instead of USDr.
    fn validate_rls(
        &self,
        origin: TransactionOrigin,
        mut transaction: EthPooledTransaction,
        pool: Option<&RaylsTransactionPool>,
    ) -> TransactionValidationOutcome<EthPooledTransaction> {
        let inner = &self.inner;
        let invalid = |transaction, err: InvalidPoolTransactionError| {
            TransactionValidationOutcome::Invalid(transaction, err)
        };

        if let Err(err) = self.stateless_checks(origin, &transaction) {
            return invalid(transaction, err);
        }
        // The pool ranks fees against the USDr base fee, so an RLS fee under the RLS base fee
        // would sit as executable and then fail. Refuse it here instead.
        let rls_base_fee = match next_rls_base_fee(inner.client()) {
            Ok(fee) => fee,
            Err(err) => {
                return TransactionValidationOutcome::Error(*transaction.hash(), Box::new(err))
            }
        };
        if transaction.max_fee_per_gas() < rls_base_fee {
            return invalid(transaction, InvalidTransactionError::FeeCapTooLow.into());
        }

        let state = match inner.client().latest() {
            Ok(state) => state,
            Err(err) => {
                return TransactionValidationOutcome::Error(*transaction.hash(), Box::new(err))
            }
        };
        let account = match state.basic_account(transaction.sender_ref()) {
            Ok(account) => account.unwrap_or_default(),
            Err(err) => {
                return TransactionValidationOutcome::Error(*transaction.hash(), Box::new(err))
            }
        };
        match inner.validate_sender_bytecode(&transaction, &account, &state) {
            Err(outcome) => return outcome,
            Ok(Err(err)) => return invalid(transaction, err),
            Ok(Ok(())) => {}
        }
        if let Err(err) = inner.validate_sender_nonce(&transaction, &account) {
            return invalid(transaction, err);
        }

        match state.storage(rls_flavour::RLS_TOKEN, rls_flavour::PAUSED_SLOT.into()) {
            Ok(paused) if rls_flavour::is_paused(paused.unwrap_or_default()) => {
                return invalid(
                    transaction,
                    InvalidPoolTransactionError::Other(Box::new(RlsFlavourError("RLS is paused"))),
                )
            }
            Ok(_) => {}
            Err(err) => {
                return TransactionValidationOutcome::Error(*transaction.hash(), Box::new(err))
            }
        }
        let slot = rls_flavour::balance_slot(*transaction.sender_ref());
        let rls_balance = match state.storage(rls_flavour::RLS_TOKEN, slot.into()) {
            Ok(balance) => balance.unwrap_or_default(),
            Err(err) => {
                return TransactionValidationOutcome::Error(*transaction.hash(), Box::new(err))
            }
        };
        // The sender's other waiting RLS-flavour transactions are paid from the same balance,
        // which the pool cannot see (it follows USDr). Count them too. Check-then-insert: a
        // transaction validated at the same moment isn't waiting yet (see `validate_transaction`).
        let chain_id = inner.chain_id();
        let waiting = pool.map_or(U256::ZERO, |pool| {
            pool.get_transactions_by_sender(*transaction.sender_ref())
                .iter()
                .filter(|t| {
                    // Every other waiting RLS tx, later nonces included. Counting only earlier
                    // ones would let txs submitted in reverse nonce order each pass against the
                    // full balance; once a gap is filled they'd all be sealed together and all
                    // but the first skipped without paying. The cost: a lower nonce can be
                    // refused while a later one waits behind a gap (replace the later one).
                    rls_flavour::is_rls(t.transaction.chain_id(), chain_id)
                        && t.transaction.nonce() != transaction.nonce()
                        // mined but not yet removed by reth's maintenance task
                        && t.transaction.nonce() >= account.nonce
                })
                .fold(U256::ZERO, |sum, t| sum.saturating_add(rls_max_cost(&t.transaction)))
        });
        let needed = rls_max_cost(&transaction).saturating_add(waiting);
        if rls_balance < needed || needed == U256::MAX {
            return invalid(
                transaction,
                InvalidTransactionError::InsufficientFunds(
                    GotExpected { got: rls_balance, expected: needed }.into(),
                )
                .into(),
            );
        }

        if !transaction.value().is_zero() && transaction.ty() == EIP7702_TX_TYPE_ID {
            // the handler checks the recipient before revm applies this tx's own authorizations
            return invalid(
                transaction,
                InvalidPoolTransactionError::Other(Box::new(RlsFlavourError(
                    "RLS value cannot be sent in an EIP-7702 transaction",
                ))),
            );
        }
        if !transaction.value().is_zero() {
            // msg.value stays USDr inside the EVM, so RLS value only goes to accounts without code
            // that are not precompiles: the same rule the handler applies at execution
            let refused = match rls_value_recipient_ok(state.as_ref(), transaction.to()) {
                Ok(ok) => !ok,
                Err(err) => {
                    return TransactionValidationOutcome::Error(*transaction.hash(), Box::new(err))
                }
            };
            if refused {
                return invalid(
                    transaction,
                    InvalidPoolTransactionError::Other(Box::new(RlsFlavourError(
                        "RLS value can only go to an account without code that is not a precompile",
                    ))),
                );
            }
        }

        // the pool tracks the accounts a 7702 transaction delegates, as reth's validator does
        let authorities = transaction.authorization_list().map(|auths| {
            auths.iter().filter_map(|auth| auth.recover_authority().ok()).collect::<Vec<_>>()
        });

        // the pool weighs `cost` against the sender's USDr; this transaction spends none
        transaction.cost = U256::ZERO;
        lock_senders(&self.rls_senders).insert(*transaction.sender_ref(), Instant::now());
        TransactionValidationOutcome::Valid {
            balance: account.balance,
            state_nonce: account.nonce,
            bytecode_hash: account.bytecode_hash,
            transaction: ValidTransaction::Valid(transaction),
            // same rule as reth's validator
            propagate: match origin {
                TransactionOrigin::External => true,
                TransactionOrigin::Local => {
                    self.inner.local_transactions_config().propagate_local_transactions
                }
                TransactionOrigin::Private => false,
            },
            authorities,
        }
    }
}

impl TransactionValidator for RlsFlavourValidator {
    type Transaction = EthPooledTransaction;
    type Block = <EthValidator as TransactionValidator>::Block;

    async fn validate_transaction(
        &self,
        origin: TransactionOrigin,
        transaction: Self::Transaction,
    ) -> TransactionValidationOutcome<Self::Transaction> {
        // Both flavours share one nonce per account, and a wallet keeps a separate network entry
        // for each. A transaction waiting at this nonce in the other flavour would otherwise be
        // replaced (or this one silently dropped), so refuse with a clear error instead.
        // Before the pool exists there is nothing waiting to check against. Once it has been set,
        // a dead handle means the pool is being torn down: refuse rather than skip both guards.
        let pool = match self.pool.get().map(Weak::upgrade) {
            None => None,
            Some(Some(pool)) => Some(pool),
            Some(None) => {
                warn!(target: "rayls::txpool", "transaction pool handle is gone; refusing transaction");
                return TransactionValidationOutcome::Invalid(
                    transaction,
                    InvalidPoolTransactionError::Other(Box::new(RlsFlavourError(
                        "the transaction pool is shutting down",
                    ))),
                );
            }
        };
        let other_flavour_waiting = pool
            .as_deref()
            .and_then(|pool| {
                pool.get_transaction_by_sender_and_nonce(
                    *transaction.sender_ref(),
                    transaction.nonce(),
                )
            })
            .is_some_and(|waiting| {
                let chain_id = self.inner.chain_id();
                rls_flavour::is_rls(waiting.transaction.chain_id(), chain_id)
                    != rls_flavour::is_rls(transaction.chain_id(), chain_id)
            })
            // A waiting tx at an already-mined nonce is one reth's maintenance hasn't removed
            // yet: let normal validation answer "nonce too low" (which forwarders treat as
            // stale) instead of this guard. State is read only when a conflict was found.
            && !self.nonce_already_mined(&transaction);
        // Check-then-insert, like the RLS balance check in `validate_rls`: reth validates on
        // several tasks at once, so two transactions from one sender validated at the same moment
        // can both pass either check. A production version moves both into the pool's insert
        // path (or holds a per-sender lock across validate and insert).
        if other_flavour_waiting {
            return TransactionValidationOutcome::Invalid(
                transaction,
                InvalidPoolTransactionError::Other(Box::new(RlsFlavourError(
                    "a transaction with this nonce is waiting on the other Rayls network; wait for it to land or replace it from that network",
                ))),
            );
        }
        if rls_flavour::is_rls(transaction.chain_id(), self.inner.chain_id()) {
            return self.validate_rls(origin, transaction, pool.as_deref());
        }
        self.inner.validate_transaction(origin, transaction).await
    }

    fn on_new_head_block(&self, new_tip_block: &SealedBlock<Self::Block>) {
        self.inner.on_new_head_block(new_tip_block)
    }
}

/// The concrete pool type used by Rayls workers.
pub type RaylsTransactionPool =
    Pool<RaylsValidator, CoinbaseTipOrdering<EthPooledTransaction>, DiskFileBlobStore>;

/// A worker's transaction pool, kept canonical by reth's maintenance task.
#[derive(Clone, Debug)]
pub struct WorkerTxPool {
    /// The reth pool.
    pool: RaylsTransactionPool,
    /// Node-scoped in-flight marks shared with the role the node runs: the batch builder marks
    /// what it sealed so the next round skips it, the forwarder marks what it sent so it does not
    /// re-send before the mark is due. Handed out via [`WorkerTxPool::in_flight`].
    in_flight_tracker: InFlightTracker,
    /// The strong handle behind the RLS-flavour validator's weak one. Every clone of this
    /// `WorkerTxPool` shares it, so it lives while any does (the node's components and the
    /// in-flight release task hold clones). Converting to a bare [`RaylsTransactionPool`] drops
    /// it; once every `WorkerTxPool` is gone the validator refuses transactions (and warns)
    /// instead of skipping its pool checks.
    _rls_validator_pool: Arc<RaylsTransactionPool>,
}

impl From<WorkerTxPool> for RaylsTransactionPool {
    fn from(value: WorkerTxPool) -> Self {
        value.pool
    }
}

impl WorkerTxPool {
    /// Builds the pool and spawns its node-scoped maintenance and in-flight release tasks.
    ///
    /// The `in_flight` tracker is node-scoped and shared with whichever role the node runs (the
    /// batch builder's sealing marks or the forwarder's dissemination marks), so its
    /// forwarding-role paths only come alive once a forwarder arms them.
    pub fn new(
        node_config: &NodeConfig<ChainSpec>,
        task_spawner: &TaskSpawner,
        reth_runtime: &reth_tasks::Runtime,
        blockchain_provider: &BlockchainProvider<RaylsNode>,
        in_flight: InFlightTracker,
    ) -> eyre::Result<Self> {
        let data_dir = node_config.datadir();
        let pool_config = node_config.txpool.pool_config();
        let blob_store = DiskFileBlobStore::open(data_dir.blobstore(), Default::default())?;
        let evm_config =
            crate::evm::RaylsEvmConfig::new(blockchain_provider.chain_spec(), Default::default());
        let pool_handle = Arc::new(OnceLock::new());
        let rls_senders = RlsSenders::default();
        let task_executor =
            TransactionValidationTaskExecutor::eth_builder(blockchain_provider.clone(), evm_config)
                .kzg_settings(EnvKzgSettings::Default)
                .with_local_transactions_config(pool_config.local_transactions_config.clone())
                .with_additional_tasks(node_config.txpool.additional_validation_tasks)
                .with_max_tx_input_bytes(node_config.txpool.max_tx_input_bytes)
                .build_with_tasks(reth_runtime.clone(), blob_store.clone())
                .map(|inner| RlsFlavourValidator {
                    inner,
                    pool: pool_handle.clone(),
                    rls_senders: rls_senders.clone(),
                });

        let transaction_pool =
            Pool::new(task_executor, CoinbaseTipOrdering::default(), blob_store, pool_config);
        let rls_validator_pool = Arc::new(transaction_pool.clone());
        let _ = pool_handle.set(Arc::downgrade(&rls_validator_pool));

        info!(target: "rayls::execution", "Transaction pool initialized");

        let this = Self {
            pool: transaction_pool,
            in_flight_tracker: in_flight,
            _rls_validator_pool: rls_validator_pool,
        };

        // reth's maintenance future drains mined transactions, reloads changed accounts, and
        // updates the pending base fee on every commit. `no_local_exemptions` holds locally
        // submitted transactions to the same fee and eviction rules as external ones.
        let maintain_fut = maintain_transaction_pool_future(
            blockchain_provider.clone(),
            this.pool.clone(),
            blockchain_provider.canonical_state_stream(),
            reth_runtime.clone(),
            MaintainPoolConfig {
                // bounds the queued (non-executable) sub-pool only; a pending tx is never
                // lifetime-evicted, so this caps nonce-gapped stranding, not seal latency
                max_tx_lifetime: Duration::from_mins(5),
                no_local_exemptions: true,
                ..Default::default()
            },
        );
        task_spawner.spawn_critical_task("maintain txn pool", maintain_fut);

        // After each block, drop RLS-flavour transactions that can no longer execute. The scan
        // reads state, so it runs on the blocking pool, off the async runtime.
        let mut rls_stream = blockchain_provider.canonical_state_stream();
        let rls_pool = this.pool.clone();
        let rls_provider = blockchain_provider.clone();
        task_spawner.spawn_critical_task("rls flavour pool re-check", async move {
            while rls_stream.next().await.is_some() {
                let pool = rls_pool.clone();
                let provider = rls_provider.clone();
                let senders = rls_senders.clone();
                let result =
                    tokio::task::spawn_blocking(move || {
                        drop_unexecutable_rls_txns(&pool, &provider, &senders)
                    })
                        .await
                        .unwrap_or_else(|err| Err(eyre::eyre!(err)));
                match result {
                    Ok(0) => {}
                    Ok(dropped) => debug!(target: "rayls::execution", dropped, "dropped RLS-flavour transactions that can no longer execute"),
                    Err(err) => warn!(target: "rayls::execution", %err, "RLS-flavour pool re-check failed"),
                }
            }
        });

        // Release in-flight marks once maintenance drops the sealed transactions from the
        // pending sub-pool. A separate subscription: the maintenance future consumes its own
        // stream, and this one must see the same commits.
        let mut release_stream = blockchain_provider.canonical_state_stream();
        let release_pool = this.clone();
        task_spawner.spawn_critical_task("in-flight release", async move {
            while let Some(notification) = release_stream.next().await {
                // Release marks for exactly the txns this commit mined, straight from the
                // notification: O(mined), in-flight lock only, NO pool lock and no pending
                // snapshot - so it can neither tax execution nor gap the heartbeat regardless of
                // pool size. Move the committed chain into the blocking closure so the mined-hash
                // iterator is built there, with no intermediate Vec.
                let committed = notification.committed();
                let pool = release_pool.clone();
                let _ = tokio::task::spawn_blocking(move || {
                    let (blocks, _) = committed.inner();
                    pool.reconcile_in_flight(Some(blocks.transaction_hashes()));
                })
                .await;
            }
        });
        Ok(this)
    }

    /// Returns the pending transactions.
    pub fn pending_transactions(&self) -> Vec<Arc<PoolTxn>> {
        self.pool.pending_transactions()
    }

    /// Returns the queued transactions (not yet executable).
    pub fn queued_transactions(&self) -> Vec<Arc<PoolTxn>> {
        self.pool.queued_transactions()
    }

    /// Subscribes to hashes as transactions enter the pending sub-pool, so the builder wakes
    /// promptly on new candidates instead of waiting for the next batching-window tick.
    pub fn pending_transactions_listener(&self) -> tokio::sync::mpsc::Receiver<TxHash> {
        self.pool.pending_transactions_listener_for(TransactionListenerKind::All)
    }

    /// Returns the node-scoped in-flight tracker shared with the batch builder or the forwarder.
    ///
    /// The role marks hashes here (on quorum for a sealed batch, on send for a forwarded one) and
    /// the pool releases them via [`Self::reconcile_in_flight`] once execution removes them from
    /// the pending sub-pool.
    pub fn in_flight(&self) -> InFlightTracker {
        self.in_flight_tracker.clone()
    }

    /// Releases in-flight marks for hashes that have left the pending sub-pool.
    ///
    /// A sealed transaction stays pending (and RPC-visible) until it executes; once execution
    /// drops it from pending, its mark is stale and released so a later resubmission of the same
    /// nonce is not skipped.
    ///
    /// `Some(mined)` — the cheap per-block path: release exactly the txns a commit mined (from the
    /// canonical notification). Touches only the in-flight tracker's own lock, is O(mined), and
    /// takes NO pool lock — so it can't tax execution or gap the execution heartbeat.
    ///
    /// `None` — the periodic backstop: snapshot the whole pending sub-pool under the pool lock and
    /// release marks no longer pending. O(pending) and pool-locked, so keep it off any hot path;
    /// it exists to reap marks for txns that left pending WITHOUT mining
    /// (dropped/replaced/evicted), which the mined set can't see.
    pub fn reconcile_in_flight(&self, mined: Option<impl IntoIterator<Item = TxHash>>) {
        if self.in_flight_tracker.is_empty() {
            return;
        }
        let released = match mined {
            Some(hashes) => self.in_flight_tracker.release_hashes(hashes),
            None => {
                let pending: B256Set =
                    self.pool.pending_transactions().iter().map(|tx| *tx.hash()).collect();
                self.in_flight_tracker.release_mined(&pending)
            }
        };
        if released > 0 {
            debug!(target: "rayls::txpool", released, "released in-flight marks");
        }
    }

    /// Returns the pool's view of the canonical tip.
    pub fn block_info(&self) -> BlockInfo {
        self.pool.block_info()
    }

    /// Sets the pool's view of the canonical tip.
    pub fn set_block_info(&self, block_info: BlockInfo) {
        self.pool.set_block_info(block_info);
    }

    /// Returns the pooled transactions sent by `address`.
    pub fn get_transactions_by_sender(&self, address: Address) -> Vec<Arc<PoolTxn>> {
        self.pool.get_transactions_by_sender(address)
    }

    /// Adds a transaction with local origin.
    pub async fn add_transaction_local(
        &self,
        recovered: EthPooledTransaction,
    ) -> Result<AddedTransactionOutcome, crate::PoolError> {
        self.pool.add_transaction(TransactionOrigin::Local, recovered).await
    }

    /// Adds external transactions to the pool in one call, one outcome per input in order.
    pub async fn add_raw_transactions_external(
        &self,
        txs: Vec<EthPooledTransaction>,
    ) -> Vec<Result<AddedTransactionOutcome, crate::PoolError>> {
        self.pool.add_transactions(TransactionOrigin::External, txs).await
    }

    /// Admit forwarded transactions and return the hashes the pool rejected as stale.
    ///
    /// Stale means `nonce too low`: the sender already executed that nonce, so the forwarder must
    /// stop re-sending it. Every other rejection (fee caps, pool limits, already-imported) is not
    /// stale: those transactions are still wanted, so they are omitted from the ack and stay
    /// eligible for a later resend.
    pub async fn add_forwarded_txns(&self, txs: Vec<EthPooledTransaction>) -> Vec<TxHash> {
        self.pool
            .add_transactions(TransactionOrigin::External, txs)
            .await
            .into_iter()
            .filter_map(|res| match res {
                Err(err)
                    if matches!(
                        &err.kind,
                        PoolErrorKind::InvalidTransaction(invalid) if invalid.is_nonce_too_low()
                    ) =>
                {
                    Some(err.hash)
                }
                _ => None,
            })
            .collect()
    }

    /// Adds a transaction with local origin and subscribes to its events.
    pub async fn add_transaction_and_subscribe_local(
        &self,
        recovered: EthPooledTransaction,
    ) -> Result<TransactionEvents, crate::EthApiError> {
        Ok(self.pool.add_transaction_and_subscribe(TransactionOrigin::Local, recovered).await?)
    }

    /// Returns the pooled transaction with this hash, if any.
    pub fn get(&self, tx: &TxHash) -> Option<Arc<PoolTxn>> {
        self.pool.get(tx)
    }

    /// Returns the pool size stats.
    pub fn pool_size(&self) -> PoolSize {
        self.pool.pool_size()
    }

    /// Removes a list of transactions from the pool.
    pub fn remove_transactions(&self, txs: Vec<TxHash>) {
        self.pool.remove_transactions(txs);
    }
}

/// The pool's view of the canonical tip.
pub type BlockInfo = RethBlockInfo;

impl TxPool for WorkerTxPool {
    fn best_transactions(&self) -> BestTxns {
        BestTxns { inner: self.pool.best_transactions() }
    }

    fn get_pending_base_fee(&self) -> u64 {
        // TODO(issue 114): compute the next base fee for the whole round; until then the pool
        // seals at the protocol minimum.
        MIN_PROTOCOL_BASE_FEE
    }

    fn remove_eip4844_txs(&mut self, blobs: Vec<TxHash>) {
        self.pool.remove_transactions_and_descendants(blobs.clone());
        self.pool.delete_blobs(blobs);
    }

    fn is_in_flight(&self, tx_hash: &TxHash) -> bool {
        self.in_flight_tracker.is_in_flight(tx_hash)
    }
}

/// An iterator over the best transactions of a pool.
pub struct BestTxns {
    /// The reth iterator this wraps.
    inner: Box<dyn BestTransactions<Item = Arc<PoolTxn>>>,
}

impl std::fmt::Debug for BestTxns {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "BestTxns iterator")
    }
}

impl BestTxns {
    /// Wraps a reth iterator directly; tests only, production goes through [`TxPool`].
    pub fn new_for_test(inner: Box<dyn BestTransactions<Item = Arc<PoolTxn>>>) -> Self {
        Self { inner }
    }
}

impl BestTxns {
    /// Disables live transaction updates from the pool during iteration.
    ///
    /// Without this the iterator keeps receiving new pending transactions while iterating; one
    /// whose predecessor is not in the snapshot starts an independent chain, leaving an
    /// intra-sender nonce gap that fails `nonce_too_high` at execution.
    pub fn no_updates(&mut self) {
        self.inner.no_updates();
    }

    /// Marks the transaction invalid for exceeding the batch gas limit.
    pub fn exceeds_gas_limit(&mut self, pool_tx: &Arc<PoolTxn>, gas_limit: u64) {
        self.inner.mark_invalid(
            pool_tx,
            &InvalidPoolTransactionError::ExceedsGasLimit(pool_tx.gas_limit(), gas_limit),
        );
    }

    /// Marks the transaction invalid for exceeding the batch size limit.
    pub fn max_batch_size(&mut self, pool_tx: &Arc<PoolTxn>, tx_size: usize, max_size: usize) {
        self.inner.mark_invalid(
            pool_tx,
            &InvalidPoolTransactionError::OversizedData { size: tx_size, limit: max_size },
        );
    }

    /// Marks the EIP-4844 transaction invalid; batches carry no blob sidecars.
    pub fn ignore_eip4844(&mut self, pool_tx: &Arc<PoolTxn>) {
        self.inner.mark_invalid(
            pool_tx,
            &InvalidPoolTransactionError::Eip4844(Eip4844PoolTransactionError::NoEip4844Blobs),
        );
    }
}

impl Iterator for BestTxns {
    type Item = Arc<PoolTxn>;

    fn next(&mut self) -> Option<Self::Item> {
        self.inner.next()
    }
}

/// Recovers the signer of EIP-2718 transaction bytes.
pub fn recover_raw_transaction(tx: &[u8]) -> RaylsRethResult<Recovered<TransactionSigned>> {
    let recovered = reth_recover_raw_transaction::<TransactionSigned>(tx)?;
    Ok(recovered)
}

/// Decodes EIP-2718 transaction bytes, verifying the signature but dropping the signer.
pub fn recover_signed_transaction(tx: &[u8]) -> RaylsRethResult<TransactionSigned> {
    let recovered = reth_recover_raw_transaction::<TransactionSigned>(tx)?;
    Ok(recovered.into_inner())
}

/// Recovers EIP-2718 transaction bytes into a pooled transaction.
pub fn recover_pooled_transaction(
    tx: &[u8],
) -> eyre::Result<EthPooledTransaction<TransactionSigned>> {
    let recovered = reth_recover_raw_transaction::<TransactionSigned>(tx)?;
    let pooled = EthPooledTransaction::try_from_consensus(recovered)?;
    Ok(pooled)
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy::{
        consensus::{SignableTransaction as _, TxEip1559, TxEip7702},
        primitives::{Bytes, TxKind},
        signers::{local::PrivateKeySigner, SignerSync as _},
    };
    use reth_evm_ethereum::EthEvmConfig;
    use reth_provider::test_utils::MockEthProvider;
    use reth_transaction_pool::blobstore::InMemoryBlobStore;

    fn pooled(tx: TxEip1559, signer: &PrivateKeySigner) -> EthPooledTransaction {
        let sig = signer.sign_hash_sync(&tx.signature_hash()).unwrap();
        let signed: TransactionSigned = tx.into_signed(sig).into();
        EthPooledTransaction::try_from_consensus(Recovered::new_unchecked(signed, signer.address()))
            .unwrap()
    }

    fn base(nonce: u64) -> TxEip1559 {
        TxEip1559 {
            chain_id: 1,
            nonce,
            gas_limit: 21_000,
            max_fee_per_gas: 2_000_000_000,
            max_priority_fee_per_gas: 1_000_000_000,
            to: TxKind::Call(Address::repeat_byte(0x11)),
            value: U256::from(1),
            ..Default::default()
        }
    }

    /// Every malformed transaction reth's own stateless checks refuse, the RLS copy refuses with
    /// the same error. If a reth upgrade adds a check, add its case here: a tx that passes the
    /// RLS pool but fails in revm is skipped without paying.
    #[test]
    fn rls_stateless_matches_reth() {
        let signer = PrivateKeySigner::random();
        let inner: EthTransactionValidator<_, EthPooledTransaction, _> =
            reth_transaction_pool::validate::EthTransactionValidatorBuilder::new(
                MockEthProvider::default().with_genesis_block(),
                EthEvmConfig::mainnet(),
            )
            .set_shanghai(true)
            .set_prague(true)
            .with_max_tx_input_bytes(64 * 1024)
            .build(InMemoryBlobStore::default());

        let calldata = Bytes::from(vec![0xab; 2048]);
        let mut cases: Vec<(&str, EthPooledTransaction)> = vec![
            ("nonce u64::MAX (EIP-2681)", pooled(base(u64::MAX), &signer)),
            (
                "intrinsic gas too low for the calldata",
                pooled(TxEip1559 { input: calldata.clone(), ..base(0) }, &signer),
            ),
            (
                "tip above the fee cap",
                pooled(TxEip1559 { max_priority_fee_per_gas: 3_000_000_000, ..base(0) }, &signer),
            ),
            (
                "gas limit above the block gas limit",
                pooled(TxEip1559 { gas_limit: inner.block_gas_limit() + 1, ..base(0) }, &signer),
            ),
            (
                "encoded size above the limit",
                pooled(
                    TxEip1559 {
                        input: vec![1; 70 * 1024].into(),
                        gas_limit: 10_000_000,
                        ..base(0)
                    },
                    &signer,
                ),
            ),
            (
                "init code above EIP-3860",
                pooled(
                    TxEip1559 {
                        to: TxKind::Create,
                        input: vec![1; 50_000].into(),
                        gas_limit: 10_000_000,
                        ..base(0)
                    },
                    &signer,
                ),
            ),
        ];
        let empty_auth = TxEip7702 {
            chain_id: 1,
            gas_limit: 50_000,
            max_fee_per_gas: 2_000_000_000,
            max_priority_fee_per_gas: 1_000_000_000,
            to: Address::repeat_byte(0x11),
            ..Default::default()
        };
        let sig = signer.sign_hash_sync(&empty_auth.signature_hash()).unwrap();
        let signed: TransactionSigned = empty_auth.into_signed(sig).into();
        cases.push((
            "EIP-7702 with an empty authorization list",
            EthPooledTransaction::try_from_consensus(Recovered::new_unchecked(
                signed,
                signer.address(),
            ))
            .unwrap(),
        ));

        for (name, tx) in &cases {
            let reth = inner.validate_stateless(TransactionOrigin::External, tx);
            let rls = rls_stateless_checks(&inner, TransactionOrigin::External, tx);
            let (Err(reth), Err(rls)) = (&reth, &rls) else {
                panic!("{name}: reth {reth:?}, RLS {rls:?}; both must refuse");
            };
            assert_eq!(reth.to_string(), rls.to_string(), "{name}");
        }

        // a well-formed tx passes both, so the cases above fail for their own reason
        let ok = pooled(base(0), &signer);
        assert!(inner.validate_stateless(TransactionOrigin::External, &ok).is_ok());
        assert!(rls_stateless_checks(&inner, TransactionOrigin::External, &ok).is_ok());
    }

    /// The minimum tip is scaled to RLS on purpose, so the parity test can't cover it: who is
    /// exempt follows reth's `is_local` (origin, `--txpool.locals`, `--txpool.nolocals`).
    #[test]
    fn rls_minimum_tip_exemption_follows_reth_local_rules() {
        let listed = PrivateKeySigner::random();
        let other = PrivateKeySigner::random();
        let validator = |no_exemptions: bool| {
            reth_transaction_pool::validate::EthTransactionValidatorBuilder::new(
                MockEthProvider::default().with_genesis_block(),
                EthEvmConfig::mainnet(),
            )
            // 1 gwei of USDr tip is 552 gwei of RLS; `base` tips 1 gwei, so it is too low
            .with_minimum_priority_fee(Some(1_000_000_000))
            .with_local_transactions_config(reth_transaction_pool::LocalTransactionConfig {
                no_exemptions,
                local_addresses: [listed.address()].into_iter().collect(),
                propagate_local_transactions: true,
            })
            .build::<EthPooledTransaction, _>(InMemoryBlobStore::default())
        };
        let from_other = pooled(base(0), &other);
        let from_listed = pooled(base(0), &listed);
        let cases = [
            ("External, unlisted sender", TransactionOrigin::External, &from_other, false),
            ("Local (RPC)", TransactionOrigin::Local, &from_other, true),
            ("External, listed sender", TransactionOrigin::External, &from_listed, true),
        ];
        let inner = validator(false);
        for (name, origin, tx, exempt) in &cases {
            let result = rls_stateless_checks(&inner, *origin, tx);
            if *exempt {
                assert!(result.is_ok(), "{name}: {result:?}");
            } else {
                assert!(
                    matches!(result, Err(InvalidPoolTransactionError::PriorityFeeBelowMinimum { minimum_priority_fee })
                        if minimum_priority_fee == 1_000_000_000 * rls_flavour::RLS_PER_USDR),
                    "{name}: {result:?}"
                );
            }
        }
        // an unlisted sender whose tip meets the scaled minimum gets through
        let at_minimum = pooled(
            TxEip1559 {
                max_fee_per_gas: 1_000_000_000 * rls_flavour::RLS_PER_USDR,
                max_priority_fee_per_gas: 1_000_000_000 * rls_flavour::RLS_PER_USDR,
                ..base(0)
            },
            &other,
        );
        assert!(rls_stateless_checks(&inner, TransactionOrigin::External, &at_minimum).is_ok());
        // `--txpool.nolocals`: no one is exempt
        let inner = validator(true);
        for (name, origin, tx, _) in &cases {
            let result = rls_stateless_checks(&inner, *origin, tx);
            assert!(
                matches!(result, Err(InvalidPoolTransactionError::PriorityFeeBelowMinimum { .. })),
                "{name} with no exemptions: {result:?}"
            );
        }
    }
}
