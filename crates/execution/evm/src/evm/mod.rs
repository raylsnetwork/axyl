//! All types associated with execution Rayls EVM.
//!
//! Heavily inspired by alloy_evm and revm.

use alloy_evm::Database;
use rayls_infrastructure_types::{Address, Bytes, TxKind, ETHEREUM_BLOCK_GAS_LIMIT_56BITS, U256};
use reth_evm::{precompiles::PrecompilesMap, Evm, EvmEnv};
use reth_revm::{
    context::{
        result::{EVMError, HaltReason, ResultAndState},
        BlockEnv, Evm as RevmEvm, TxEnv,
    },
    context_interface::{ContextSetters, ContextTr, JournalTr},
    handler::{instructions::EthInstructions, EthFrame, Handler as _, PrecompileProvider},
    inspector::{InspectorHandler, NoOpInspector},
    interpreter::{interpreter::EthInterpreter, InterpreterResult},
    primitives::hardfork::SpecId,
    Context, Inspector,
};
use std::ops::{Deref, DerefMut};
mod block;
mod config;
mod context;
mod factory;
mod handler;
mod hardforks;
#[cfg(test)]
mod rls_tests;
pub(crate) use block::*;
pub(crate) use config::*;
pub(crate) use context::*;
pub(crate) use factory::*;
pub(crate) use hardforks::apply_activated_migrations;

use crate::{
    evm::handler::{RaylsEvmHandler, RlsGas},
    rls_flavour,
};
use reth_revm::context_interface::result::InvalidTransaction;

/// If `tx` is signed for the RLS chain id, prices its gas in RLS and zeroes the gas price and
/// value revm sees, so the handler can charge both in RLS instead of USDr.
///
/// `simulating` is set for `eth_call` and `eth_estimateGas`, which run without a base fee.
fn rls_gas(
    tx: &mut TxEnv,
    chain_id: u64,
    usdr_base_fee: u64,
    simulating: bool,
) -> Result<Option<RlsGas>, InvalidTransaction> {
    if !rls_flavour::is_rls(tx.chain_id, chain_id) {
        return Ok(None);
    }
    let base_fee = rls_flavour::rls_base_fee(usdr_base_fee);
    // `gas_price` is the max fee per gas for EIP-1559 transactions
    if tx.gas_price < base_fee && !simulating {
        return Err(InvalidTransaction::GasPriceLessThanBasefee);
    }
    // revm cannot see this once the fee fields are zeroed below; same rule as the USDr flavour
    if tx.gas_priority_fee.is_some_and(|tip| tip > tx.gas_price) {
        return Err(InvalidTransaction::PriorityFeeGreaterThanMaxFee);
    }
    let price = match tx.gas_priority_fee {
        Some(tip) => tx.gas_price.min(base_fee.saturating_add(tip)),
        None => tx.gas_price,
    };
    let rls = RlsGas { price, max_fee: tx.gas_price, value: tx.value };
    tx.gas_price = 0;
    tx.gas_priority_fee = tx.gas_priority_fee.map(|_| 0);
    tx.value = U256::ZERO;
    Ok(Some(rls))
}

/// Rayls EVM implementation.
///
/// This is a wrapper type around the `revm` ethereum evm with optional [`Inspector`] (tracing)
/// support. [`Inspector`] support is configurable at runtime because it's part of the underlying
/// [`RevmEvm`] type.
#[expect(missing_debug_implementations)]
pub struct RaylsEvm<DB: Database, I = NoOpInspector, PRECOMPILE = PrecompilesMap> {
    inner: RevmEvm<
        RaylsEvmContext<DB>,
        I,
        EthInstructions<EthInterpreter, RaylsEvmContext<DB>>,
        PRECOMPILE,
        EthFrame,
    >,
    inspect: bool,
    /// Whether the journal is reset after a transaction that fails (the
    /// `JournalResetAfterFailedTx` fork, read for this EVM's block). See [`Evm::transact_raw`].
    reset_journal_after_failed_tx: bool,
}

impl<DB: Database, I, PRECOMPILE> RaylsEvm<DB, I, PRECOMPILE> {
    /// Creates a new Ethereum EVM instance.
    ///
    /// The `inspect` argument determines whether the configured [`Inspector`] of the given
    /// [`RevmEvm`] should be invoked on [`Evm::transact`]. `reset_journal_after_failed_tx` is
    /// whether the `JournalResetAfterFailedTx` fork is active at the EVM's block.
    pub const fn new(
        evm: RevmEvm<
            RaylsEvmContext<DB>,
            I,
            EthInstructions<EthInterpreter, RaylsEvmContext<DB>>,
            PRECOMPILE,
            EthFrame,
        >,
        inspect: bool,
        reset_journal_after_failed_tx: bool,
    ) -> Self {
        Self { inner: evm, inspect, reset_journal_after_failed_tx }
    }

    /// Consumes self and return the inner EVM instance.
    pub fn into_inner(
        self,
    ) -> RevmEvm<
        RaylsEvmContext<DB>,
        I,
        EthInstructions<EthInterpreter, RaylsEvmContext<DB>>,
        PRECOMPILE,
        EthFrame,
    > {
        self.inner
    }

    /// Provides a reference to the EVM context.
    pub const fn ctx(&self) -> &RaylsEvmContext<DB> {
        &self.inner.ctx
    }

    /// Provides a mutable reference to the EVM context.
    pub const fn ctx_mut(&mut self) -> &mut RaylsEvmContext<DB> {
        &mut self.inner.ctx
    }
}

impl<DB: Database, I, PRECOMPILE> Deref for RaylsEvm<DB, I, PRECOMPILE> {
    type Target = RaylsEvmContext<DB>;

    #[inline]
    fn deref(&self) -> &Self::Target {
        self.ctx()
    }
}

impl<DB: Database, I, PRECOMPILE> DerefMut for RaylsEvm<DB, I, PRECOMPILE> {
    #[inline]
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.ctx_mut()
    }
}

// alloy-evm
impl<DB, I, PRECOMPILE> Evm for RaylsEvm<DB, I, PRECOMPILE>
where
    DB: Database,
    I: Inspector<RaylsEvmContext<DB>>,
    PRECOMPILE: PrecompileProvider<RaylsEvmContext<DB>, Output = InterpreterResult>,
{
    type DB = DB;
    type Tx = TxEnv;
    type Error = EVMError<DB::Error>;
    type HaltReason = HaltReason;
    type Spec = SpecId;
    type BlockEnv = BlockEnv;
    type Precompiles = PRECOMPILE;
    type Inspector = I;

    fn block(&self) -> &BlockEnv {
        &self.block
    }

    fn cfg_env(&self) -> &reth_revm::context::CfgEnv<Self::Spec> {
        &self.cfg
    }

    fn chain_id(&self) -> u64 {
        self.cfg.chain_id
    }

    /// Run one transaction and take its state changes out of the journal.
    ///
    /// A transaction that fails here (not valid: a used nonce, not enough balance, ...) leaves
    /// no state changes: revm discards them and raises the journal's transaction id. From the
    /// `JournalResetAfterFailedTx` fork on, the journal is reset after a failed transaction
    /// too, which is what revm's own `transact` does.
    ///
    /// On reth 1.11 (revm 34) the missing reset changed the next transaction that succeeded in
    /// the same block: 2,500 gas more for a second access to an account it loaded as missing,
    /// and a contract it created was not removed by a `SELFDESTRUCT` in that transaction. On
    /// revm 36 and later the result is the same with and without the reset (see the tests), so here
    /// the fork only keeps the code path the same as on the old version.
    fn transact_raw(&mut self, mut tx: Self::Tx) -> Result<ResultAndState, Self::Error> {
        let simulating = self.cfg.disable_base_fee;
        let rls = match rls_gas(&mut tx, self.cfg.chain_id, self.block.basefee, simulating) {
            Ok(rls) => rls,
            Err(err) => return Err(EVMError::Transaction(err)),
        };
        // RLS flavour: CHAINID returns the RLS chain id, and the zero gas price needs no base fee
        // `rls` is only set on a Rayls network, which always has an RLS chain id
        let mut chain_id =
            rls_flavour::rls_chain_id(self.cfg.chain_id).unwrap_or(self.cfg.chain_id);
        let mut basefee = 0;
        if rls.is_some() {
            core::mem::swap(&mut self.cfg.chain_id, &mut chain_id);
            core::mem::swap(&mut self.block.basefee, &mut basefee);
        }

        let mut handler = RaylsEvmHandler::with_rls(rls);
        self.inner.ctx.set_tx(tx);
        let result = if self.inspect {
            handler.inspect_run(&mut self.inner)
        } else {
            handler.run(&mut self.inner)
        };
        let res = match result {
            Ok(result) => {
                let state = self.ctx_mut().journal_mut().finalize();
                Ok(ResultAndState::new(result, state))
            }
            Err(error) => {
                if self.reset_journal_after_failed_tx {
                    // revm has reverted the transaction already; what is left are accounts it
                    // loaded, with no changes
                    let _ = self.ctx_mut().journal_mut().finalize();
                }
                Err(error)
            }
        };

        if rls.is_some() {
            core::mem::swap(&mut self.cfg.chain_id, &mut chain_id);
            core::mem::swap(&mut self.block.basefee, &mut basefee);
        }
        res
    }

    fn transact_system_call(
        &mut self,
        caller: Address,
        contract: Address,
        data: Bytes,
    ) -> Result<ResultAndState, Self::Error> {
        let tx = TxEnv {
            caller,
            kind: TxKind::Call(contract),
            // Explicitly set nonce to 0 so revm does not do any nonce checks
            nonce: 0,
            gas_limit: ETHEREUM_BLOCK_GAS_LIMIT_56BITS,
            value: U256::ZERO,
            data,
            // Setting the gas price to zero enforces that no value is transferred as part of the
            // call, and that the call will not count against the block's gas limit
            gas_price: 0,
            // The chain ID check is not relevant here and is disabled if set to None
            chain_id: None,
            // Setting the gas priority fee to None ensures the effective gas price is derived from
            // the `gas_price` field, which we need to be zero
            gas_priority_fee: None,
            access_list: Default::default(),
            // blob fields can be None for this tx
            blob_hashes: Vec::new(),
            max_fee_per_blob_gas: 0,
            tx_type: 0,
            authorization_list: Default::default(),
        };

        let mut gas_limit = tx.gas_limit;
        let mut basefee = 0;
        let mut disable_nonce_check = true;

        // ensure the block gas limit is >= the tx
        core::mem::swap(&mut self.block.gas_limit, &mut gas_limit);
        // disable the base fee check for this call by setting the base fee to zero
        core::mem::swap(&mut self.block.basefee, &mut basefee);
        // disable the nonce check
        core::mem::swap(&mut self.cfg.disable_nonce_check, &mut disable_nonce_check);

        let res = self.transact(tx);

        // swap back to the previous gas limit
        core::mem::swap(&mut self.block.gas_limit, &mut gas_limit);
        // swap back to the previous base fee
        core::mem::swap(&mut self.block.basefee, &mut basefee);
        // swap back to the previous nonce check flag
        core::mem::swap(&mut self.cfg.disable_nonce_check, &mut disable_nonce_check);

        // NOTE: revm currently marks the caller and block beneficiary accounts as "touched"
        // after the above transact calls, and includes them in the result.
        //
        // System calls are used by Rayls protocol to update more than just the contract.
        res
    }

    fn finish(self) -> (Self::DB, EvmEnv<Self::Spec>) {
        let Context { block: block_env, cfg: cfg_env, journaled_state, .. } = self.inner.ctx;

        (journaled_state.database, EvmEnv { block_env, cfg_env })
    }

    fn set_inspector_enabled(&mut self, enabled: bool) {
        self.inspect = enabled;
    }

    fn components(&self) -> (&Self::DB, &Self::Inspector, &Self::Precompiles) {
        (&self.inner.ctx.journaled_state.database, &self.inner.inspector, &self.inner.precompiles)
    }

    fn components_mut(&mut self) -> (&mut Self::DB, &mut Self::Inspector, &mut Self::Precompiles) {
        (
            &mut self.inner.ctx.journaled_state.database,
            &mut self.inner.inspector,
            &mut self.inner.precompiles,
        )
    }
}

// Add a new impl block AFTER the Evm trait implementation
impl<DB, I, PRECOMPILE> RaylsEvm<DB, I, PRECOMPILE>
where
    DB: Database,
    I: Inspector<RaylsEvmContext<DB>>,
    PRECOMPILE: PrecompileProvider<RaylsEvmContext<DB>, Output = InterpreterResult>,
{
    /// Transact pre-genesis calls.
    pub(crate) fn transact_pre_genesis_create(
        &mut self,
        caller: Address,
        data: Bytes,
    ) -> Result<ResultAndState, EVMError<DB::Error>> {
        let tx = TxEnv {
            caller,
            kind: TxKind::Create,
            // Explicitly set nonce to 0 so revm does not do any nonce checks
            nonce: 0,
            gas_limit: ETHEREUM_BLOCK_GAS_LIMIT_56BITS,
            value: U256::ZERO,
            data,
            // Setting the gas price to zero enforces that no value is transferred as part of the
            // call, and that the call will not count against the block's gas limit
            gas_price: 0,
            // The chain ID check is not relevant here and is disabled if set to None
            chain_id: None,
            // Setting the gas priority fee to None ensures the effective gas price is derived from
            // the `gas_price` field, which we need to be zero
            gas_priority_fee: None,
            access_list: Default::default(),
            // blob fields can be None for this tx
            blob_hashes: Vec::new(),
            max_fee_per_blob_gas: 0,
            tx_type: 0,
            authorization_list: Default::default(),
        };

        let mut gas_limit = tx.gas_limit;
        let mut basefee = 0;
        let mut disable_nonce_check = true;

        // ensure the block gas limit is >= the tx
        core::mem::swap(&mut self.block.gas_limit, &mut gas_limit);
        // disable the base fee check for this call by setting the base fee to zero
        core::mem::swap(&mut self.block.basefee, &mut basefee);
        // disable the nonce check
        core::mem::swap(&mut self.cfg.disable_nonce_check, &mut disable_nonce_check);

        let res = self.transact(tx);

        // swap back to the previous gas limit
        core::mem::swap(&mut self.block.gas_limit, &mut gas_limit);
        // swap back to the previous base fee
        core::mem::swap(&mut self.block.basefee, &mut basefee);
        // swap back to the previous nonce check flag
        core::mem::swap(&mut self.cfg.disable_nonce_check, &mut disable_nonce_check);

        // unlike `Self::transact_system_call`, return the full state
        res
    }

    /// Transact a pre-genesis call (non-create) to an existing contract.
    pub(crate) fn transact_pre_genesis_call(
        &mut self,
        caller: Address,
        to: Address,
        data: Bytes,
    ) -> Result<ResultAndState, EVMError<DB::Error>> {
        let tx = TxEnv {
            caller,
            kind: TxKind::Call(to),
            nonce: 0,
            gas_limit: ETHEREUM_BLOCK_GAS_LIMIT_56BITS,
            value: U256::ZERO,
            data,
            gas_price: 0,
            chain_id: None,
            gas_priority_fee: None,
            access_list: Default::default(),
            blob_hashes: Vec::new(),
            max_fee_per_blob_gas: 0,
            tx_type: 0,
            authorization_list: Default::default(),
        };

        let mut gas_limit = tx.gas_limit;
        let mut basefee = 0;
        let mut disable_nonce_check = true;

        core::mem::swap(&mut self.block.gas_limit, &mut gas_limit);
        core::mem::swap(&mut self.block.basefee, &mut basefee);
        core::mem::swap(&mut self.cfg.disable_nonce_check, &mut disable_nonce_check);

        let res = self.transact(tx);

        core::mem::swap(&mut self.block.gas_limit, &mut gas_limit);
        core::mem::swap(&mut self.block.basefee, &mut basefee);
        core::mem::swap(&mut self.cfg.disable_nonce_check, &mut disable_nonce_check);

        res
    }
}
