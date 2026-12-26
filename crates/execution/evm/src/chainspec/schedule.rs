//! Per-network Rayls hardfork schedules: which fork activates at which block.
//!
//! # Invariant
//!
//! Each schedule array must contain exactly one entry per [`RaylsHardFork`] variant,
//! in declaration order. Adding a new variant to the enum requires updating all four
//! schedule arrays (`devnet`, `testnet`, `mainnet`, `local`). The test
//! `schedule_matches_declaration_order_for_all_networks` enforces this at runtime.
//!
//! NOTE: `UsdrSupplyCorrection` is scheduled (`Block(...)`) on mainnet;
//! testnet/devnet stay `Never` until an activation block is chosen operationally.
//! Flip a `Never` entry in a schedule below to `ForkCondition::Block(<chosen block>)`
//! when ready. See `crates/execution/evm/src/evm/hardforks/usdr_supply_correction.rs`.

use super::fork::RaylsHardFork;
use rayls_infrastructure_types::RaylsNetwork;
use reth_chainspec::ForkCondition;

/// One entry of a Rayls hardfork schedule: a fork and its activation condition.
///
/// `Ord` compares `fork` first (field declaration order), so sorting a schedule yields fork
/// order regardless of conditions. `RaylsChainHardforks::rayls_fork_activation` relies on
/// this ordering invariant via `binary_search_by` — do not reorder fields.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct ScheduledFork {
    pub fork: RaylsHardFork,
    pub condition: ForkCondition,
}

impl ScheduledFork {
    pub const fn new(fork: RaylsHardFork, condition: ForkCondition) -> Self {
        Self { fork, condition }
    }
}

impl RaylsHardFork {
    /// Devnet hardfork schedule.
    pub const fn devnet() -> [ScheduledFork; RaylsHardFork::VARIANTS.len()] {
        [
            ScheduledFork::new(Self::Eip1559, ForkCondition::Block(0)),
            ScheduledFork::new(Self::BatchDigestV2, ForkCondition::Block(0)),
            ScheduledFork::new(Self::AdminTransfer, ForkCondition::Block(0)),
            ScheduledFork::new(Self::PrecompileGasFix, ForkCondition::Block(0)),
            ScheduledFork::new(Self::RlsStorage, ForkCondition::Block(0)),
            ScheduledFork::new(Self::Tokenomics, ForkCondition::Block(0)),
            ScheduledFork::new(Self::Uups, ForkCondition::Block(0)),
            ScheduledFork::new(Self::Erc20PrecompileBytecode, ForkCondition::Block(1)),
            ScheduledFork::new(Self::TransactionLoadBalancing, ForkCondition::Block(0)),
            ScheduledFork::new(Self::UsdrSupplyCorrection, ForkCondition::Never),
            ScheduledFork::new(Self::EmptyOutputBlock, ForkCondition::Block(0)),
            ScheduledFork::new(Self::DynamicCommitteeSizing, ForkCondition::Block(0)),
            // Never until SRE schedules a concrete devnet activation block.
            ScheduledFork::new(Self::HybridRewards, ForkCondition::Never),
            ScheduledFork::new(Self::OutputSeqNormalization, ForkCondition::Block(0)),
            ScheduledFork::new(Self::SenderAffinityLoadBalancing, ForkCondition::Block(0)),
            ScheduledFork::new(Self::Eip161EmptyAccountGuard, ForkCondition::Block(0)),
            // Never until SRE schedules an activation block: changes epoch-closing block hashes.
            ScheduledFork::new(Self::EpochCloseSeedV2, ForkCondition::Never),
            // Never until SRE schedules an activation block: switches a network request format,
            // and nodes that have not upgraded cannot decode the new one.
            ScheduledFork::new(Self::CertificateFetchEpochV2, ForkCondition::Never),
            // Never until SRE schedules an activation block: changes the state transition for
            // delegate frames into 0x0400, so replaying pre-activation history must keep accepting
            // them.
            ScheduledFork::new(Self::Erc20PrecompileDirectCall, ForkCondition::Never),
            // Never until SRE schedules an activation block, any one after every node runs a
            // release that serves its certified tip.
            ScheduledFork::new(Self::CertifiedTipV1, ForkCondition::Never),
            // Never until SRE schedules an activation block, the same one as on the reth 1.11
            // release: there it changes the gas and the state of the first transaction that
            // succeeds after a skipped one. On this version it changes nothing.
            ScheduledFork::new(Self::JournalResetAfterFailedTx, ForkCondition::Never),
        ]
    }

    /// Testnet hardfork schedule.
    pub const fn testnet() -> [ScheduledFork; RaylsHardFork::VARIANTS.len()] {
        [
            ScheduledFork::new(Self::Eip1559, ForkCondition::Block(281_800)),
            ScheduledFork::new(Self::BatchDigestV2, ForkCondition::Block(560_539)),
            ScheduledFork::new(Self::AdminTransfer, ForkCondition::Block(560_539)),
            ScheduledFork::new(Self::PrecompileGasFix, ForkCondition::Block(900_000)),
            ScheduledFork::new(Self::RlsStorage, ForkCondition::Block(900_000)),
            ScheduledFork::new(Self::Tokenomics, ForkCondition::Block(1_879_000)),
            ScheduledFork::new(Self::Uups, ForkCondition::Block(2_872_000)),
            // Bytecode is already present on testnet
            ScheduledFork::new(Self::Erc20PrecompileBytecode, ForkCondition::Never),
            ScheduledFork::new(Self::TransactionLoadBalancing, ForkCondition::Block(4_386_290)),
            ScheduledFork::new(Self::UsdrSupplyCorrection, ForkCondition::Never),
            ScheduledFork::new(Self::EmptyOutputBlock, ForkCondition::Block(6_663_630)),
            ScheduledFork::new(Self::DynamicCommitteeSizing, ForkCondition::Block(10_934_554)),
            // Never until SRE schedules a concrete testnet activation block.
            ScheduledFork::new(Self::HybridRewards, ForkCondition::Never),
            ScheduledFork::new(Self::OutputSeqNormalization, ForkCondition::Block(17_300_000)),
            ScheduledFork::new(Self::SenderAffinityLoadBalancing, ForkCondition::Block(17_300_000)),
            ScheduledFork::new(Self::Eip161EmptyAccountGuard, ForkCondition::Block(22_075_500)),
            // v1.5.2 forks. Every node must run a release carrying this schedule before this
            // block: EpochCloseSeedV2 changes epoch-closing block hashes, CertificateFetchEpochV2
            // switches to a request format older nodes cannot decode, and
            // Erc20PrecompileDirectCall changes the state transition for delegate frames
            // into 0x0400.
            ScheduledFork::new(Self::EpochCloseSeedV2, ForkCondition::Block(24_525_000)),
            ScheduledFork::new(Self::CertificateFetchEpochV2, ForkCondition::Block(24_525_000)),
            ScheduledFork::new(Self::Erc20PrecompileDirectCall, ForkCondition::Block(24_525_000)),
            // v1.5.4 forks. Every node must run v1.5.4 or later before this block: CertifiedTipV1
            // needs every node to serve its certified tip, and on the reth 1.11 release
            // JournalResetAfterFailedTx changes the gas and the state of the first transaction
            // that succeeds after a skipped one. On this version it changes nothing.
            ScheduledFork::new(Self::CertifiedTipV1, ForkCondition::Block(27_703_500)),
            ScheduledFork::new(Self::JournalResetAfterFailedTx, ForkCondition::Block(27_703_500)),
        ]
    }

    /// Mainnet hardfork schedule.
    pub const fn mainnet() -> [ScheduledFork; RaylsHardFork::VARIANTS.len()] {
        [
            ScheduledFork::new(Self::Eip1559, ForkCondition::Block(0)),
            ScheduledFork::new(Self::BatchDigestV2, ForkCondition::Block(0)),
            ScheduledFork::new(Self::AdminTransfer, ForkCondition::Never),
            ScheduledFork::new(Self::PrecompileGasFix, ForkCondition::Block(0)),
            ScheduledFork::new(Self::RlsStorage, ForkCondition::Never),
            ScheduledFork::new(Self::Tokenomics, ForkCondition::Never),
            ScheduledFork::new(Self::Uups, ForkCondition::Never),
            ScheduledFork::new(Self::Erc20PrecompileBytecode, ForkCondition::Block(893_558)),
            ScheduledFork::new(Self::TransactionLoadBalancing, ForkCondition::Block(893_558)),
            ScheduledFork::new(Self::UsdrSupplyCorrection, ForkCondition::Block(3_569_194)),
            ScheduledFork::new(Self::EmptyOutputBlock, ForkCondition::Block(3_569_194)),
            ScheduledFork::new(Self::DynamicCommitteeSizing, ForkCondition::Block(8_291_010)),
            // Never until SRE schedules a concrete mainnet activation block (the reward-fairness
            // rollout for #633); the in-place migration re-links BlsG1 from the live contract.
            ScheduledFork::new(Self::HybridRewards, ForkCondition::Never),
            ScheduledFork::new(Self::OutputSeqNormalization, ForkCondition::Block(12_231_705)),
            ScheduledFork::new(Self::SenderAffinityLoadBalancing, ForkCondition::Block(12_231_705)),
            ScheduledFork::new(Self::Eip161EmptyAccountGuard, ForkCondition::Block(13_832_605)),
            // v1.5.2 forks. Every node must run a release carrying this schedule before this
            // block: EpochCloseSeedV2 changes epoch-closing block hashes, CertificateFetchEpochV2
            // switches to a request format older nodes cannot decode, and
            // Erc20PrecompileDirectCall changes the state transition for delegate frames
            // into 0x0400.
            ScheduledFork::new(Self::EpochCloseSeedV2, ForkCondition::Block(15_572_000)),
            ScheduledFork::new(Self::CertificateFetchEpochV2, ForkCondition::Block(15_572_000)),
            ScheduledFork::new(Self::Erc20PrecompileDirectCall, ForkCondition::Block(15_572_000)),
            // TODO(mainnet): set the activation block of CertifiedTipV1 and
            // JournalResetAfterFailedTx before this branch is merged into main.
            //
            // Never until SRE schedules an activation block, any one after every node runs a
            // release that serves its certified tip.
            ScheduledFork::new(Self::CertifiedTipV1, ForkCondition::Never),
            // Never until SRE schedules an activation block, the same one as on the reth 1.11
            // release: there it changes the gas and the state of the first transaction that
            // succeeds after a skipped one. On this version it changes nothing.
            ScheduledFork::new(Self::JournalResetAfterFailedTx, ForkCondition::Never),
        ]
    }

    /// Local network hardfork schedule
    pub const fn local() -> [ScheduledFork; RaylsHardFork::VARIANTS.len()] {
        [
            ScheduledFork::new(Self::Eip1559, ForkCondition::Block(0)),
            ScheduledFork::new(Self::BatchDigestV2, ForkCondition::Block(0)),
            ScheduledFork::new(Self::AdminTransfer, ForkCondition::Block(0)),
            ScheduledFork::new(Self::PrecompileGasFix, ForkCondition::Block(0)),
            ScheduledFork::new(Self::RlsStorage, ForkCondition::Block(0)),
            ScheduledFork::new(Self::Tokenomics, ForkCondition::Block(0)),
            ScheduledFork::new(Self::Uups, ForkCondition::Block(0)),
            // One-shot migrations fire when the chain transitions *across* their activation
            // block (parent_number → block_number). A fork set to `Block(0)` is treated as
            // already-active at genesis and the migration body is never executed (see the
            // synthetic_schedule(1000) pattern in `hardforks/mod.rs` tests). To make the
            // STOP-bytecode install actually run on a fresh local chain - which is required
            // for the precompile's TOTAL_SUPPLY slot to survive EIP-161 - this MUST be ≥ 1.
            ScheduledFork::new(Self::Erc20PrecompileBytecode, ForkCondition::Block(1)),
            ScheduledFork::new(Self::TransactionLoadBalancing, ForkCondition::Block(0)),
            ScheduledFork::new(Self::UsdrSupplyCorrection, ForkCondition::Never),
            ScheduledFork::new(Self::EmptyOutputBlock, ForkCondition::Block(0)),
            ScheduledFork::new(Self::DynamicCommitteeSizing, ForkCondition::Block(0)),
            // Block 1 (not 0): genesis deploys the pre-hybrid ConsensusRegistry, and the
            // in-place bytecode-swap migration runs at the first post-genesis block, after
            // which epoch closes use the hybrid `applyIncentives` ABI.
            ScheduledFork::new(Self::HybridRewards, ForkCondition::Block(1)),
            ScheduledFork::new(Self::OutputSeqNormalization, ForkCondition::Block(0)),
            // Real networks stay `Never` until an activation block is chosen operationally.
            ScheduledFork::new(Self::SenderAffinityLoadBalancing, ForkCondition::Block(0)),
            ScheduledFork::new(Self::Eip161EmptyAccountGuard, ForkCondition::Block(0)),
            ScheduledFork::new(Self::EpochCloseSeedV2, ForkCondition::Block(0)),
            ScheduledFork::new(Self::CertificateFetchEpochV2, ForkCondition::Block(0)),
            // Local is ephemeral: activate from genesis so the direct-call guard is exercised.
            ScheduledFork::new(Self::Erc20PrecompileDirectCall, ForkCondition::Block(0)),
            ScheduledFork::new(Self::CertifiedTipV1, ForkCondition::Block(0)),
            ScheduledFork::new(Self::JournalResetAfterFailedTx, ForkCondition::Block(0)),
        ]
    }

    /// Return the hardfork schedule for the given network.
    pub const fn for_network(
        network: RaylsNetwork,
    ) -> [ScheduledFork; RaylsHardFork::VARIANTS.len()] {
        match network {
            RaylsNetwork::Devnet => Self::devnet(),
            RaylsNetwork::Testnet => Self::testnet(),
            RaylsNetwork::Mainnet => Self::mainnet(),
            RaylsNetwork::Local => Self::local(),
        }
    }
}
