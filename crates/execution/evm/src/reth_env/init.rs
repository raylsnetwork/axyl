use crate::{
    evm::{initialize_erc20_precompile, RaylsEvmConfig},
    native_erc20::{Erc20Precompile, Erc20TokenConfig, ERC20_PRECOMPILE_ADDRESS},
    persistence,
    reth_env::{types::set_basefee_address, RethConfig, RethDb, RethEnv},
    traits::RaylsNode,
    NetworkProfile, RaylsChainSpec,
};
use rayls_infrastructure_config::Parameters;
use rayls_infrastructure_types::{Address, BuildMetadata, TaskManager, TaskSpawner, B256};
use rayls_middleware_rewards::RewardsCounter;
use reth::{args::DatadirArgs, builder::NodeConfig, dirs::MaybePlatformPath};
use reth_chainspec::{ChainSpec as RethChainSpec, EthChainSpec};
use reth_config::config::StageConfig;
use reth_consensus::noop::NoopConsensus;
use reth_db::{init_db, tables::StageCheckpoints, transaction::DbTx, Database, DatabaseEnv};
use reth_db_common::init::init_genesis_with_settings;
use reth_downloaders::{bodies::noop::NoopBodiesDownloader, headers::noop::NoopHeaderDownloader};
use reth_engine_primitives::DEFAULT_PERSISTENCE_THRESHOLD;
use reth_engine_tree::tree::{precompile_cache::PrecompileCacheMap, PayloadProcessor};
use reth_node_core::args::{EngineArgs, StorageArgs};
use reth_provider::{
    providers::{BlockchainProvider, RocksDBBuilder, StaticFileProvider},
    BlockNumReader, ChainSpecProvider, DatabaseProviderFactory, ProviderFactory,
    RocksDBProviderFactory, StorageSettingsCache,
};
use reth_prune_types::PruneModes;
use reth_stages::{sets::DefaultStages, PipelineBuilder, PipelineTarget, StageId};
use reth_static_file::StaticFileProducer;
use reth_trie_db::ChangesetCache;
use std::{path::Path, sync::Arc};
use tokio::sync::{oneshot, watch};
use tracing::{debug, error, info, warn};

// Page-size rules and detection shared with the other node database so both stay in sync.
use rayls_infrastructure_utils::mdbx::open_page_size;

impl RethEnv {
    /// Create a new Reth DB.
    /// Break this out so this can be created upfront and used even on a
    /// restart (when catching up for instance).
    ///
    /// This is the one place that opens the execution database for writing. An existing
    /// database in the storage format of reth 1.x gives an error (see `datadir_format`).
    pub fn new_database<P: AsRef<Path>>(
        reth_config: &RethConfig,
        db_path: P,
    ) -> eyre::Result<RethDb> {
        let db_path = db_path.as_ref();
        let mut db_args = reth_config.0.db;
        // reth does not check --db.page-size, so it is checked here for a new datafile.
        db_args.page_size = open_page_size(db_path, db_args.page_size)
            .map_err(|e| eyre::eyre!("invalid --db.page-size: {e}"))?;
        // A datadir in the storage format of reth 1.x is refused here, before `init_db` writes
        // to it. If this early check cannot run, the same check runs right after the open.
        let format_checked =
            crate::reth_env::datadir_format::check_before_open(db_path, db_args.page_size)?;
        let db = init_db(db_path, db_args.database_args())?;
        if !format_checked {
            crate::reth_env::datadir_format::check_open_database(&db, db_path)?;
        }
        match db.stat() {
            Ok(stat) => {
                info!(target: "rayls::reth", path = ?db_path, page_size = stat.page_size(), "opened database")
            }
            Err(err) => {
                warn!(target: "rayls::reth", path = ?db_path, %err, "opened database, but reading its stats failed")
            }
        }
        Ok(Arc::new(db))
    }

    /// Read the chain's executed head the way reth tracks it: the `Finish`
    /// stage checkpoint, committed by the execution writer with each block.
    /// A single keyed read (no provider built) — cheap enough for boot-time
    /// validation.
    pub fn best_block_number<P: AsRef<Path>>(
        reth_config: &RethConfig,
        db_path: P,
    ) -> eyre::Result<u64> {
        let db = Self::new_database(reth_config, db_path)?;
        let tx = db.tx()?;
        let finish = tx.get::<StageCheckpoints>(StageId::Finish.as_str().to_string())?;
        Ok(finish.map(|checkpoint| checkpoint.block_number).unwrap_or(0))
    }

    /// Produce a new wrapped Reth environment with the node's parameter-derived
    /// settings (basefee address, minimum base fee) and the hardfork schedule
    /// the CLI boot gate selected (`profile`).
    ///
    /// The single production construction point: node boot and the offline cold migration both
    /// route through it, so both open the EL with identical wiring (consistency check and unwind
    /// included). A hand-copied open could silently drift and floor cold archival differently
    /// than boot.
    pub async fn new_from_parameters(
        reth_config: &RethConfig,
        parameters: &Parameters,
        profile: &NetworkProfile,
        task_manager: &TaskManager,
        database: RethDb,
        rewards_counter: RewardsCounter,
        build_metadata: &BuildMetadata,
        allow_v1: bool,
    ) -> eyre::Result<Self> {
        Self::new(
            reth_config,
            profile,
            task_manager,
            database,
            parameters.basefee_address,
            rewards_counter,
            build_metadata,
            Some(parameters.min_base_fee),
            allow_v1,
        )
        .await
    }

    /// Produce a new wrapped Reth environment from a config, DB path and task manager.
    ///
    /// This method MUST be called from within a tokio runtime.
    /// It is async to support pipeline-based unwind if database inconsistency is detected.
    pub async fn new(
        reth_config: &RethConfig,
        profile: &NetworkProfile,
        task_manager: &TaskManager,
        database: RethDb,
        basefee_address: Option<Address>,
        rewards_counter: RewardsCounter,
        build_metadata: &BuildMetadata,
        min_base_fee: Option<u64>,
        allow_v1: bool,
    ) -> eyre::Result<Self> {
        let node_config = reth_config.0.clone();
        // The boot gates already verified the profile's chain-id against the datadir's
        // genesis; restate the invariant for in-process callers that skip the gate.
        debug_assert_eq!(
            profile.chain_id,
            node_config.chain.chain().id(),
            "profile chain_id must match the node's chain spec"
        );
        // The schedule the CLI boot gate selected (a `--config-file` subnet or the
        // `--network` built-in). In-process engines that never ran the gate (test
        // utilities, temp chains) pass an empty schedule: no Rayls hardforks.
        let mut builder = RaylsChainSpec::builder(Arc::clone(&node_config.chain))
            .add_rayls_hardforks_by_schedule(profile.schedule());
        if let Some(min_fee) = min_base_fee {
            builder = builder.min_base_fee(min_fee);
        }
        let chain_spec = Arc::new(builder.build());
        let evm_config = RaylsEvmConfig::new(chain_spec.clone(), rewards_counter.clone());
        let task_spawner = task_manager.get_spawner();
        let runtime = crate::reth_env::reth_runtime::build_reth_runtime(task_manager)?;
        let provider_factory = Self::init_provider_factory(
            &node_config,
            chain_spec,
            database.clone(),
            &task_spawner,
            runtime.clone(),
            rewards_counter,
            allow_v1,
        )
        .await?;

        let blockchain_provider = BlockchainProvider::new(provider_factory.clone())?;
        set_basefee_address(basefee_address);

        // Initialize the Native ERC-20 precompile with chain configuration
        let chain_id = node_config.chain.chain_id();
        let erc20_precompile =
            Erc20Precompile::new(Erc20TokenConfig::default(), ERC20_PRECOMPILE_ADDRESS, chain_id);
        if initialize_erc20_precompile(erc20_precompile).is_err() {
            debug!(target: "rayls::execution", "Native ERC-20 precompile already initialized");
        } else {
            info!(target: "rayls::execution", address=?ERC20_PRECOMPILE_ADDRESS, %chain_id, "Initialized Native ERC-20 precompile");
        }

        // initialize deferred persistence
        let last_persisted = blockchain_provider.database_provider_ro()?.best_block_number()?;

        let (persistence_handle, _sync_metrics_tx) =
            persistence::spawn_persistence(provider_factory.clone(), node_config.prune_config());
        let persistence_state =
            Arc::new(parking_lot::Mutex::new(persistence::PersistenceState::new(
                last_persisted,
                node_config.engine.persistence_threshold,
                database.clone(),
            )));

        // start reth execution-layer metrics on a separate endpoint
        if let Some(reth_metrics_socket) = node_config.metrics.prometheus {
            rayls_execution_metrics::start_reth_metrics_server(
                reth_metrics_socket,
                runtime.clone(),
                &provider_factory,
                node_config.datadir().pprof_dumps(),
                "Axyl",
                build_metadata,
            )
            .await?;
        }

        // Build TreeConfig from EngineArgs (converts cross_block_cache_size MB → bytes).
        let tree_config = Self::engine_tree_config(&node_config.engine);

        // Construct the payload processor for concurrent state root computation.
        let payload_processor = Arc::new(parking_lot::Mutex::new(PayloadProcessor::new(
            runtime.clone(),
            evm_config.clone(),
            &tree_config,
            PrecompileCacheMap::default(),
        )));

        Ok(Self {
            node_config,
            blockchain_provider,
            provider_factory,
            evm_config,
            task_spawner,
            reth_runtime: runtime,
            persistence_handle,
            persistence_state,
            payload_processor,
            tree_config,
            ancestor_trie_cache: Arc::new(parking_lot::Mutex::new(None)),
            changeset_cache: ChangesetCache::new(),
            #[cfg(feature = "archive-replay")]
            canonical_root_oracle: Arc::new(std::sync::OnceLock::new()),
            #[cfg(feature = "archive-replay")]
            ancestor_sorted_cache: Arc::new(parking_lot::Mutex::new(None)),
        })
    }

    /// Create a new temp RethEnv using a specified chain spec.
    ///
    /// Raises the process descriptor limit first. Each env pins roughly forty descriptors: reth's
    /// [`StaticFileProvider`] keeps a data and an offsets handle open per segment jar and never
    /// evicts them, on top of MDBX and RocksDB. The node binary raises the limit before launching,
    /// but temp envs skip that path, so a test run inherits the OS default (256 on macOS) and
    /// spends it once a handful run concurrently -- surfacing as `Too many open files` in whichever
    /// test next opens a jar, rather than in the one that exhausted the descriptors.
    pub async fn new_for_temp_chain<P: AsRef<Path>>(
        chain: Arc<RethChainSpec>,
        db_path: P,
        task_manager: &TaskManager,
        rewards: Option<RewardsCounter>,
    ) -> eyre::Result<Self> {
        // Temp chains run without Rayls hardforks; tests that exercise a schedule
        // use [`Self::new_for_temp_chain_with_profile`].
        let profile =
            NetworkProfile { chain_id: chain.chain().id(), hardforks: Default::default() };
        Self::new_for_temp_chain_with_profile(chain, db_path, task_manager, rewards, &profile).await
    }

    /// [`Self::new_for_temp_chain`] with an explicit hardfork schedule, for tests
    /// that exercise a `--config-file` profile end to end.
    pub async fn new_for_temp_chain_with_profile<P: AsRef<Path>>(
        chain: Arc<RethChainSpec>,
        db_path: P,
        task_manager: &TaskManager,
        rewards: Option<RewardsCounter>,
        profile: &NetworkProfile,
    ) -> eyre::Result<Self> {
        fdlimit::raise_fd_limit()?;

        let node_config = NodeConfig {
            datadir: DatadirArgs {
                datadir: MaybePlatformPath::from(db_path.as_ref().to_path_buf()),
                // default static path should resolve to: `DEFAULT_ROOT_DIR/<CHAIN_ID>/static_files`
                static_files_path: None,
                rocksdb_path: None,
                pprof_dumps_path: None,
            },
            chain,
            storage: StorageArgs { v2: true },
            ..NodeConfig::default()
        };
        let reth_config = RethConfig(node_config);
        let database = Self::new_database(&reth_config, db_path)?;
        Self::new(
            &reth_config,
            profile,
            task_manager,
            database,
            None,
            rewards.unwrap_or_default(),
            &BuildMetadata::default(),
            None,
            false,
        )
        .await
    }

    /// Create a RethEnv tailored for archive-replay workloads, anchored at a
    /// rayls datadir. Mirrors [`Self::new_for_temp_chain`] but applies the
    /// selected hardfork schedule, the same `basefee_address` + `min_base_fee`
    /// the production node uses, and selects the v2 storage layout
    /// (`static_files/` + RocksDB) so the rebuilt archive is bit-compatible
    /// with snapshots produced by nodes running `--storage.v2`. Pruning is
    /// DISABLED (default `NodeConfig::default()` has `prune_config() == None`),
    /// producing a full archive.
    ///
    /// `rayls_datadir` is the rayls root, holding `db/` + `static_files/` +
    /// `rocksdb/` as siblings (matching the standard node's layout).
    ///
    /// Raises the descriptor limit like [`Self::new_for_temp_chain`], for a different reason:
    /// `rayls-replay` is its own binary, so it never reaches the node's startup call, and it walks
    /// the whole chain in two datadirs: it writes the archive through this env and reads the
    /// snapshot through a [`SnapshotReader`](crate::reth_env::SnapshotReader). Jars are never
    /// evicted once loaded, so descriptors accumulate with the number of block ranges replayed
    /// rather than with concurrency -- a long rebuild would otherwise run out partway through.
    ///
    /// Only for the datadir that is written. The snapshot must not go through this constructor:
    /// it runs the full node start (consistency check, history heal, unwind), which can change
    /// the datadir.
    #[cfg(feature = "archive-replay")]
    pub async fn new_for_archive_replay<P: AsRef<Path>>(
        chain: Arc<RethChainSpec>,
        rayls_datadir: P,
        task_manager: &TaskManager,
        profile: &NetworkProfile,
        basefee_address: Option<Address>,
        min_base_fee: Option<u64>,
        storage_v2: bool,
        persistence_threshold: Option<u64>,
        rewards_counter: RewardsCounter,
    ) -> eyre::Result<Self> {
        fdlimit::raise_fd_limit()?;

        let rayls_datadir = rayls_datadir.as_ref();
        let db_path = rayls_datadir.join("db");
        let node_config = NodeConfig {
            datadir: DatadirArgs {
                datadir: MaybePlatformPath::from(rayls_datadir.to_path_buf()),
                static_files_path: None,
                rocksdb_path: None,
                pprof_dumps_path: None,
            },
            chain,
            storage: StorageArgs { v2: storage_v2 },
            engine: EngineArgs {
                persistence_threshold: persistence_threshold
                    .unwrap_or(DEFAULT_PERSISTENCE_THRESHOLD),
                // sequential replay re-executes the same txs microseconds later on
                // the same caches, so speculative prewarming is wasted work
                prewarming_disabled: true,
                ..Default::default()
            },
            ..NodeConfig::default()
        };
        let reth_config = RethConfig(node_config);
        let database = Self::new_database(&reth_config, &db_path)?;
        Self::new(
            &reth_config,
            profile,
            task_manager,
            database,
            basefee_address,
            rewards_counter,
            &BuildMetadata::default(),
            min_base_fee,
            true,
        )
        .await
    }

    /// Build reth's `TreeConfig` from the engine arguments, without the persistence threshold.
    ///
    /// reth has a second threshold, the persistence backpressure threshold (default 16), and
    /// `EngineArgs::tree_config` debug-asserts that it is above the persistence threshold. Both
    /// values are only read by reth's engine tree, which we do not run: our own
    /// `PersistenceState` owns the persistence threshold and takes it from the engine arguments
    /// directly. So the config is built with reth's default persistence threshold. A large
    /// `persistence_threshold` (`rayls-replay` uses 512) then cannot trip that assert in a debug
    /// or test build.
    ///
    /// Checked on reth v2.3.0, check again on the next reth upgrade:
    /// - This config is also given to `PayloadProcessor`. Neither it nor the code it starts reads
    ///   the two thresholds. Only `engine/tree/src/tree/mod.rs` does.
    /// - Since reth 2.3 the backpressure threshold is optional and defaults to at least two times
    ///   the persistence threshold, and `tree_config` sets it first. So the assert can only trip
    ///   when `--engine.persistence-backpressure-threshold` is given and is not above the
    ///   persistence threshold. Building the config with the default persistence threshold keeps
    ///   that case out as well.
    pub(crate) fn engine_tree_config(engine: &EngineArgs) -> reth_engine_primitives::TreeConfig {
        EngineArgs { persistence_threshold: DEFAULT_PERSISTENCE_THRESHOLD, ..engine.clone() }
            .tree_config()
    }

    /// Initialize the provider factory with consistency check and auto-repair.
    pub(crate) async fn init_provider_factory(
        node_config: &NodeConfig<RethChainSpec>,
        chain_spec: Arc<RaylsChainSpec>,
        database: Arc<DatabaseEnv>,
        task_spawner: &TaskSpawner,
        runtime: reth_tasks::Runtime,
        rewards_counter: RewardsCounter,
        allow_v1: bool,
    ) -> eyre::Result<ProviderFactory<RaylsNode>> {
        // V1 (plain) storage is no longer supported — forbid it at startup.
        let storage_settings = node_config.storage_settings();
        if !storage_settings.storage_v2 && !allow_v1 {
            eyre::bail!("V1 (plain) storage is no longer supported. Restart with `--storage.v2`.");
        }

        let datadir = node_config.datadir();
        // Wrap ChainSpec in RaylsChainSpec for static base fee
        let rocksdb_provider = RocksDBBuilder::new(datadir.rocksdb())
            .with_default_tables()
            .with_metrics()
            .with_statistics()
            .build()?;
        let mut provider_factory = ProviderFactory::new(
            database,
            chain_spec,
            StaticFileProvider::read_write(datadir.static_files())?,
            rocksdb_provider,
            runtime,
        )?;

        provider_factory.set_storage_settings_cache(storage_settings);

        if let Some(prune_config) = node_config.prune_config() {
            provider_factory = provider_factory.with_prune_modes(prune_config.segments);
        }

        let (rocksdb_unwind, static_file_unwind) = provider_factory.check_consistency()?;

        // heal RocksDB history shards left ahead of MDBX by incomplete snapshot restores
        Self::heal_rocksdb_history_after_snapshot(&provider_factory)?;

        let unwind_block = [rocksdb_unwind, static_file_unwind].into_iter().flatten().min();

        if let Some(target_block) = unwind_block {
            // panic instead of unwinding to block 0
            assert_ne!(
                target_block, 0,
                "A storage consistency check would trigger an unwind to block 0"
            );

            info!(
                target: "rayls::reth",
                target_block,
                "Executing pipeline unwind after failed storage consistency check"
            );

            Self::execute_pipeline_unwind(
                &provider_factory,
                PipelineTarget::Unwind(target_block),
                task_spawner,
                rewards_counter,
            )
            .await?;
        }

        // init_genesis_with_settings writes HashedAccounts/HashedStorages via
        // insert_genesis_hashes and derives the trie via compute_state_root,
        // so no post-init rehashing is needed for v2.
        let genesis_hash = init_genesis_with_settings(&provider_factory, storage_settings)?;
        debug!(target: "rayls::execution", chain=%node_config.chain.chain, ?genesis_hash, "Initialized genesis");

        Ok(provider_factory)
    }

    /// Execute pipeline unwind using reth's DefaultStages with noop downloaders.
    async fn execute_pipeline_unwind(
        provider_factory: &ProviderFactory<RaylsNode>,
        unwind_target: PipelineTarget,
        task_spawner: &TaskSpawner,
        rewards_counter: RewardsCounter,
    ) -> eyre::Result<()> {
        let (_tip_tx, tip_rx) = watch::channel(B256::ZERO);
        let prune_modes = PruneModes::default();
        let stage_config = StageConfig::default();

        // build unwind-only pipeline with noop downloaders
        let pipeline = PipelineBuilder::default()
            .add_stages(DefaultStages::new(
                provider_factory.clone(),
                tip_rx,
                Arc::new(NoopConsensus::default()),
                NoopHeaderDownloader::default(),
                NoopBodiesDownloader::default(),
                RaylsEvmConfig::new(provider_factory.chain_spec(), rewards_counter),
                stage_config,
                prune_modes.clone(),
                None,
            ))
            .build(
                provider_factory.clone(),
                StaticFileProducer::new(provider_factory.clone(), prune_modes),
            );

        // non-critical: completing Ok must not trigger TaskManager shutdown
        let (tx, rx) = oneshot::channel();
        task_spawner.spawn_blocking_future_task("reth-blocking-task", async move {
            let (_, result) = pipeline.run_as_fut(Some(unwind_target)).await;
            let _ = tx.send(result);
        });

        rx.await?.inspect_err(|err| {
            error!(target: "rayls::reth", unwind_target = %unwind_target, %err, "Pipeline unwind failed")
        })?;

        info!(target: "rayls::reth", "Pipeline unwind complete");
        Ok(())
    }

    /// Repair stale RocksDB history indices left by non-atomic snapshot restore.
    ///
    /// Snapshots taken between the RocksDB and MDBX commit phases leave history
    /// shards beyond the canonical tip. Re-execution then panics with `UnsortedInput`
    /// when appending duplicate block numbers to `RoaringTreemap` shards.
    pub(super) fn heal_rocksdb_history_after_snapshot(
        provider_factory: &ProviderFactory<RaylsNode>,
    ) -> eyre::Result<()> {
        let canonical_tip = provider_factory.database_provider_ro()?.last_block_number()?;
        let rocksdb = provider_factory.rocksdb_provider();

        // scan AccountsHistory for shards beyond the canonical tip
        let mut stale_accounts: Vec<Address> = Vec::new();
        {
            let mut last_addr: Option<Address> = None;
            for entry in rocksdb.iter::<reth_db::tables::AccountsHistory>()? {
                let (key, value) = entry?;
                let stale = if key.highest_block_number == u64::MAX {
                    value.max().is_some_and(|m| m > canonical_tip)
                } else {
                    key.highest_block_number > canonical_tip
                };
                if stale && last_addr.as_ref() != Some(&key.key) {
                    stale_accounts.push(key.key);
                    last_addr = Some(key.key);
                }
            }
        }

        // scan StoragesHistory similarly
        let mut stale_storage: Vec<(Address, B256)> = Vec::new();
        {
            let mut last_slot: Option<(Address, B256)> = None;
            for entry in rocksdb.iter::<reth_db::tables::StoragesHistory>()? {
                let (key, value) = entry?;
                let stale = if key.sharded_key.highest_block_number == u64::MAX {
                    value.max().is_some_and(|m| m > canonical_tip)
                } else {
                    key.sharded_key.highest_block_number > canonical_tip
                };
                if stale {
                    let slot = (key.address, key.sharded_key.key);
                    if last_slot.as_ref() != Some(&slot) {
                        stale_storage.push(slot);
                        last_slot = Some(slot);
                    }
                }
            }
        }

        if stale_accounts.is_empty() && stale_storage.is_empty() {
            return Ok(());
        }

        warn!(
            target: "rayls::reth",
            stale_accounts = stale_accounts.len(),
            stale_storage_slots = stale_storage.len(),
            canonical_tip,
            "Healing stale RocksDB history indices from snapshot restore"
        );

        let mut batch = rocksdb.batch();
        for addr in &stale_accounts {
            batch.unwind_account_history_to(*addr, canonical_tip)?;
        }
        for (addr, storage_key) in &stale_storage {
            batch.unwind_storage_history_to(*addr, *storage_key, canonical_tip)?;
        }
        batch.commit()?;

        info!(target: "rayls::reth", "RocksDB history indices healed successfully");
        Ok(())
    }

    /// Prune the saved chain once, the way a node with `--full` prunes it.
    ///
    /// For offline tooling (`rayls-replay --prune-full`). A replay writes a full datadir. A node
    /// with `--full` that starts on it prunes the whole chain in one run, right after its first
    /// saved block and on the thread that saves blocks. That run has no limit and takes minutes
    /// (measured: 6 minutes for 15 million blocks), and no block reaches the disk meanwhile.
    /// Running the same prune here, offline, leaves nothing for the node to do.
    ///
    /// Uses the prune settings of `--full` and reth's pruner with its defaults (no delete limit,
    /// no timeout), the same as the node's persistence service. The provider factory gets the
    /// same prune settings too, as on a node started with `--full`. Call it after the last block
    /// is flushed to disk. Returns the number of pruned entries per segment.
    #[cfg(feature = "archive-replay")]
    pub fn prune_like_full_node(
        &self,
    ) -> eyre::Result<std::collections::BTreeMap<reth_prune::PruneSegment, usize>> {
        use reth_node_core::args::PruningArgs;
        use reth_prune::PrunerBuilder;

        let config = PruningArgs { full: true, ..Default::default() }
            .prune_config(self.node_config.chain.as_ref())
            .ok_or_else(|| eyre::eyre!("--full gives no prune config"))?;
        let tip = self.blockchain_provider.database_provider_ro()?.best_block_number()?;
        // the archive env has no prune settings; a node with `--full` has them on its factory
        let factory = self.provider_factory.clone().with_prune_modes(config.segments.clone());
        let mut pruner = PrunerBuilder::new(config).build_with_provider_factory(factory);

        // the pruner has no limit here, so one run does all the work
        let output = pruner.run(tip)?;
        eyre::ensure!(
            output.progress.is_finished(),
            "the prune did not finish in one run: {:?}",
            output.progress
        );
        Ok(output.segments.iter().map(|(segment, out)| (*segment, out.pruned)).collect())
    }

    /// The segments this datadir was pruned in. Empty for a datadir that was never pruned.
    ///
    /// For offline tooling: the archive env has no prune settings, so it can neither unwind a
    /// pruned datadir nor add blocks to it (it would write the senders of new blocks next to
    /// static files that the prune removed).
    #[cfg(feature = "archive-replay")]
    pub fn pruned_segments(&self) -> eyre::Result<Vec<reth_prune::PruneSegment>> {
        use reth_provider::{DatabaseProviderFactory as _, PruneCheckpointReader as _};
        Ok(self
            .provider_factory
            .database_provider_ro()?
            .get_prune_checkpoints()?
            .into_iter()
            .filter(|(_, checkpoint)| checkpoint.block_number.is_some())
            .map(|(segment, _)| segment)
            .collect())
    }

    /// Unwind the persisted chain down to `target_block`, reverting MDBX, static
    /// files, and RocksDB so a subsequent run resumes from the target.
    ///
    /// For offline tooling: call on a freshly opened env before any block
    /// building, then restart the process. The in-memory canonical state is not
    /// refreshed in place, so the new tip is only observed on the next open.
    #[cfg(feature = "archive-replay")]
    pub async fn unwind_to(
        &self,
        target_block: u64,
        rewards_counter: RewardsCounter,
    ) -> eyre::Result<()> {
        let current_tip = self.last_block_number()?;
        if target_block >= current_tip {
            info!(
                target: "rayls::reth",
                target_block,
                current_tip,
                "unwind target at or above tip; nothing to unwind"
            );
            return Ok(());
        }
        if target_block == 0 {
            return Err(eyre::eyre!("refusing to unwind to block 0; clear the datadir instead"));
        }
        // An unwind needs data that a prune removes (the senders, old change sets). On a pruned
        // datadir it fails in the middle and leaves the datadir broken, so refuse before any
        // write.
        let pruned = self.pruned_segments()?;
        eyre::ensure!(
            pruned.is_empty(),
            "refusing to unwind: this datadir was pruned ({pruned:?}), and an unwind needs the \
             pruned data. Build the datadir again, and prune it only as the last step."
        );
        info!(target: "rayls::reth", target_block, current_tip, "unwinding archive chain");
        Self::execute_pipeline_unwind(
            &self.provider_factory,
            PipelineTarget::Unwind(target_block),
            &self.task_spawner,
            rewards_counter,
        )
        .await?;
        info!(target: "rayls::reth", target_block, "unwind complete");
        Ok(())
    }
}
