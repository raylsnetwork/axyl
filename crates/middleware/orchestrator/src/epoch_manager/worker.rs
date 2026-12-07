use crate::{
    engine::ExecutionNode, epoch_manager::types::EpochManager, types::EngineToPrimaryRpc,
    worker::WorkerNode,
};
use eyre::OptionExt;
use rayls_consensus_worker::{WorkerNetwork, WorkerNetworkHandle};
use rayls_execution_evm::chainspec::{RaylsChainHardforks, RaylsHardforks};
use rayls_infrastructure_config::{ConsensusConfig, LibP2pConfig, RaylsDirs};
use rayls_infrastructure_types::{
    gas_accumulator::GasAccumulator, BatchValidation, BlsPublicKey, Database as ReDatabase,
    RaylsSender, TaskSpawner,
};
use std::{collections::HashSet, sync::Arc};
use tracing::{debug, info};

impl<P, DB> EpochManager<P, DB>
where
    P: RaylsDirs + Clone + 'static,
    DB: ReDatabase,
{
    /// Create a [WorkerNode].
    pub(super) async fn spawn_worker_node_components(
        &mut self,
        consensus_config: &ConsensusConfig<DB>,
        engine: &ExecutionNode,
        epoch_task_spawner: TaskSpawner,
        engine_to_primary: EngineToPrimaryRpc<DB>,
        gas_accumulator: GasAccumulator,
    ) -> eyre::Result<WorkerNode<DB>> {
        let initial_epoch = self.initial_epoch;
        // only support one worker for now (with id 0) - otherwise, loop here
        let worker_id = 0;
        let base_fee = gas_accumulator.base_fee(worker_id);

        // update the network handle's task spawner for reporting batches in the epoch
        {
            let network_handle = self
                .worker_network_handle
                .as_mut()
                .ok_or_eyre("worker network handle missing from epoch manager")?;

            network_handle.update_task_spawner(epoch_task_spawner.clone());
            // initialize worker components on startup
            // This will use the new epoch_task_spawner on network_handle.
            if initial_epoch {
                engine
                    .initialize_worker_components(
                        worker_id,
                        network_handle.clone(),
                        engine_to_primary,
                    )
                    .await?;
            } else {
                // We updated our epoch task spawner so make sure worker network tasks are
                // restarted.
                engine.respawn_worker_network_tasks(network_handle.clone()).await;
            }
        }

        let network_handle = self
            .worker_network_handle
            .as_ref()
            .ok_or_eyre("worker network handle missing from epoch manager")?
            .clone();

        let validator = engine
            .new_batch_validator(&worker_id, base_fee, consensus_config.committee().epoch())
            .await;
        // reth's tip, not the recently-executed window: an epoch transition waits for the closing
        // output to execute, and reth's head is set before that wait returns, while the window is
        // filled by another task
        let executed_tip = engine.get_reth_env().await.canonical_tip().number;
        self.spawn_worker_network_for_epoch(
            consensus_config,
            &worker_id,
            validator.clone(),
            epoch_task_spawner,
            &network_handle,
            executed_tip,
        )
        .await?;

        let worker =
            WorkerNode::new(worker_id, consensus_config.clone(), network_handle.clone(), validator);

        Ok(worker)
    }

    /// Create the worker network.
    pub(super) async fn spawn_worker_network_for_epoch(
        &mut self,
        consensus_config: &ConsensusConfig<DB>,
        worker_id: &u16,
        validator: Arc<dyn BatchValidation>,
        epoch_task_spawner: TaskSpawner,
        network_handle: &WorkerNetworkHandle,
        executed_tip: u64,
    ) -> eyre::Result<()> {
        let initial_epoch = self.initial_epoch;
        // get event streams for the worker network handler
        let rx_event_stream = self.worker_event_stream.subscribe();
        debug!(target: "epoch-manager", "spawning worker network for epoch");

        let committee_keys: HashSet<BlsPublicKey> = consensus_config
            .committee()
            .authorities()
            .into_iter()
            .map(|a| *a.protocol_key())
            .collect();
        // Last epoch's members keep a member's share of admitted requests while they finish it.
        let previous_keys: HashSet<BlsPublicKey> = consensus_config
            .previous_committee()
            .map(|previous| previous.keys().iter().copied().collect())
            .unwrap_or_default();

        // Rayls: Always rebuild identity mappings (known_peers, known_peerids) every epoch.
        // This fixes the race condition where gossip arrives before identity mappings exist,
        // causing committee members to be incorrectly banned after restart.
        // Previously only called on initial_epoch, but needed for all epochs to handle restarts.
        network_handle
            .inner_handle()
            .add_bootstrap_peers(
                consensus_config
                    .committee()
                    .bootstrap_servers()
                    .iter()
                    .map(|(k, v)| (*k, v.worker.clone()))
                    .collect(),
            )
            .await?;

        // Before the listeners start, as on the primary: commands are handled in order, so the
        // registered set is in place before the first inbound put can arrive.
        network_handle
            .inner_handle()
            .new_epoch(committee_keys.clone(), previous_keys, self.registered_validators.clone())
            .await?;

        // start listening if the network needs to be initialized
        if initial_epoch {
            let worker_address = Self::parse_listener_address_for_swarm(
                "WORKER_LISTENER_MULTIADDR",
                consensus_config.primary_networkkey(),
                consensus_config.worker_address(),
            )?;
            // Explicit relay reservations, using the worker's own network key for the circuit
            // listen addresses (see the primary's equivalent block).
            let relay_reservations = Self::relay_listen_addresses(
                "WORKER_RELAY_MULTIADDRS",
                consensus_config.worker_networkkey(),
            )?;
            super::network::start_swarm_listeners(
                network_handle.inner_handle(),
                worker_address,
                relay_reservations,
                "WORKER_RELAY_MULTIADDRS",
            )
            .await?;
        }

        let worker_address = consensus_config.worker_address();

        // always attempt to dial peers for the new epoch
        // the network's peer manager will intercept dial attempts for peers that are already
        // connected
        debug!(target: "epoch-manager", ?worker_address, "spawning worker network for epoch");
        for (_, peer) in consensus_config
            .committee()
            .others_primaries_by_id(consensus_config.authority().as_ref().map(|a| a.id()).as_ref())
        {
            Self::dial_peer_bls(
                network_handle.inner_handle().clone(),
                peer,
                epoch_task_spawner.clone(),
            );
        }

        // subscribe to the txn topic while transaction gossip is open; once sender affinity is
        // active nobody honest publishes there, so leave it
        let txn_topic = LibP2pConfig::worker_txn_topic();
        let txn_gossip_open =
            txn_gossip_open(consensus_config.sender_affinity_block(), executed_tip);
        info!(
            target: "epoch-manager::gossipsub",
            ?txn_topic,
            txn_gossip_open,
            "syncing worker txn topic subscription"
        );
        network_handle.sync_txn_topic(txn_gossip_open).await?;

        // Get gossip from committee members about batches.
        // Useful for non-CVVs to prefetch and harmless for CVVs.
        let batch_topic = LibP2pConfig::worker_batch_topic();
        let committee_keys = committee_keys.into_iter().collect::<HashSet<_>>();

        info!(target: "epoch-manager", batch_topic=?batch_topic, committee=?committee_keys, "subscribing to gossip about batches");
        network_handle
            .inner_handle()
            .subscribe_with_publishers(batch_topic.clone(), committee_keys)
            .await?;

        // log worker gossipsub mesh state after subscribing
        let worker_connected =
            network_handle.inner_handle().connected_peer_count().await.unwrap_or(0);
        // past the fork the node has left the txn topic, so its mesh is empty by design
        let mesh_txn = if txn_gossip_open {
            network_handle.inner_handle().mesh_peers(txn_topic).await.map(|p| p.len()).unwrap_or(0)
        } else {
            0
        };
        let mesh_batch = network_handle
            .inner_handle()
            .mesh_peers(batch_topic)
            .await
            .map(|p| p.len())
            .unwrap_or(0);
        info!(target: "epoch-manager::gossipsub",
            worker_connected,
            txn_gossip_open,
            mesh_txn,
            mesh_batch,
            "worker gossipsub mesh state after subscriptions"
        );

        // spawn worker network
        WorkerNetwork::new(
            rx_event_stream,
            network_handle.clone(),
            consensus_config.clone(),
            *worker_id,
            validator,
        )
        .spawn(&epoch_task_spawner);

        Ok(())
    }

    /// Use accumulated gas information to set each workers base fee for the epoch.
    ///
    /// After the EIP-1559 per-block fork: no-op (each block self-adjusts via payload builder).
    /// Before the fork: currently a no-op stub (unchanged from main).
    pub(super) fn adjust_base_fees(&self, gas_accumulator: &GasAccumulator, block_number: u64) {
        // The schedule the CLI boot gate selected (a `--config-file` subnet or the
        // `--network` built-in), carried by the builder.
        let hardforks = RaylsChainHardforks::new(self.builder.profile.schedule());
        if hardforks.is_eip1559_active_at_block(block_number) {
            // per-block EIP-1559 active — base fee is updated per-block by the payload builder
            return;
        }
        for worker_id in 0..gas_accumulator.num_workers() {
            let worker_id = worker_id as u16;
            let (_blocks, _gas_used) = gas_accumulator.get_values(worker_id);
            // Change this base fee to update base fee in batches workers create.
            let _base_fee = gas_accumulator.base_fee(worker_id);
        }
    }
}

/// Whether this node stays on the transaction gossip topic: until the `SenderAffinityLoadBalancing`
/// fork is active at the next block to execute, the point every other fork check uses.
/// `activation` is the fork's block, `None` while it is `Never`. Once the fork is active every
/// forwarder submits directly to a committee member, so no honest node publishes on the topic.
fn txn_gossip_open(activation: Option<u64>, executed_tip: u64) -> bool {
    activation.is_none_or(|block| executed_tip.saturating_add(1) < block)
}

#[cfg(test)]
mod tests {
    use super::txn_gossip_open;

    /// The topic is left against the next block to execute, like every other fork check.
    #[test]
    fn txn_gossip_closes_once_the_fork_is_active_at_the_next_block() {
        assert!(txn_gossip_open(None, 100), "Never: stay on the topic");
        assert!(txn_gossip_open(Some(102), 100), "next block 101 is before activation");
        assert!(!txn_gossip_open(Some(101), 100), "next block 101 is the activation block");
        assert!(!txn_gossip_open(Some(0), 0), "genesis-active");
        assert!(!txn_gossip_open(Some(u64::MAX), u64::MAX), "no overflow at the top");
    }
}
