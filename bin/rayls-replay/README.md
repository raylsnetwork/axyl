# rayls-replay

Scripted historical replay from a Rayls snapshot into a fresh archive datadir.

`rayls-replay` rebuilds a full (unpruned) execution datadir by re-executing every
block of a snapshot on a clean reth environment. With `--prune-full` it prunes that
datadir at the end, for a node that runs with `--full` (see below). The snapshot's reth datadir is
read as a totally-ordered execution plan; the consensus DB supplies the batch
payloads. Correctness is gated on a per-block state-root match against the
snapshot. On completion the rebuilt datadir is ready to boot via
`rayls-network node` in Observer mode.

## When to use it

- Reconstruct a full-archive node from a pruned snapshot without re-running consensus.
- Reproduce historical state at a specific block for debugging or forensics.
- Validate that a snapshot's execution DB and consensus DB agree end to end.

## How it works

The replay is a single-reader, single-writer pipeline:

- **snapshot reader** (read-only): the authoritative source. Supplies the canonical
  header for every block and the committed close-epoch withdrawals tally. It is not
  a node environment. See [The snapshot is only read](#the-snapshot-is-only-read).
- **archive env** (read-write): the target, a full reth environment. Each block is
  rebuilt on top of the archive's growing state.

```mermaid
sequenceDiagram
    autonumber
    participant Prod as Producer thread
    participant Chan as Bounded channel
    participant Exec as Executor loop
    participant Arch as Archive env
    participant Snap as Snapshot reader

    Note over Prod,Snap: plan derivation, overlaps execution
    loop each window
        Prod->>Snap: read header range
        Prod->>Prod: resolve batches via consensus-DB multi_get
        Prod->>Chan: send plan window (backpressured)
    end

    Note over Exec,Snap: execution, grouped by consensus output_digest
    loop each output group
        Chan->>Exec: recv plan window
        loop each block in group
            Exec->>Arch: build block on the growing state
            Snap-->>Exec: canonical state root (oracle)
            alt incremental root diverges
                Exec->>Arch: re-derive root from leaves (heal)
            end
        end
        Exec->>Arch: finalize output group
    end
```

1. **Plan derivation** (`plan.rs`). A blocking producer thread walks `from..=to`
   in fixed windows. Each window reads the snapshot header range in one call and
   resolves every content block's batch from the consensus DB in a single
   `multi_get`, amortizing transaction setup. Windows are sent over a bounded
   channel, so a slow executor applies backpressure to the producer.

2. **Output-group execution** (`replay.rs`). Blocks are buffered by consensus
   `output_digest` and executed one group at a time, mirroring the live
   orchestrator's per-output finalize. Each block builds on the accumulating
   in-output ancestors, exactly as live execution did.

3. **State-root verification**. Every epoch-boundary block is verified against the
   snapshot's `state_root`; `--verify-every-block` extends this to all blocks.
   A mismatch that the from-leaves heal cannot resolve is reported as a divergence.

4. **From-leaves state-root heal** (`crates/execution/evm` `archive-replay`
   feature). Re-execution can rebuild a same-rooted but non-canonical stored
   trie-node set, which makes the incremental root miscompute. When the
   incremental root disagrees with the snapshot's canonical root, the archive env
   re-derives the root from the hashed leaves over the ancestor overlay, ignoring
   stored trie nodes. The canonical root for each block is served by an oracle
   seeded from the plan headers the producer already read.

5. **Epoch-anchor cross-checks** (`integrity.rs`). Before replay, the consensus
   DB's BFT-committed `EpochRecord` anchors are loaded and the snapshot's own
   execution DB is checked against them, confirming the snapshot is internally
   consistent before it is trusted as the oracle. Each replayed boundary block is
   then checked against its committed anchor.

6. **Rewards** (`rewards.rs`). Pre-`HybridRewards` close-epoch blocks are rebuilt
   with the snapshot's committed leader tally, read from that block's withdrawals
   and staged into a snapshot-backed `RewardsBackend`. Post-fork close blocks need
   per-validator participation rounds, which a block does not preserve; those are
   recomputed by a forward, cursor-bounded walk over the snapshot's consensus DB
   (`BoundedHybridWalker`, same crediting as the live node's walker) and held to the
   block's withdrawals (leader rounds must agree, or the replay aborts as a
   consensus/execution divergence). The live walker iterates `ConsensusBlocks` in
   reverse from the newest row; against a snapshot that runs millions of rows past
   the closing epoch that is a full tail scan per epoch close, so the replay reads
   each epoch's rows exactly once by keyed lookup instead.

## Usage

```sh
rayls-replay \
  --snapshot-datadir /path/to/snapshot \
  --archive-out      /path/to/fresh/archive \
  --network          testnet
```

The snapshot datadir is the rayls root holding `db/`, `static_files/`, `rocksdb/`,
`consensus-db/`, and `genesis/` as siblings. `--archive-out` must not exist yet or
must be empty; reth initializes its EVM DB from genesis.

Full per-block detail is written to `<archive-out>/rayls-replay.log` (honors
`RUST_LOG`). stdout shows calm progress and warnings only.

### The snapshot is only read

The replay does not change the snapshot datadir. This matters most when the
snapshot was written by an older reth version: start-up code from a newer reth
(consistency check, history heal, unwind) can damage it.

- `db/` and `consensus-db/` are opened read-only and exclusive (`MDBX_RDONLY`,
  `MDBX_EXCLUSIVE`). `static_files/` and the consensus cold tier are opened
  read-only. The snapshot's `rocksdb/` is not opened at all.
- Nothing is repaired, unwound or created. No table, no directory, no lock file
  of reth.
- From `db/` and `static_files/` the replay reads only the headers, the
  `BlockWithdrawals` table and the `Finish` stage checkpoint. These have the same
  layout in reth 1.11 and reth 2.0, so a reth 2.0 build can replay a reth 1.11
  snapshot.
- The snapshot tip is the `Finish` checkpoint. Headers above it (a node stopped in
  the middle of a save) are ignored.

What this means when you run it:

- The snapshot must not be in use. On a writable snapshot directory a snapshot
  that a running node holds is refused, and so is a second replay on the same
  snapshot.
- On a read-only mount MDBX works without its lock file. Two replays can then
  read the same snapshot at the same time, which is harmless. The check for a
  running node may not work there either, so make sure no node uses the snapshot.
- A snapshot that needs a repair is refused with an error that names the problem.
  Examples: MDBX needs a recovery (the node was killed, or the files were copied
  from a running node), or the header files end before the last saved block. Fix a
  copy first, for example with `rayls-db-inspect --recover` for the consensus DB.
- `--archive-out` must not be the snapshot datadir or a directory inside it.
- MDBX keeps a lock file, `mdbx.lck`, next to each `mdbx.dat`. It holds no data.
  A read-only open still sets its length (so its change time moves), and creates
  it, empty, if the snapshot came without one.
- On a read-only filesystem (a read-only mount) the replay works with and without
  the lock file, and nothing is touched.
- A snapshot directory that is write-protected by permissions on a writable
  filesystem is a special case: there the lock file must already exist. Put an
  empty `mdbx.lck` next to each `mdbx.dat`.

### Config resolution

`genesis.yaml` and `parameters.yaml` are read from the snapshot datadir
(`<datadir>/genesis/genesis.yaml`, `<datadir>/parameters.yaml`) or from an
explicit `--genesis` / `--parameters` override. Both files must exist — there is
no embedded fallback. The committee is read from the on-chain `ConsensusRegistry`
at the archive tip (as the live node does), so no `committee.yaml` is needed and
committee rotations are tracked.

`--network` selects the baked-in Rayls hardfork schedule the blocks are rebuilt with
(the node's `--network` flag); its chain-id must match the snapshot genesis or
the boot refuses. To replay a network that historically ran a different
schedule, pass `--config-file <PATH> --subnet <NAME>` (the node's network
config file format) instead; the subnet's `chain_id` must match the genesis,
and a subnet may not declare a baked-in network's chain-id (mainnet/testnet
run on `--network`). If the snapshot carries a `schedule-record.yaml` (taken
from a node running the schedule-record boot gate), the selected schedule is
verified against it read-only, and a schedule that moves an already-executed
fork refuses the boot.

### Historical schedules (`--config-file`)

A replay has to apply the schedule the network *actually executed*, block by block.
A baked-in `--chain` profile describes a network's intended schedule, which is not
always what it ran: devnet, for example, was launched with `RAYLS_NETWORK=local` and
followed the local schedule from genesis, so `--chain devnet` diverges at block 1.
`etc/docker-replay/networks.yaml` (shipped in the image at `/etc/rayls/networks.yaml`)
records the historical schedules; select one with
`--config-file /etc/rayls/networks.yaml --subnet devnet` instead of `--chain`.

### Resuming

`--unwind-to <BLOCK>` reverts the archive datadir (MDBX, static files, RocksDB)
down to a target block and exits without replaying. Re-run without the flag to
resume from the unwound tip. Use this to retry a run that diverged partway.

## Flags

| Flag | Default | Description |
| --- | --- | --- |
| `--snapshot-datadir <PATH>` | required | Snapshot rayls datadir (`db/`, `consensus-db/`, `genesis/`). |
| `--archive-out <PATH>` | required | Fresh datadir to rebuild into. Not the snapshot datadir and not inside it. |
| `--consensus-db <PATH>` | `<snapshot>/consensus-db` | Override consensus DB path. |
| `--genesis <PATH>` | `<snapshot>/genesis/genesis.yaml` | Override genesis YAML. Must exist (no embedded fallback). |
| `--parameters <PATH>` | `<snapshot>/parameters.yaml` | Override parameters YAML. Must exist (no embedded fallback). Sets `basefee_address`, critical for state parity. |
| `--network <NETWORK>` | `mainnet` | `mainnet`, `testnet`, `local`, `devnet`. Selects the baked-in hardfork schedule; chain-id must match the genesis. |
| `--config-file <PATH>` | off | Network config file (the node's format); requires `--subnet`, cannot be combined with an explicit `--network`. |
| `--subnet <NAME>` | off | Subnet to select inside `--config-file`; its schedule replaces the `--network` profile. |
| `--from-block <N>` | `1` | First block to replay (inclusive). |
| `--to-block <N>` | snapshot tip | Last block to replay (inclusive). Clamped to the tip. |
| `--unwind-to <BLOCK>` | off | Unwind the archive to this block and exit. |
| `--prune-full` | off | Prune the archive once at the end, the way a node with `--full` does. For a datadir a pruned node will start on. |
| `--verify-every-block` | off | Verify the state root after every block, not just epoch boundaries. |
| `--progress-interval <N>` | `500` | Emit a progress line every N blocks. |
| `--storage-v2 <BOOL>` | `true` | Storage layout of the archive that is written: v2 (`static_files` + RocksDB), as nodes run with `--storage.v2`. |
| `--persistence-threshold <N>` | `512` | Deferred-persistence flush threshold, in blocks. |
| `--log-file <PATH>` | `<archive-out>/rayls-replay.log` | Full async log file. |

## Output

On success the archive datadir contains the rebuilt EVM `db/` plus the snapshot's
consensus and config artifacts (`consensus-db/`, `genesis/`, `parameters.yaml`,
`node-info.yaml`, `node-keys/`, `network-config/`), copied so the datadir is
self-contained for Observer boot.

### A datadir for a pruned node (`--prune-full`)

A replay writes a full datadir. A node with `--full` (a validator) that starts on it prunes the
whole chain in one run, right after its first saved block. That run has no limit, and no block
reaches the disk while it runs. Measured on a laptop: 6 minutes for 15 million blocks and 9
minutes for 25 million.

With `--prune-full` the replay does that prune itself as its last step. The node then starts
with nothing left to prune. Do not use the flag for an archive node or an Observer that must
serve old state: they need the full data.

The prune runs only on a run that reaches the last block. It is one call into reth, so the tool
only logs `still pruning` every 10 seconds, with no counts.

A stop signal (SIGTERM, ctrl-c) cannot interrupt the prune. The prune finishes first, then the
tool exits without the artifact copy. Run it again with the same flags to finish. With Docker,
set a stop timeout longer than the prune (`docker stop -t 1200`): the default of 10 seconds
ends in a kill in the middle of the prune.

A pruned datadir is final for this tool:

- A second run with nothing left to replay works (checked on a pruned mainnet rebuild).
- `--unwind-to` is refused. An unwind needs the pruned data.
- Adding blocks is refused (a newer snapshot, or a higher `--to-block`). The replay would write
  the senders of the new blocks next to static files that the prune removed.

So replay to the block you want first, and prune on that last run. `--prune-full` cannot be
combined with `--unwind-to`.

## Module layout

| Module | Responsibility |
| --- | --- |
| `main.rs` | CLI, tracing setup, env construction, artifact copy. |
| `lib.rs` | Replay loop, prefetch producer, heal-oracle wiring, progress. |
| `plan.rs` | Snapshot header + consensus-batch derivation into `PlanBlock`s. |
| `replay.rs` | Per-output-group block building against the archive env. |
| `integrity.rs` | Consensus epoch-anchor loading and cross-checks. |
| `rewards.rs` | Snapshot-backed `RewardsBackend` serving committed tallies. |
| `epoch.rs` | Committee loading from the on-chain `ConsensusRegistry`. |
| `error.rs` | `ReplayError` surface. |

The archive-specific execution support (`new_for_archive_replay`, `unwind_to`,
the from-leaves heal, the replay accessors, and the read-only `SnapshotReader`) lives in
`crates/execution/evm` behind the off-by-default `archive-replay` feature, so the
live node is unaffected.

## Notes

- The hardfork schedule (`--network` or `--config-file`) and `basefee_address`
  (`parameters.yaml`) must match what the live network used. The chain-id gate
  and the schedule-record cross-check (when the snapshot has a record) surface
  the common cases up front; anything they cannot see still diverges state
  silently at the first affected block. `verify_chainspec_compatibility` checks
  that the archive's genesis block is the snapshot's genesis block.
- Replay is sequential and CPU-bound on execution plus state-root computation;
  speculative prewarming is disabled because it is wasted work here.