# Live reproduction: reported-batch flood

This directory reproduces, on a real local network, the issue where one committee member makes
the other validators recover the ECDSA signer of every entry in as many reported batches
(`WorkerRequest::ReportBatch`) as it sends, with no limit on how many validations run at once.

A validator reports each batch it seals to the other members, and each receiver validates the
batch before it votes. Validation recovers the signer of every transaction in parallel on the
global rayon pool, which block execution also uses, and it runs inline in the request's task, so
it also holds an async runtime thread until it ends. The receiver starts one validation per
request, with no cap per member or in total. A forged 10-byte legacy transaction (every field
empty, v=27, r=1, s=1) needs no key, recovers to some signer, and has gas limit 0, so a batch of
about 190,000 copies fits the 2,000,000-byte batch cap and the 2 MiB message cap and passes
validation in full: the sender is never penalized. Only a committee member can send this request.

## The flood hook

The attacker is a validator that sends these requests in a loop. That behaviour lives in
`crates/consensus/worker/src/network/report_flood.rs` and is compiled only with the
`report-flood-hook` cargo feature, so a normal build never contains it. It sends through the
production `WorkerNetworkHandle::report_batch`, so the request is exactly what an honest member
sends, only larger. Each batch carries the current epoch, worker id 0 and a new sequence number,
so its digest is new and the receiver's recent-batch cache never skips it. It is armed per process
by environment:

- `RL_REPORT_FLOOD=1` arms the flood. Unset, the node behaves normally.
- `RL_REPORT_TARGET_ADDRS=<a,b>` lists the execution addresses of the committee members to flood.
- `RL_REPORT_TRIGGER=<path>`: the flood on a target runs only while the file
  `<path>-<target address>` exists, so the script controls the phases.
- `RL_REPORT_CONCURRENCY=<n>` is the number of requests kept in flight per target (default 16).

The hook logs its entry count and request size once, then every 10 s how many requests the target
accepted, refused as busy, answered with an error, let time out, closed unanswered, or failed.

## Run it

From this checkout, with a Rust toolchain, `curl` and `bc` available (`cast` from Foundry is
optional and adds honest transfers):

```
./etc/test/report-batch-flood/run.sh        # impact phases
./etc/test/report-batch-flood/run.sh -c     # honest control
```

The script is self-contained. It builds a release `rayls-network` with
`--features report-flood-hook` (pass `-b` to reuse one), generates keys and genesis for a fresh
local network under `target/report-batch-flood/<timestamp>/`, starts the nodes, drives the
scenario, and stops the processes on exit. It needs no `.env` and no prior setup.

The network is four validators (`f` = 1). Validator 4 is the attacker and runs the hook binary;
validators 1, 2 and 3 are the targets and run the honest binary, which is the same binary unless
`-B` names another one. With `-B` the honest validators can run a different build than the
attacker, for example to check a change on the receiving side against an unchanged attacker. On a
host with 20 or more cores, each target gets 5 dedicated cores, so each runs 3 rayon threads; the
attacker gets the remaining cores. Honest transfers go through validator 1 the whole time.

One window per phase (`-w`, default 120 s):

1. baseline: no flood. Block rate on all four validators.
2. flood v1: validator 1 flooded. Block rate on validators 2 to 4.
3. flood v1+v2+v3: every honest validator flooded. A single faulty member is within `f`, so the
   chain should keep its pace. Block rate on all four validators.
4. attacker stopped: validator 4 is shut down. Block rate on validators 1 to 3.

Each window reports the block rate, every node's CPU, the targets' memory and thread counts, and
the attacker's requests by outcome. With `-c` the attacker is armed with the same binary and
environment but never switched on, and the chain must stay healthy.

A watchdog kills a target whose resident memory passes `-M` MiB (default 16384) or when the host's
available memory drops below `-A` MiB (default 3072), and the report says so. The script also
counts bans and reputation disconnects in the targets' logs: every forged batch is valid, so none
should name the attacker.

## Exit status

- `0`: no target died and the block rate held within 30% of the baseline in every phase. The bug
  is absent, or this was the control run.
- `1`: a target died or the block rate with every honest validator flooded fell below half the
  baseline, and the attacker was never banned. The issue is reproduced.
- `2`: the run could not start or was inconclusive. The work directory holds the logs.

## Unit reproduction

The receiver side is pinned by tests that fail on `main`:

```
cargo test -p rayls-consensus-worker --lib -- network::report_batch_tests
cargo test -p rayls-batch-validator --lib -- reported_batch_tests
```

- `one_members_concurrent_report_validations_are_bounded`: more than 16 reports from one member
  are in validation at once.
- `timed_out_reports_keep_their_slot_until_validation_ends`: more than 16 reports from one member
  are in validation at once, counting those whose request timed out (past libp2p's 10 s timeout).
- `one_member_cannot_take_another_members_report_slots`: a flooding member is not held to a share
  of its own; another member's report must still reach validation while the flood is held.
- `batch_validation_does_not_block_the_async_runtime`: on a single-thread runtime, a timer cannot
  fire while a validation waits for rayon.
- `batch_validation_does_not_queue_on_the_global_rayon_pool`: with every global rayon worker busy,
  validation of a reported batch never finishes.
- `batch_over_the_gas_limit_by_count_is_refused_before_signer_recovery`: a batch with more entries
  than gas limit / 21,000 reaches signer recovery.
