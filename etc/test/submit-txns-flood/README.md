# Live reproduction: direct `SubmitTxns` flood

This directory reproduces, on a real local network, the issue where any peer that can open a
worker connection makes a node recover the ECDSA signer of every entry in a
`WorkerRequest::SubmitTxns` request, with no limit on the entry count, no penalty, and on the
global rayon pool that batch validation and block execution also use.

An honest forwarder puts at most 2,000 transactions in one submit; the receiver never checks
that. One 2 MiB request holds about 190,000 copies of a forged 10-byte legacy transaction (every
field empty, v=27, r=1, s=1), which needs no key and recovers to some signer, so each copy costs
a full recovery. Snappy compresses the repeats to about 100 KB on the wire. The receiver admits 16
submits at once, but frees a submit's permit when the request ends (libp2p's 10 s request
timeout) while the recovery it started keeps running on a blocking thread, so a peer that lets its
requests time out stacks new recoveries on top of the abandoned ones without bound. Every forged
entry then fails pool admission on a stateless check (gas limit 0), so nothing is pooled and the
attacker pays no gas.

## The flood hook

The attacker is a node that sends these requests in a loop. That behaviour lives in
`crates/consensus/worker/src/network/submit_flood.rs` and is compiled only with the
`submit-flood-hook` cargo feature, so a normal build never contains it. It sends through the
production `WorkerNetworkHandle::submit_txns`, so the request is exactly what an honest forwarder
sends, only longer. It is armed per process by environment:

- `RL_SUBMIT_FLOOD=1` arms the flood. Unset, the node behaves normally.
- `RL_SUBMIT_TARGET_ADDRS=<a,b>` lists the execution addresses of the committee members to flood.
- `RL_SUBMIT_TRIGGER=<path>`: the flood on a target runs only while the file
  `<path>-<target address>` exists, so the script controls the phases.
- `RL_SUBMIT_CONCURRENCY=<n>` is the number of requests kept in flight per target (default 16).

The hook logs its request size and snappy wire size once, then every 10 s how many requests the
target acknowledged, shed ("submit backlog"), let time out, or refused.

## Run it

From this checkout, with a Rust toolchain, `curl` and `bc` available (`cast` from Foundry is
optional and adds honest transfers):

```
./etc/test/submit-txns-flood/run.sh            # impact phases
./etc/test/submit-txns-flood/run.sh -m crash   # flood one validator until it dies
./etc/test/submit-txns-flood/run.sh -c         # honest control (add -m crash for that mode)
```

The script is self-contained. It builds a release `rayls-network` with
`--features submit-flood-hook` (pass `-b` to reuse one), generates keys and genesis for a fresh
local network under `target/submit-txns-flood/<timestamp>/`, starts the nodes, drives the
scenario, and stops the processes on exit. It needs no `.env` and no prior setup.

The network is five validators (`f` = 1) and one observer. The observer is the attacker: it has a
self-generated key and is not in the registry, the committee, or any trusted list. On a host with
20 or more cores, validators 1 and 2 (the targets) get 8 dedicated cores each, the README's
minimum for a validator, so each runs 6 rayon threads; the other nodes share the remaining cores.
Honest transfers go through validator 5 the whole time.

- `impact` (default): one window per phase (`-w`, default 120 s): baseline, flood validator 1,
  flood validators 1 and 2 (more than `f`), then the attacker stopped. Each window reports the
  block rate on validators 3 to 5, every node's CPU, the targets' memory and thread counts, and the
  attacker's requests and upload rate.
- `crash`: a baseline window, then validator 1 flooded alone, one line every 10 s, until it dies
  or `-l` seconds (default 600) pass.
- `-c` (either mode): the attacker is armed with the same binary and environment but never
  switched on. The chain must stay healthy.

The target's memory grows by gigabytes per minute under the flood. A watchdog kills a target
whose resident memory passes `-M` MiB (default 16384) or when the host's available memory drops
below `-A` MiB (default 3072), and the report says so.

## Exit status

- `0`: no target died and the block rate held within 30% of the baseline. The bug is absent or
  fixed, or this was the control run.
- `1`: a target died (stack overflow, or killed by the watchdog for unbounded memory) or the block
  rate fell below half the baseline, and the attacker was never banned. The issue is reproduced.
- `2`: the run could not start or was inconclusive. The work directory holds the logs.

## Unit reproduction

The receiver side is pinned by tests that fail on `main`:

```
cargo test -p rayls-consensus-worker --lib -- network::submit_txns_tests
cargo test -p rayls-batch-validator --lib -- forwarded_txn_recovery_does_not_queue_on_the_global_rayon_pool
```

- `submit_txns_over_the_forwarder_cap_is_refused_before_recovery`: a 190,000-entry submit fits
  the 2 MiB cap and reaches signer recovery whole.
- `timed_out_submits_keep_their_permit_until_recovery_ends`: requests that time out free their
  permits while their recoveries keep running, so more than 16 run at once.
- `forwarded_txn_recovery_does_not_queue_on_the_global_rayon_pool`: with every global rayon
  worker busy, recovery of a forwarded submit never finishes.

The cost of one maximal forged request is measured by an ignored test (about 7 core-seconds in a
release build):

```
cargo test --release -p rayls-batch-validator --lib -- --ignored --nocapture \
  measure_forged_submit_recovery_cost
```
