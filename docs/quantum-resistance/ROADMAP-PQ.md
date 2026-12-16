# Post-quantum consensus: implementation roadmap

Version 1, 2026-12-15. Author: Boris Astardzhiev.

This document covers the work needed to make Axyl's consensus resistant to
quantum computers: the changes in the order we would implement them, the work
that remains afterwards, and the options for upgrading a running network.

## 1. Why we do this now

Axyl's consensus uses BLS signatures, which a large enough quantum computer
can forge. Validators vote on each other's proposals with BLS. The votes are
merged into one small signature, and that signature makes a block final. The
records that new and returning nodes use to catch up are certified the same
way. An attacker who can forge BLS can therefore forge votes, final blocks and
catch-up records.

In December 2026 the NSA advised owners, operators and vendors of US national
security systems to move to post-quantum cryptography immediately, after AI
companies disclosed new findings that threaten today's cryptography [1]. **AI
may shorten the time we have, so we should not wait until a large quantum
computer exists.** The change will take months to build, review and roll out,
so it has to start well before BLS is broken.

## 2. How consensus works today

Consensus runs in rounds. In every round each validator proposes a header, and
the others check it and vote for it with a BLS signature. Once the proposer has
votes from more than two thirds of the validators (2f+1), it merges them into
one signature. The header with this signature is called a certificate, and the
proposer sends it to everyone.

```mermaid
sequenceDiagram
    autonumber
    participant A
    participant B
    participant C
    participant D
    A->>B: header A1
    A->>C: header A1
    A->>D: header A1
    B-->>A: vote (BLS signature)
    C-->>A: vote (BLS signature)
    D-->>A: vote (BLS signature)
    Note over A: merge 2f+1 votes into one certificate
    A->>B: certificate (gossip)
    A->>C: certificate (gossip)
    A->>D: certificate (gossip)
    Note over B,D: next round: B2, C2, D2 build on A1's certificate
```

Merging signatures is a property of BLS called signature aggregation. The
merged signature has the same size however many validators vote, which keeps
storage and bandwidth low.

## 3. Why the consensus design has to change

We would replace BLS with ML-DSA-44, the smallest variant of the post-quantum
signature standard published by NIST (FIPS 204). An ML-DSA signature is 2,420
bytes, about 50 times larger than a BLS signature, and a public key is 1,312
bytes.

ML-DSA signatures can't be merged, so every certificate would have to carry all
of them separately. If we swapped the signatures and kept the rest of the
design, the numbers would change as follows:

| | Today (BLS) | ML-DSA, same design |
|---|---|---|
| Signatures in one certificate, 9 validators | 48 bytes | 17 KB |
| Signatures in one certificate, 24 validators | 48 bytes | 41 KB |
| Disk growth per year, 9 validators | 14 GB | 4.8 TB |
| Disk growth per year, 24 validators | 36 GB | 31 TB |
| Traffic per validator, 9 validators | 0.7 Mbit/s | 10 Mbit/s |
| Traffic per validator, 24 validators | not measured | about 70 Mbit/s |

The disk figures are calculated for one round per second. In our tests the
network ran 1.3 to 1.9 rounds per second, which increases them by the same
factor. The traffic for 9 validators was measured on a local network with
simulated delay, and the 70 Mbit/s for 24 validators is calculated from it.

Every node has to receive and verify the votes of every certificate, and this
work grows with the square of the number of validators. **The design in this
document solves this by removing the votes. It also stores old blocks without
their signatures, which keeps the disk growth low.**

## 4. The new design

### Headers without votes

In the new design there are no votes and no certificates. In every round each
validator signs its header with ML-DSA and sends it to the others.

```mermaid
sequenceDiagram
    autonumber
    participant A
    participant B
    participant C
    participant D
    A->>B: header A1, signed by A
    A->>C: header A1, signed by A
    A->>D: header A1, signed by A
    B-->>A: received (no signature)
    C-->>A: received (no signature)
    D-->>A: received (no signature)
    Note over B,D: next round: B2, C2, D2 name A1 as a parent
```

A header lists the headers of the previous round that it builds on, called its
parents. A validator only lists headers it has received and checked. Listing a
header therefore acknowledges it, and this counts as a vote.

### When a block becomes final

A leader's header becomes final when headers from more than two thirds of the
validators (2f+1) build on it two rounds later, each through 2f+1 headers of
the round in between. **This takes one extra
round compared with today.**

Here is an example with four validators, where 2f+1 is 3 and A is the leader.
The arrows point from a header to its parents:

```mermaid
flowchart BT
    subgraph R["round R"]
        A1["A1 (leader)"]
    end
    subgraph R1["round R+1: supporters"]
        B2[B2]
        C2[C2]
        D2[D2]
    end
    subgraph R2["round R+2: certifiers"]
        A3[A3]
        B3[B3]
        C3[C3]
    end
    B2 --> A1
    C2 --> A1
    D2 --> A1
    A3 --> B2
    A3 --> C2
    A3 --> D2
    B3 --> B2
    B3 --> C2
    B3 --> D2
    C3 --> B2
    C3 --> C2
    C3 --> D2
```

### What we gain and what it costs

ML-DSA signatures cannot be merged, so with votes every node would have to
check a long list of signatures for every header. **Without votes, each node
checks one signature per header. The work grows linearly with the number of
validators instead of quadratically. The cost is slightly slower finality (due
to the extra round), about a third of a second in local tests.**

| Signatures each node checks per round | One vote per header | This design |
|---|---|---|
| 4 validators | 12 | 4 |
| 9 validators | 63 | 9 |
| 24 validators | 408 | 24 |

**Consensus also needs fewer messages,** because votes and certificates are no
longer sent around.

### Validators that cheat

Without votes, a validator could send different versions of its header to
different peers. Both versions carry its signature, which proves what it did.
The proof is added to the chain, and the validator loses its leader turns and
its rewards for the rest of the epoch.

```mermaid
sequenceDiagram
    participant D as D (misbehaving)
    participant A
    participant B
    D->>A: header D5
    D->>B: header D5' (different contents)
    Note over A: later meets D5' through someone's parent links
    Note over A: holds two versions, both signed by D: proof
    A->>B: next header A6, carrying the proof
    Note over A,B: A6 becomes final, so the proof is in the chain
    Note over A,B: D is out of the leader schedule and earns nothing this epoch
```

### Catching up

A node that was offline starts from a record signed by the committee with
ML-DSA, either the one from the end of an epoch or the latest one near the
head of the chain. It checks the older blocks through their hashes. Old blocks
can therefore be stored without signatures.

This type of design already runs in production on another network.

## 5. Implementation steps

1. **Keys and signatures.** Add ML-DSA-44 to the node and to the key tool. Keys
   and signatures name their scheme, so we can add another one later.
2. **Keys on chain.** Add a contract in which each validator registers its
   ML-DSA key. Operators do this once, when they stake. A validator without a
   key cannot join the committee.
3. **Signed headers.** Replace votes and certificates with signed headers, and
   change the rule for when a block is final. This is the largest step. Nodes
   also need a fast way to request headers they missed, for example after a
   restart.
4. **Penalties.** Detect validators that send two versions of a header, record
   the proof in the chain, and remove their leader turns and rewards for the
   epoch.
5. **Epoch records.** Sign the record at the end of each epoch with ML-DSA. The
   record also lists the ML-DSA keys of the next committee, so a node that
   catches up knows which keys to trust.
6. **Latest block record.** Sign the record near the head of the chain with
   ML-DSA as well.
7. **Storage.** Stop storing the signatures of old blocks.
8. **Network addresses.** Validators publish the address where they can be
   reached. Sign these records with ML-DSA, so that nobody can publish a false
   address for a validator.
9. **Checks and tools.** A validator with a wrong or missing key stops with a
   clear error. The database tools can check the new signatures.
10. **Testing.** Run long tests with restarts, new validators joining and
    validators that cheat.

During the upgrade, the records in steps 5 and 6 also carry a BLS signature,
because some nodes still check BLS. It is removed once all nodes check ML-DSA.

## 6. Expected effects

The figures come from small local networks with four validators and two
observers on one machine, so treat them as indicative.

| Measure | Today | After the change |
|---|---|---|
| **Consensus is quantum secure** | ❌ | ✅ |
| Time until a block is final | 0.42 s | **0.76 s (one extra round)** |
| Rounds per second | 4.6 | 4.9 |
| Traffic sent per validator, headers | 74 KB/s | 99 KB/s |
| Traffic sent per validator, including block announcements | n/a | 224 KB/s (to be reduced, section 7) |
| Consensus database after 15 minutes, observer | 28 MB | 17 MB |
| Consensus database after 15 minutes, validator | 39 MB | 53 MB (recent headers keep signatures) |
| A validator sending two versions of its headers | n/a | one leader turn per epoch, no rewards |

When one validator is restarted repeatedly for many hours, the nodes should
stay in agreement and the other validators should not pause for more than a
few seconds.

## 7. Remaining work

### Our side

- **Less traffic.** Nodes announce each final block with a signature, and this
  more than doubles their traffic. We can sign fewer announcements, or send the
  signature only when someone asks for it.
- **Tests with network delay.** All figures so far come from one machine. We
  need a test with more validators and realistic delays between regions.
- **Changing a key.** A registered key cannot be replaced yet.
- **Smaller signatures.** FN-DSA signatures are about 3.6 times smaller than
  ML-DSA ones. We can add it as a second scheme.
- **Removing BLS.** Remove the BLS signatures after the upgrade. Nodes still
  need to verify BLS for old epoch records, and validators are still identified
  by their BLS key.
- **Other fixes.** Some smaller issues in catch-up and in the handling of
  cheating validators, and replacing the random seed at the end of an epoch,
  which still comes from BLS.
- **Activation.** The changes have to be activated at the same point on all
  nodes.

### Depends on others

- **libp2p**, the networking library, still uses pre-quantum keys and
  encryption. Consensus is safe without it, because the consensus messages
  have their own ML-DSA signatures.
- **Ethereum** has to define a post-quantum transaction type before user
  transactions and USDr authorizations can change.

## 8. Upgrading a running network

Old and new nodes cannot read each other's consensus messages, so all nodes
have to switch at the same point. The end of an epoch is the best moment,
because consensus restarts there anyway. Old blocks do not have to be signed
again.

We see five options:

| # | Option | How | For | Against |
|---|---|---|---|---|
| 1 | One fork | a release that runs both protocols switches at epoch E | one activation | largest single step; both protocols in one binary |
| 2 | Staged forks | one fork per change | small steps that can be observed separately | many activation flags and a long schedule |
| 3 | New chain | snapshot the state and start a new chain from block 0 | no migration code | the chain history is not continued; only for test networks |
| 4 | Records first, then consensus | three activations: the key contract; then records signed with ML-DSA on today's consensus; then the new consensus | the records have run in production before consensus changes | they also have to be built for today's consensus |
| 5 | Coordinated restart | a release stops the network after epoch E-1; everyone installs the new release, which starts epoch E | no binary with both protocols; simple rollback before the first block of epoch E | planned downtime; all operators have to act in the same window |

We recommend option 5 for test networks, because it is the least work. For
mainnet we recommend option 4 if downtime is not acceptable, and option 5 if a
short, announced pause is. In both cases we release the key contract first, so
that validators have time to register their keys.

```mermaid
flowchart LR
    subgraph S4["Option 4: records first, then consensus"]
        direction LR
        F1["release: key contract,<br/>operators register keys"] --> F2["fork at epoch E1:<br/>records signed with ML-DSA,<br/>today's consensus"]
        F2 --> F3["fork at epoch E2:<br/>new consensus"]
    end
    subgraph S5["Option 5: coordinated restart"]
        direction LR
        R0["release: key contract<br/>and a halt after epoch E-1"] --> R1["network halts<br/>after E-1 is certified"]
        R1 --> R2["everyone installs<br/>the new release"]
        R2 --> R3["epoch E starts<br/>on the new consensus"]
    end
```

Nodes that are late download the blocks they missed and then join the new
epoch. We have to test this before the upgrade.

## 9. Risks and open questions

- **Finality.** The extra round may cost more between regions than on one
  machine. We have not measured it yet.
- **Traffic.** We have to reduce the block announcements before the committee
  grows.
- **Size of the change.** We are replacing the core of the consensus, so it
  needs a lot of testing and an external review.
- **Upgrade.** We have to rehearse the upgrade on a test network first.

## References

[1] National Security Agency, "NSA Advises Immediate Transition to
Post-Quantum Cryptography to Protect National Security Systems", press
release, December 2026.
<https://www.nsa.gov/Press-Room/Press-Releases-Statements/Press-Release-View/Article/4662430/nsa-advises-immediate-transition-to-post-quantum-cryptography-to-protect-nation/>
