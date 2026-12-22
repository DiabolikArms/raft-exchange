# Design notes

## Why replicate a matching engine

An exchange cannot run on one machine: if it dies, trading stops and orders in flight are lost. Replicating the *database* is not enough, because the engine's in-memory order book is the real state. The approach here is **state machine replication**: agree on the exact sequence of commands, and have every node apply that sequence to its own deterministic matching engine. If they all start equal and apply the same commands in the same order, they stay equal.

Raft is the agreement layer. The matching engine never knows it is replicated.

## Raft, rule by rule

The implementation follows Figure 2 of the Raft paper. File: `raft/RaftNode.java`.

**State.** `currentTerm`, `votedFor` and the log are durable and survive `crash()`. Commit index, last applied, the state machine and leader bookkeeping are volatile and rebuilt after `restart()`: a restarted node replays its log as it learns the commit index from the leader.

**Elections.** A follower that hears nothing for a random 800 to 1,600 ms (150 to 300 ms in tests) becomes a candidate, increments the term and asks for votes. Randomised timeouts make split votes rare. A node grants a vote only if it has not voted for someone else this term **and** the candidate's log is at least as up to date as its own (higher last term, or same last term and at least as long). The second rule is what guarantees a new leader already has every committed entry.

**Replication.** The leader sends `AppendEntries` with the entry before the new ones (`prevLogIndex`, `prevLogTerm`). A follower accepts only if it has that exact entry, which by induction means the whole prefix matches (the Log Matching Property). On a mismatch it replies with a hint: the first index of the conflicting term. The leader jumps back a whole term at a time instead of one entry per round trip.

**Commit.** The leader commits index N once a majority stores it **and** the entry at N is from the current term. Older entries commit indirectly when a current-term entry after them commits. Every new leader appends a no-op so this happens straight away (section 5.4.2).

**Stale leaders.** Every message carries a term. Seeing a higher term makes any node step down at once. An isolated leader keeps believing it leads, and can append entries, but can never get a majority, so nothing it accepts commits. The client times out, finds the real leader and retries.

**Timers.** The simulator cannot cancel scheduled events, so each election and heartbeat timer carries an epoch number and fires only if the epoch is still current.

## Exactly-once orders

A client can lose the reply even though its order committed: the leader can crash right after committing. Retrying blindly would place the order twice. Every command therefore carries a client-chosen `requestId`. The state machine keeps a map from request id to result. A duplicate entry in the log is applied as a no-op and returns the original result. The map is a bounded LinkedHashMap with oldest-first eviction, which is deterministic, so every node evicts the same ids at the same index.

## Determinism

Everything that affects the book must be identical on every node:

- Order ids are `SYMBOL-logIndex`, so every node names orders the same way
- Timestamps come from the command (set by the client), never from a node's clock
- Matching uses `TreeMap` for price levels and `LinkedHashMap` for time priority, which iterate in a defined order; no `HashMap` iteration affects results
- Validation runs inside the state machine, so every node rejects exactly the same commands

Each node keeps a running FNV-1a fingerprint of everything it applies. Two nodes at the same applied index must have the same fingerprint, and the demo checks this continuously.

## The order book

Bids are a `TreeMap` sorted highest first and asks lowest first, so the best price is always `firstEntry()`. Each price level is a `LinkedHashMap` of orders: FIFO iteration for time priority, O(1) removal by id for cancels. A crossing order walks the opposite side, trading at the resting order's price, until it is filled or the next level no longer crosses. Limit remainders rest; market remainders are cancelled. Prices are integer cents and quantities whole units, so no floating point.

## Deterministic simulation testing

`sim/Simulator.java` is a discrete-event loop: a priority queue of (time, action). Nodes, timers and network deliveries are all events on it, on one thread. `sim/Network.java` adds random delay (so messages reorder), random drops, crashed nodes and partitions. One seed controls every random choice, so a run is a pure function of its seed.

`ChaosHarness` runs a workload for 15 simulated seconds while randomly crashing, restarting, isolating and healing nodes and killing leaders, with 5% message loss. Then it stops the chaos, heals everything, lets the cluster converge, and checks election safety, log matching, state machine safety, durability and book invariants. CI runs 200 seeds under each of two profiles. A 15-second run takes a few milliseconds because no real time passes.

### Mutation testing the test harness

Tests that never fail prove nothing, so I planted four classic Raft bugs one at a time and ran the harness:

| Planted bug | Caught? |
| --- | --- |
| Commit once any 2 nodes have an entry, not a majority | Yes: 15 of 40 seeds lost acknowledged orders |
| Grant votes without the "log at least as up to date" check | Yes: 39 of 40 seeds diverged |
| Vote for more than one candidate per term | Yes: 29 of 40 seeds had two leaders in one term |
| Commit entries from older terms directly (the paper's Figure 8 bug) | No, even over 1,500 seeds with constant leader churn |

The fourth is an interesting result rather than a gap I ignored. Figure 8 needs a new leader to replicate an old-term entry to a majority **without** its own current-term no-op. Here the no-op is appended at election time and ships in the same `AppendEntries` batch as the older entries, so any majority that receives the old entry also receives the no-op, and the dangerous window never opens. The current-term check stays in the code anyway, because the paper requires it and batching is an implementation detail that could change.

## Running it live

The demo runs the same simulated cluster in real time: `ClusterDriver` owns the cluster on one thread and advances the simulated clock with the wall clock. HTTP threads never touch Raft state; they post tasks to the driver's inbox and wait on a future. Faults heal themselves 45 seconds after the last one, so the public demo does not stay broken.

## Limits and what I would build next

- **Real network and disk.** Nodes are in one JVM. The next step is a gRPC transport and a write-ahead log with `fsync` per node, keeping the same `RaftNode` logic.
- **Log compaction.** The log grows forever. Snapshots of the order books plus `InstallSnapshot` would bound it.
- **Linearizable reads.** The demo reads from the leader's applied state, which a deposed leader could serve stale for a moment. ReadIndex or leader leases would fix that.
- **Membership changes.** The cluster is fixed at five; joint consensus would allow adding and removing nodes.
- **Pre-vote.** A node returning from a partition bumps the term and forces a needless election. Pre-vote (thesis section 9.6) avoids that.
