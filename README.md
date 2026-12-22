# raft-exchange

[![CI](https://github.com/DiabolikArms/raft-exchange/actions/workflows/ci.yml/badge.svg)](https://github.com/DiabolikArms/raft-exchange/actions/workflows/ci.yml)

**A trading engine that survives its own servers crashing.** Five nodes replicate every order through the **Raft consensus algorithm**, implemented from scratch in Java 21 with no consensus library. Each node runs its own copy of a price-time priority **matching engine**. Kill the leader in the middle of trading: the cluster elects a new one within about a second, and no order a client was told succeeded is ever lost.

**Live demo: [raft-exchange.onrender.com](https://raft-exchange.onrender.com)**. Kill the leader, crash or isolate nodes, and watch the elections and the replicas' fingerprints in real time. Free server, so the first load can take up to a minute.

## What makes it hard

| Problem | How it is solved |
| --- | --- |
| Agreeing on one order sequence across 5 machines | Raft leader election and log replication: an entry commits only once a majority stores it |
| Leader crash mid-request | Clients retry with the same `requestId`; the state machine deduplicates, so a retried order is applied exactly once |
| Split brain under network partitions | A leader cut off from the majority can accept writes but can never commit them; it steps down when it rejoins |
| Same input, same output on every node | The matching engine is a deterministic state machine; a running fingerprint proves replicas agree |
| Proving all of the above | **Deterministic simulation testing**: 400 seeded runs of crashes, partitions, dropped and reordered messages per build |

## Testing like distributed databases do

All nodes, timers and network messages run on one discrete-event simulator driven by a seed. That makes a chaos run fully reproducible: a failing seed replays the exact same history, every time. This is the approach FoundationDB and TigerBeetle use.

Each build runs 400 seeded scenarios of 15 simulated seconds each, under two fault profiles (mixed faults, and constant leader churn), with 5% of messages dropped. After every run the harness heals the cluster and checks:

- **Election safety:** never two leaders in the same term
- **Log matching:** committed log prefixes are identical on every node
- **State machine safety:** every node ends with the same order books (equal fingerprints)
- **Durability:** every order a client saw acknowledged is in the final state, with the same outcome
- **Book invariants:** books are never crossed and level totals match their orders

To check that the tests can actually catch bugs, I planted four classic Raft bugs one at a time. Three were caught within 40 seeds; the fourth is explained in the [design notes](docs/DESIGN.md#mutation-testing-the-test-harness).

## Architecture

```
          HTTP / demo page
                │
         ClusterDriver  (one thread, real-time clock)
                │
   ┌─────────── Simulator ───────────┐
   │   Network: delay, drop, partition│
   │  Node0  Node1  Node2  Node3  Node4
   │  Raft   Raft   Raft   Raft   Raft │  term, vote, log (durable)
   │   │      │      │      │      │  │
   │ Exchange state machine per node   │  order books, trades, dedup
   └──────────────────────────────────┘
```

- `raft/` RaftNode: elections, replication, commit rules, crash and restart (about 400 lines)
- `exchange/` order book with price-time priority, and the deterministic state machine
- `sim/` discrete-event simulator and lossy network
- `cluster/` five-node cluster, a retrying client, fault injection, and the real-time driver
- `api/` Javalin HTTP API and the demo page

## API

| Method | Path | What it does |
| --- | --- | --- |
| `POST` | `/api/orders` | Place an order `{symbol, side, type, price, quantity, requestId?}`; returns the log index it committed at |
| `DELETE` | `/api/orders/{id}` | Cancel a resting order |
| `GET` | `/api/orders/{id}` | Order status |
| `GET` | `/api/book/{symbol}` | Book depth and recent trades |
| `GET` | `/api/cluster` | Every node's role, term, log, commit index and fingerprint |
| `POST` | `/api/nodes/{id}/crash`, `/restart`, `/isolate` | Fault injection |
| `POST` | `/api/cluster/crash-leader`, `/api/cluster/heal` | Fault injection |

## Run it

```bash
mvn verify                                # unit tests, failover scenarios, 400 chaos seeds
mvn package && java -jar target/raft-exchange.jar   # then open http://localhost:8080
```

## Design notes

How each Raft rule is implemented, why the state machine is deterministic, and what I would build next: [docs/DESIGN.md](docs/DESIGN.md).

---

Built by [Abhishek Kumar](https://www.linkedin.com/in/abhishek-kumar-5b3513249/). Raft follows [Ongaro and Ousterhout, 2014](https://raft.github.io/raft.pdf).
