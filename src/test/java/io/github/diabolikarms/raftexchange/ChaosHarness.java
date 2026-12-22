package io.github.diabolikarms.raftexchange;

import io.github.diabolikarms.raftexchange.cluster.Cluster;
import io.github.diabolikarms.raftexchange.exchange.Command;
import io.github.diabolikarms.raftexchange.exchange.ExchangeStateMachine;
import io.github.diabolikarms.raftexchange.exchange.Model;
import io.github.diabolikarms.raftexchange.raft.LogEntry;
import io.github.diabolikarms.raftexchange.raft.RaftNode;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;

/**
 * Deterministic simulation test: one seed drives the network, the timers and the faults.
 * For each seed the harness runs a workload while crashing, restarting and partitioning nodes
 * and dropping messages, then heals everything and checks the Raft safety properties.
 * Any failure prints its seed, and rerunning that seed replays the exact same history.
 */
final class ChaosHarness {

    record Report(long seed, List<String> violations, int submitted, int acknowledged, long elections,
                  long committedEntries, long trades) {
        boolean ok() {
            return violations.isEmpty();
        }
    }

    private ChaosHarness() {
    }

    /** How often each fault happens per 20 ms step. LEADER_CHURN kills leaders constantly to hit rare election races. */
    enum Profile {
        MIXED(0.03, 0.03, 0.015, 0.015, 0.01),
        LEADER_CHURN(0.02, 0.06, 0.005, 0.01, 0.06);

        final double crash;
        final double restart;
        final double isolate;
        final double heal;
        final double crashLeader;

        Profile(double crash, double restart, double isolate, double heal, double crashLeader) {
            this.crash = crash;
            this.restart = restart;
            this.isolate = isolate;
            this.heal = heal;
            this.crashLeader = crashLeader;
        }
    }

    static Report run(long seed, long durationMs) {
        return run(seed, durationMs, Profile.MIXED);
    }

    static Report run(long seed, long durationMs, Profile profile) {
        Cluster cluster = new Cluster(seed, new RaftNode.Config(150, 300, 50, 32), 2, 25, 0.05);
        Random rnd = new Random(seed * 31 + 7);
        List<ExchangeStateMachine.Result> acknowledged = new ArrayList<>();
        int submitted = 0;

        for (long t = 0; t < durationMs; t += 20) {
            double roll = rnd.nextDouble();
            double crashUntil = 0.55 + profile.crash;
            double restartUntil = crashUntil + profile.restart;
            double isolateUntil = restartUntil + profile.isolate;
            double healUntil = isolateUntil + profile.heal;
            double crashLeaderUntil = healUntil + profile.crashLeader;
            if (roll < 0.55) {
                submitted++;
                cluster.submit(randomOrder(rnd, "req-" + submitted, t), 3_000, result -> {
                    if (result instanceof RaftNode.SubmitResult.Applied applied && applied.result() != null) {
                        acknowledged.add((ExchangeStateMachine.Result) applied.result());
                    }
                });
            } else if (roll < crashUntil) {
                int victim = rnd.nextInt(Cluster.SIZE);
                long down = cluster.nodes().stream().filter(n -> !n.alive()).count();
                if (down < 2) {
                    cluster.crash(victim);
                }
            } else if (roll < restartUntil) {
                cluster.restart(rnd.nextInt(Cluster.SIZE));
            } else if (roll < isolateUntil) {
                cluster.isolate(rnd.nextInt(Cluster.SIZE));
            } else if (roll < healUntil) {
                cluster.healAll();
            } else if (roll < crashLeaderUntil) {
                if (cluster.nodes().stream().filter(n -> !n.alive()).count() < 2) {
                    cluster.crashLeader();
                }
            }
            cluster.sim().runFor(20);
        }

        // Stop the chaos and give the cluster time to converge.
        cluster.setDropRate(0);
        cluster.healAll();
        cluster.sim().runFor(8_000);

        List<String> violations = new ArrayList<>();
        if (cluster.electionSafetyViolated()) {
            violations.add("Election safety: two leaders in the same term");
        }
        List<RaftNode> nodes = cluster.nodes();
        RaftNode reference = nodes.get(0);
        for (RaftNode node : nodes) {
            if (!node.alive()) {
                violations.add("Node " + node.id() + " still down after heal");
            }
            if (node.commitIndex() != reference.commitIndex() || node.lastApplied() != reference.lastApplied()) {
                violations.add("Node " + node.id() + " did not converge: commit " + node.commitIndex()
                        + " vs " + reference.commitIndex());
            }
            if (node.stateMachine().fingerprint() != reference.stateMachine().fingerprint()) {
                violations.add("State machine safety: node " + node.id() + " diverged");
            }
            ExchangeStateMachine sm = (ExchangeStateMachine) node.stateMachine();
            if (!sm.booksConsistent()) {
                violations.add("Order book invariant broken on node " + node.id());
            }
        }
        // Log Matching: committed prefixes are identical everywhere.
        List<LogEntry> refLog = reference.logSnapshot();
        for (RaftNode node : nodes) {
            List<LogEntry> log = node.logSnapshot();
            for (int i = 0; i < reference.commitIndex(); i++) {
                if (i >= log.size() || !log.get(i).equals(refLog.get(i))) {
                    violations.add("Log matching: node " + node.id() + " differs at index " + (i + 1));
                    break;
                }
            }
        }
        // Durability: everything a client was told succeeded is in the final state, with the same outcome.
        ExchangeStateMachine finalState = (ExchangeStateMachine) reference.stateMachine();
        for (ExchangeStateMachine.Result ack : acknowledged) {
            ExchangeStateMachine.Result stored = finalState.resultFor(ack.requestId());
            if (stored == null) {
                violations.add("Durability: acknowledged " + ack.requestId() + " is missing");
            } else if (ack.ok() && (stored.order() == null || !stored.order().id().equals(ack.order().id()))) {
                violations.add("Durability: " + ack.requestId() + " changed outcome");
            }
        }
        return new Report(seed, violations, submitted, acknowledged.size(), cluster.elections(),
                reference.commitIndex(), finalState.tradeCount());
    }

    static Command.PlaceOrder randomOrder(Random rnd, String requestId, long timestamp) {
        Model.Instrument instrument = Model.INSTRUMENTS.get(rnd.nextInt(Model.INSTRUMENTS.size()));
        Model.Side side = rnd.nextBoolean() ? Model.Side.BUY : Model.Side.SELL;
        boolean market = rnd.nextDouble() < 0.1;
        long ref = instrument.referencePrice();
        long price = ref + (long) ((rnd.nextDouble() - 0.5) * ref * 0.01);
        return new Command.PlaceOrder(requestId, instrument.symbol(), "sim", side,
                market ? Model.OrderType.MARKET : Model.OrderType.LIMIT, market ? 0 : price,
                1 + rnd.nextInt(20), timestamp);
    }
}
