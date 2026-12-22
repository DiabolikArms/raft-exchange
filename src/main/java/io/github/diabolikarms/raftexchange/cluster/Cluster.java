package io.github.diabolikarms.raftexchange.cluster;

import io.github.diabolikarms.raftexchange.exchange.ExchangeStateMachine;
import io.github.diabolikarms.raftexchange.raft.RaftNode;
import io.github.diabolikarms.raftexchange.raft.RaftNode.SubmitResult;
import io.github.diabolikarms.raftexchange.sim.Network;
import io.github.diabolikarms.raftexchange.sim.Simulator;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Consumer;
import java.util.stream.IntStream;

/**
 * Five Raft nodes, the network between them, and a client that retries against whichever node is leader.
 * Everything here runs on the simulator thread.
 */
public final class Cluster {

    public static final int SIZE = 5;
    private static final long CLIENT_ATTEMPT_TIMEOUT_MS = 1_000;
    private static final long CLIENT_RETRY_DELAY_MS = 50;

    public record NodeView(int id, boolean alive, boolean isolated, String role, long term, int leaderId,
                           int logLength, long commitIndex, long lastApplied, String fingerprint) {
    }

    public record ClusterView(long simTimeMs, int leaderId, long leaderTerm, List<NodeView> nodes,
                              List<String> events, boolean replicasAgree, long elections) {
    }

    private final Simulator sim;
    private final Network network;
    private final List<RaftNode> nodes = new ArrayList<>();
    private final Map<Long, Integer> leaderByTerm = new HashMap<>();
    private final Deque<String> events = new ArrayDeque<>();
    private boolean electionSafetyViolated;
    private long elections;

    public Cluster(long seed, RaftNode.Config config, int minDelayMs, int maxDelayMs, double dropRate) {
        this.sim = new Simulator(seed);
        this.network = new Network(sim, minDelayMs, maxDelayMs, dropRate);
        List<Integer> ids = IntStream.range(0, SIZE).boxed().toList();
        RaftNode.Listener listener = new RaftNode.Listener() {
            @Override
            public void onBecameLeader(int nodeId, long term) {
                elections++;
                Integer previous = leaderByTerm.putIfAbsent(term, nodeId);
                if (previous != null && previous != nodeId) {
                    electionSafetyViolated = true;
                }
                event("Node " + nodeId + " elected leader for term " + term);
            }

            @Override
            public void onEvent(String description) {
                event(description);
            }
        };
        for (int id : ids) {
            nodes.add(new RaftNode(id, ids, sim, network, config, ExchangeStateMachine::new, listener));
        }
    }

    /** Timings used by the live demo: slow enough for a person to watch an election happen. */
    public static Cluster forDemo(long seed) {
        return new Cluster(seed, new RaftNode.Config(800, 1_600, 150, 64), 10, 40, 0.0);
    }

    // ------------------------------------------------------------------ client

    /**
     * Submits a command like a real client would: send it to the leader, and if there is no leader,
     * the leader changes, or nothing comes back in time, retry. Retries reuse the same requestId,
     * so a command that did commit under the old leader is not applied twice.
     */
    public void submit(Object command, long timeoutMs, Consumer<SubmitResult> done) {
        boolean[] finished = {false};
        attempt(command, sim.now() + timeoutMs, result -> {
            if (!finished[0]) {
                finished[0] = true;
                done.accept(result);
            }
        });
    }

    private void attempt(Object command, long deadline, Consumer<SubmitResult> done) {
        if (sim.now() > deadline) {
            done.accept(new SubmitResult.NotLeader(-1));
            return;
        }
        Optional<RaftNode> leader = leader();
        if (leader.isEmpty()) {
            sim.schedule(CLIENT_RETRY_DELAY_MS, () -> attempt(command, deadline, done));
            return;
        }
        boolean[] answered = {false};
        leader.get().submit(command, result -> {
            if (answered[0]) {
                return;
            }
            answered[0] = true;
            if (result instanceof SubmitResult.Applied) {
                done.accept(result);
            } else {
                sim.schedule(CLIENT_RETRY_DELAY_MS, () -> attempt(command, deadline, done));
            }
        });
        // An isolated old leader can accept a command it will never commit: give up on it and retry elsewhere.
        sim.schedule(CLIENT_ATTEMPT_TIMEOUT_MS, () -> {
            if (!answered[0]) {
                answered[0] = true;
                attempt(command, deadline, done);
            }
        });
    }

    /** The node a client would talk to: a live node that believes it leads, with the highest term. */
    public Optional<RaftNode> leader() {
        return nodes.stream()
                .filter(n -> n.alive() && n.role() == RaftNode.Role.LEADER)
                .max(Comparator.comparingLong(RaftNode::currentTerm));
    }

    // ------------------------------------------------------------------ fault injection

    public void crash(int nodeId) {
        RaftNode node = nodes.get(nodeId);
        if (node.alive()) {
            network.setDown(nodeId, true);
            node.crash();
        }
    }

    public void restart(int nodeId) {
        RaftNode node = nodes.get(nodeId);
        if (!node.alive()) {
            network.setDown(nodeId, false);
            node.restart();
        }
    }

    public void isolate(int nodeId) {
        network.isolate(nodeId);
        event("Node " + nodeId + " cut off from the network");
    }

    public void healAll() {
        network.heal();
        for (RaftNode node : nodes) {
            restart(node.id());
        }
        event("Network healed, all nodes running");
    }

    public void crashLeader() {
        leader().ifPresent(l -> crash(l.id()));
    }

    public void setDropRate(double dropRate) {
        network.setDropRate(dropRate);
    }

    // ------------------------------------------------------------------ views

    public ClusterView view() {
        List<NodeView> views = nodes.stream().map(n -> new NodeView(n.id(), n.alive(), network.isIsolated(n.id()),
                n.role().name(), n.currentTerm(), n.leaderId(), n.logLength(), n.commitIndex(), n.lastApplied(),
                Long.toHexString(n.stateMachine().fingerprint()))).toList();
        Optional<RaftNode> leader = leader();
        return new ClusterView(sim.now(), leader.map(RaftNode::id).orElse(-1),
                leader.map(RaftNode::currentTerm).orElse(0L), views, List.copyOf(events), replicasAgree(), elections);
    }

    /** Any two live nodes that have applied the same number of entries must have identical state. */
    public boolean replicasAgree() {
        Map<Long, Long> fingerprintAtIndex = new HashMap<>();
        for (RaftNode node : nodes) {
            if (!node.alive()) {
                continue;
            }
            Long existing = fingerprintAtIndex.putIfAbsent(node.lastApplied(), node.stateMachine().fingerprint());
            if (existing != null && existing != node.stateMachine().fingerprint()) {
                return false;
            }
        }
        return true;
    }

    /** The most up-to-date live node, used to serve reads in the demo. */
    public RaftNode mostCaughtUp() {
        return leader().orElseGet(() -> nodes.stream().filter(RaftNode::alive)
                .max(Comparator.comparingLong(RaftNode::lastApplied)).orElse(nodes.get(0)));
    }

    private void event(String text) {
        events.addFirst(String.format("%6.1fs  %s", sim.now() / 1000.0, text));
        while (events.size() > 25) {
            events.removeLast();
        }
    }

    public Simulator sim() {
        return sim;
    }

    public Network network() {
        return network;
    }

    public List<RaftNode> nodes() {
        return nodes;
    }

    public RaftNode node(int id) {
        return nodes.get(id);
    }

    public boolean electionSafetyViolated() {
        return electionSafetyViolated;
    }

    public long elections() {
        return elections;
    }
}
