package io.github.diabolikarms.raftexchange.sim;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;

/**
 * A simulated network between nodes. Messages arrive after a random delay, can be dropped,
 * and never reach a node that is crashed or cut off by a partition. Delays also mean messages
 * can arrive out of order, which Raft has to tolerate.
 */
public final class Network {

    private final Simulator sim;
    private final Map<Integer, Consumer<Object>> endpoints = new HashMap<>();
    private final Set<Integer> down = new HashSet<>();
    private final Set<Integer> isolated = new HashSet<>();
    private final int minDelayMs;
    private final int maxDelayMs;
    private double dropRate;
    private long sent;
    private long dropped;

    public Network(Simulator sim, int minDelayMs, int maxDelayMs, double dropRate) {
        this.sim = sim;
        this.minDelayMs = minDelayMs;
        this.maxDelayMs = maxDelayMs;
        this.dropRate = dropRate;
    }

    public void register(int nodeId, Consumer<Object> handler) {
        endpoints.put(nodeId, handler);
    }

    public void send(int from, int to, Object message) {
        sent++;
        if (!connected(from, to) || sim.random().nextDouble() < dropRate) {
            dropped++;
            return;
        }
        long delay = minDelayMs + sim.random().nextInt(maxDelayMs - minDelayMs + 1);
        sim.schedule(delay, () -> {
            if (connected(from, to)) {
                endpoints.get(to).accept(message);
            }
        });
    }

    public boolean connected(int a, int b) {
        return !down.contains(a) && !down.contains(b) && !isolated.contains(a) && !isolated.contains(b);
    }

    public void setDown(int nodeId, boolean isDown) {
        if (isDown) {
            down.add(nodeId);
        } else {
            down.remove(nodeId);
        }
    }

    public void isolate(int nodeId) {
        isolated.add(nodeId);
    }

    public void heal() {
        isolated.clear();
    }

    public boolean isIsolated(int nodeId) {
        return isolated.contains(nodeId);
    }

    public void setDropRate(double dropRate) {
        this.dropRate = dropRate;
    }

    public long sent() {
        return sent;
    }

    public long dropped() {
        return dropped;
    }
}
