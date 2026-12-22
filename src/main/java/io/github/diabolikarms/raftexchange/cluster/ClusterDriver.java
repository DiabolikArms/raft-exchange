package io.github.diabolikarms.raftexchange.cluster;

import io.github.diabolikarms.raftexchange.raft.RaftNode.SubmitResult;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.function.Consumer;
import java.util.function.Function;

/**
 * Runs the simulated cluster in real time for the live demo. One thread owns the cluster:
 * HTTP threads never touch it directly, they post tasks to an inbox and wait on a future.
 * The simulated clock follows the wall clock, so a 1-second election timeout takes one real second.
 */
public final class ClusterDriver implements AutoCloseable {

    private static final long AUTO_HEAL_AFTER_MS = 45_000;

    private final Cluster cluster;
    private final ConcurrentLinkedQueue<Runnable> inbox = new ConcurrentLinkedQueue<>();
    private final Thread thread;
    private volatile boolean running = true;
    private long lastFaultAt = -1;

    public ClusterDriver(Cluster cluster) {
        this.cluster = cluster;
        this.thread = new Thread(this::loop, "cluster-driver");
        this.thread.setDaemon(true);
    }

    public ClusterDriver start() {
        thread.start();
        return this;
    }

    private void loop() {
        long startNanos = System.nanoTime();
        while (running) {
            Runnable task;
            while ((task = inbox.poll()) != null) {
                try {
                    task.run();
                } catch (RuntimeException e) {
                    e.printStackTrace();
                }
            }
            long target = (System.nanoTime() - startNanos) / 1_000_000;
            cluster.sim().runUntil(target);
            autoHeal();
            try {
                Thread.sleep(2);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    /** The demo is public: if visitors leave nodes down, put everything back after a while. */
    private void autoHeal() {
        if (lastFaultAt >= 0 && cluster.sim().now() - lastFaultAt > AUTO_HEAL_AFTER_MS) {
            lastFaultAt = -1;
            cluster.healAll();
        }
    }

    /** Runs a read or a quick action on the cluster thread and returns its result. */
    public <T> CompletableFuture<T> call(Function<Cluster, T> action) {
        CompletableFuture<T> future = new CompletableFuture<>();
        inbox.add(() -> {
            try {
                future.complete(action.apply(cluster));
            } catch (RuntimeException e) {
                future.completeExceptionally(e);
            }
        });
        return future;
    }

    /** Runs a fault-injection action and starts the auto-heal timer. */
    public CompletableFuture<Void> fault(Consumer<Cluster> action) {
        return call(c -> {
            action.accept(c);
            lastFaultAt = c.sim().now();
            return null;
        });
    }

    public CompletableFuture<SubmitResult> submit(Object command, long timeoutMs) {
        CompletableFuture<SubmitResult> future = new CompletableFuture<>();
        inbox.add(() -> cluster.submit(command, timeoutMs, future::complete));
        return future;
    }

    @Override
    public void close() {
        running = false;
        thread.interrupt();
    }
}
