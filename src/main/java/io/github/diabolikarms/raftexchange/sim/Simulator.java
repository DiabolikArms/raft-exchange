package io.github.diabolikarms.raftexchange.sim;

import java.util.Comparator;
import java.util.PriorityQueue;
import java.util.Random;

/**
 * A discrete-event simulator: a clock plus a queue of things to run at a given time.
 *
 * <p>Every node, timer and network message in the cluster runs on this one queue, on one thread.
 * Given the same seed, a run is exactly reproducible, which is what makes the chaos tests possible:
 * a failing seed can be replayed and debugged step by step.
 */
public final class Simulator {

    private record Event(long time, long order, Runnable action) {
    }

    private final PriorityQueue<Event> queue = new PriorityQueue<>(
            Comparator.comparingLong(Event::time).thenComparingLong(Event::order));
    private final Random random;
    private long now;
    private long counter;

    public Simulator(long seed) {
        this.random = new Random(seed);
    }

    public long now() {
        return now;
    }

    public Random random() {
        return random;
    }

    public void schedule(long delayMs, Runnable action) {
        queue.add(new Event(now + Math.max(0, delayMs), counter++, action));
    }

    /** Runs every event due up to and including {@code time}, then moves the clock to {@code time}. */
    public void runUntil(long time) {
        while (!queue.isEmpty() && queue.peek().time() <= time) {
            Event event = queue.poll();
            now = event.time();
            event.action().run();
        }
        if (time > now) {
            now = time;
        }
    }

    public void runFor(long millis) {
        runUntil(now + millis);
    }
}
