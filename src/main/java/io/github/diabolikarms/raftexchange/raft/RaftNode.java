package io.github.diabolikarms.raftexchange.raft;

import io.github.diabolikarms.raftexchange.sim.Network;
import io.github.diabolikarms.raftexchange.sim.Simulator;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * One Raft server, following the paper "In Search of an Understandable Consensus Algorithm"
 * (Ongaro and Ousterhout, 2014).
 *
 * <p>All methods run on the simulator thread, so there is no locking: each node is effectively
 * an actor that handles one message or timer at a time.
 *
 * <p>State is split the way the paper splits it. {@code currentTerm}, {@code votedFor} and the log
 * are durable: they survive {@link #crash()}. Everything else (commit index, the state machine,
 * leader bookkeeping) is volatile and rebuilt after {@link #restart()}.
 */
public final class RaftNode {

    public enum Role { FOLLOWER, CANDIDATE, LEADER }

    public record Config(long electionMinMs, long electionMaxMs, long heartbeatMs, int maxBatch) {
    }

    /** Outcome of a client submission on this node. */
    public sealed interface SubmitResult {
        record Applied(long index, Object result) implements SubmitResult {
        }

        record NotLeader(int leaderHint) implements SubmitResult {
        }
    }

    /** Hooks for observers (the cluster view and the safety checks in tests). */
    public interface Listener {
        void onBecameLeader(int nodeId, long term);

        void onEvent(String description);
    }

    private final int id;
    private final List<Integer> peers;
    private final int clusterSize;
    private final Simulator sim;
    private final Network network;
    private final Config config;
    private final Supplier<StateMachine> stateMachineFactory;
    private final Listener listener;

    // Durable state: survives crashes.
    private long currentTerm;
    private int votedFor = -1;
    private final ArrayList<LogEntry> log = new ArrayList<>();

    // Volatile state: lost on crash.
    private boolean alive = true;
    private Role role = Role.FOLLOWER;
    private int leaderId = -1;
    private long commitIndex;
    private long lastApplied;
    private StateMachine stateMachine;
    private final Map<Integer, Long> nextIndex = new HashMap<>();
    private final Map<Integer, Long> matchIndex = new HashMap<>();
    private final Set<Integer> votes = new HashSet<>();
    private final Map<Long, Consumer<SubmitResult>> pending = new HashMap<>();

    // Timers cannot be cancelled in the simulator, so each timer carries an epoch and fires only if still current.
    private long electionEpoch;
    private long heartbeatEpoch;

    public RaftNode(int id, List<Integer> allNodeIds, Simulator sim, Network network, Config config,
                    Supplier<StateMachine> stateMachineFactory, Listener listener) {
        this.id = id;
        this.peers = allNodeIds.stream().filter(n -> n != id).toList();
        this.clusterSize = allNodeIds.size();
        this.sim = sim;
        this.network = network;
        this.config = config;
        this.stateMachineFactory = stateMachineFactory;
        this.listener = listener;
        this.stateMachine = stateMachineFactory.get();
        network.register(id, message -> receive((Message) message));
        resetElectionTimer();
    }

    // ------------------------------------------------------------------ client API

    /** Appends a command if this node is the leader. The callback fires once the entry is committed and applied. */
    public void submit(Object command, Consumer<SubmitResult> callback) {
        if (!alive || role != Role.LEADER) {
            callback.accept(new SubmitResult.NotLeader(leaderId));
            return;
        }
        log.add(new LogEntry(currentTerm, command));
        pending.put(lastIndex(), callback);
        broadcastAppend();
        advanceCommitIndex();
    }

    // ------------------------------------------------------------------ fault injection

    public void crash() {
        alive = false;
        role = Role.FOLLOWER;
        leaderId = -1;
        electionEpoch++;
        heartbeatEpoch++;
        failPending();
        votes.clear();
        nextIndex.clear();
        matchIndex.clear();
        commitIndex = 0;
        lastApplied = 0;
        stateMachine = stateMachineFactory.get();
        listener.onEvent("Node " + id + " crashed");
    }

    public void restart() {
        if (alive) {
            return;
        }
        alive = true;
        listener.onEvent("Node " + id + " restarted with " + log.size() + " log entries on disk");
        resetElectionTimer();
    }

    // ------------------------------------------------------------------ message handling

    void receive(Message message) {
        if (!alive) {
            return;
        }
        if (message.term() > currentTerm) {
            becomeFollower(message.term(), -1);
        }
        switch (message) {
            case Message.RequestVote m -> onRequestVote(m);
            case Message.VoteReply m -> onVoteReply(m);
            case Message.AppendEntries m -> onAppendEntries(m);
            case Message.AppendReply m -> onAppendReply(m);
        }
    }

    private void onRequestVote(Message.RequestVote m) {
        boolean candidateUpToDate = m.lastLogTerm() > lastTerm()
                || (m.lastLogTerm() == lastTerm() && m.lastLogIndex() >= lastIndex());
        boolean grant = m.term() == currentTerm
                && (votedFor == -1 || votedFor == m.from())
                && candidateUpToDate;
        if (grant) {
            votedFor = m.from();
            resetElectionTimer();
        }
        network.send(id, m.from(), new Message.VoteReply(id, currentTerm, grant));
    }

    private void onVoteReply(Message.VoteReply m) {
        if (role != Role.CANDIDATE || m.term() != currentTerm || !m.granted()) {
            return;
        }
        votes.add(m.from());
        if (votes.size() * 2 > clusterSize) {
            becomeLeader();
        }
    }

    private void onAppendEntries(Message.AppendEntries m) {
        if (m.term() < currentTerm) {
            network.send(id, m.from(), new Message.AppendReply(id, currentTerm, false, 0, 0));
            return;
        }
        // Same term: a valid leader exists, so a candidate steps back down.
        if (role != Role.FOLLOWER) {
            role = Role.FOLLOWER;
            heartbeatEpoch++;
        }
        leaderId = m.from();
        resetElectionTimer();

        long prev = m.prevLogIndex();
        if (prev > lastIndex()) {
            reject(m.from(), lastIndex() + 1);
            return;
        }
        if (termAt(prev) != m.prevLogTerm()) {
            // Point the leader at the first entry of the conflicting term so it can skip the whole term.
            long conflictTerm = termAt(prev);
            long index = prev;
            while (index > 1 && termAt(index - 1) == conflictTerm) {
                index--;
            }
            reject(m.from(), index);
            return;
        }

        long index = prev;
        for (LogEntry entry : m.entries()) {
            index++;
            if (index <= lastIndex()) {
                if (termAt(index) != entry.term()) {
                    // Conflict: delete this entry and everything after it, then take the leader's version.
                    log.subList((int) index - 1, log.size()).clear();
                    log.add(entry);
                }
                // Same term at same index means same entry (Log Matching Property): keep it.
            } else {
                log.add(entry);
            }
        }
        long lastNewIndex = prev + m.entries().size();
        if (m.leaderCommit() > commitIndex) {
            commitIndex = Math.min(m.leaderCommit(), lastNewIndex);
            applyCommitted();
        }
        network.send(id, m.from(), new Message.AppendReply(id, currentTerm, true, lastNewIndex, 0));
    }

    private void reject(int leader, long hintIndex) {
        network.send(id, leader, new Message.AppendReply(id, currentTerm, false, 0, hintIndex));
    }

    private void onAppendReply(Message.AppendReply m) {
        if (role != Role.LEADER || m.term() != currentTerm) {
            return;
        }
        int peer = m.from();
        if (m.success()) {
            if (m.matchIndex() > matchIndex.get(peer)) {
                matchIndex.put(peer, m.matchIndex());
            }
            nextIndex.put(peer, matchIndex.get(peer) + 1);
            advanceCommitIndex();
            if (nextIndex.get(peer) <= lastIndex()) {
                sendAppend(peer);
            }
        } else {
            long retryFrom = Math.max(1, Math.min(m.hintIndex(), nextIndex.get(peer) - 1));
            nextIndex.put(peer, retryFrom);
            sendAppend(peer);
        }
    }

    // ------------------------------------------------------------------ roles and timers

    private void resetElectionTimer() {
        long epoch = ++electionEpoch;
        long range = config.electionMaxMs() - config.electionMinMs();
        long timeout = config.electionMinMs() + (range == 0 ? 0 : sim.random().nextLong(range + 1));
        sim.schedule(timeout, () -> {
            if (alive && epoch == electionEpoch && role != Role.LEADER) {
                startElection();
            }
        });
    }

    private void startElection() {
        currentTerm++;
        role = Role.CANDIDATE;
        votedFor = id;
        leaderId = -1;
        votes.clear();
        votes.add(id);
        resetElectionTimer();
        for (int peer : peers) {
            network.send(id, peer, new Message.RequestVote(id, currentTerm, lastIndex(), lastTerm()));
        }
        if (votes.size() * 2 > clusterSize) {
            becomeLeader();
        }
    }

    private void becomeLeader() {
        role = Role.LEADER;
        leaderId = id;
        electionEpoch++;
        for (int peer : peers) {
            nextIndex.put(peer, lastIndex() + 1);
            matchIndex.put(peer, 0L);
        }
        listener.onBecameLeader(id, currentTerm);
        // A no-op in the new term lets entries from earlier terms commit (section 5.4.2).
        log.add(new LogEntry(currentTerm, LogEntry.NOOP));
        broadcastAppend();
        advanceCommitIndex();
        scheduleHeartbeat(++heartbeatEpoch);
    }

    private void becomeFollower(long term, int leader) {
        boolean wasLeader = role == Role.LEADER;
        if (term > currentTerm) {
            currentTerm = term;
            votedFor = -1;
        }
        role = Role.FOLLOWER;
        leaderId = leader;
        heartbeatEpoch++;
        if (wasLeader) {
            failPending();
            listener.onEvent("Node " + id + " stepped down in term " + currentTerm);
        }
        resetElectionTimer();
    }

    private void scheduleHeartbeat(long epoch) {
        sim.schedule(config.heartbeatMs(), () -> {
            if (alive && role == Role.LEADER && epoch == heartbeatEpoch) {
                broadcastAppend();
                scheduleHeartbeat(epoch);
            }
        });
    }

    // ------------------------------------------------------------------ replication

    private void broadcastAppend() {
        for (int peer : peers) {
            sendAppend(peer);
        }
    }

    private void sendAppend(int peer) {
        long next = nextIndex.get(peer);
        long prev = next - 1;
        long end = Math.min(lastIndex(), prev + config.maxBatch());
        List<LogEntry> entries = List.copyOf(log.subList((int) prev, (int) end));
        network.send(id, peer, new Message.AppendEntries(id, currentTerm, prev, termAt(prev), entries, commitIndex));
    }

    /** Commit the highest index stored on a majority, but only directly for entries of the current term. */
    private void advanceCommitIndex() {
        for (long n = lastIndex(); n > commitIndex; n--) {
            if (termAt(n) != currentTerm) {
                break;
            }
            int replicas = 1;
            for (int peer : peers) {
                if (matchIndex.getOrDefault(peer, 0L) >= n) {
                    replicas++;
                }
            }
            if (replicas * 2 > clusterSize) {
                commitIndex = n;
                applyCommitted();
                return;
            }
        }
    }

    private void applyCommitted() {
        while (lastApplied < commitIndex) {
            lastApplied++;
            Object result = stateMachine.apply(lastApplied, log.get((int) lastApplied - 1).command());
            Consumer<SubmitResult> callback = pending.remove(lastApplied);
            if (callback != null) {
                callback.accept(new SubmitResult.Applied(lastApplied, result));
            }
        }
    }

    private void failPending() {
        List<Consumer<SubmitResult>> callbacks = new ArrayList<>(pending.values());
        pending.clear();
        for (Consumer<SubmitResult> callback : callbacks) {
            callback.accept(new SubmitResult.NotLeader(-1));
        }
    }

    // ------------------------------------------------------------------ log helpers and accessors

    private long lastIndex() {
        return log.size();
    }

    private long lastTerm() {
        return termAt(lastIndex());
    }

    private long termAt(long index) {
        return index == 0 ? 0 : log.get((int) index - 1).term();
    }

    public int id() {
        return id;
    }

    public boolean alive() {
        return alive;
    }

    public Role role() {
        return role;
    }

    public long currentTerm() {
        return currentTerm;
    }

    public int leaderId() {
        return leaderId;
    }

    public long commitIndex() {
        return commitIndex;
    }

    public long lastApplied() {
        return lastApplied;
    }

    public int logLength() {
        return log.size();
    }

    public List<LogEntry> logSnapshot() {
        return List.copyOf(log);
    }

    public StateMachine stateMachine() {
        return stateMachine;
    }
}
