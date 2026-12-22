package io.github.diabolikarms.raftexchange.raft;

import java.util.List;

/** The four Raft RPCs, as messages on the simulated network. */
public sealed interface Message {

    int from();

    long term();

    record RequestVote(int from, long term, long lastLogIndex, long lastLogTerm) implements Message {
    }

    record VoteReply(int from, long term, boolean granted) implements Message {
    }

    record AppendEntries(int from, long term, long prevLogIndex, long prevLogTerm,
                         List<LogEntry> entries, long leaderCommit) implements Message {
    }

    /**
     * On success, {@code matchIndex} is the last index the follower now holds.
     * On failure, {@code hintIndex} tells the leader where to retry from, so it can skip
     * a whole conflicting term instead of backing up one entry at a time.
     */
    record AppendReply(int from, long term, boolean success, long matchIndex, long hintIndex) implements Message {
    }
}
