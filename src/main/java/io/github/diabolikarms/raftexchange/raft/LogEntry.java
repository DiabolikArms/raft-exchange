package io.github.diabolikarms.raftexchange.raft;

/** One slot in the replicated log: the term it was created in and the command to apply. */
public record LogEntry(long term, Object command) {

    /** Appended by every new leader so entries from earlier terms can be committed (Raft paper, section 5.4.2). */
    public record Noop() {
    }

    public static final Noop NOOP = new Noop();
}
