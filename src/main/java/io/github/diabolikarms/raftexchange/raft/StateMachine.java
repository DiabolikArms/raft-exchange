package io.github.diabolikarms.raftexchange.raft;

/**
 * What Raft replicates into. Every node applies the same commands in the same order,
 * so as long as {@link #apply} is deterministic, every node ends up in the same state.
 */
public interface StateMachine {

    Object apply(long index, Object command);

    /** A running fingerprint of everything applied so far. Equal index must mean equal hash on every node. */
    long fingerprint();
}
