package io.github.diabolikarms.raftexchange;

import io.github.diabolikarms.raftexchange.cluster.Cluster;
import io.github.diabolikarms.raftexchange.exchange.ExchangeStateMachine;
import io.github.diabolikarms.raftexchange.raft.RaftNode;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The story the live demo tells, as a test: lose the leader, keep trading, bring it back, nothing lost. */
class FailoverScenarioTest {

    @Test
    void leaderCrashLosesNoAcknowledgedOrder() {
        Cluster cluster = new Cluster(42, new RaftNode.Config(150, 300, 50, 32), 5, 20, 0.0);
        Random rnd = new Random(42);
        List<ExchangeStateMachine.Result> acks = new ArrayList<>();

        cluster.sim().runFor(2_000);
        RaftNode firstLeader = cluster.leader().orElseThrow();
        long firstTerm = firstLeader.currentTerm();

        submit(cluster, rnd, acks, 0, 40);
        cluster.sim().runFor(2_000);
        assertEquals(40, acks.size());

        cluster.crash(firstLeader.id());
        submit(cluster, rnd, acks, 40, 40); // submitted while there is no leader: the client retries
        cluster.sim().runFor(5_000);

        RaftNode secondLeader = cluster.leader().orElseThrow();
        assertNotEquals(firstLeader.id(), secondLeader.id());
        assertTrue(secondLeader.currentTerm() > firstTerm);
        assertEquals(80, acks.size(), "every order submitted during the failover was eventually acknowledged");

        cluster.restart(firstLeader.id());
        cluster.sim().runFor(5_000);

        for (RaftNode node : cluster.nodes()) {
            assertEquals(secondLeader.commitIndex(), node.lastApplied(), "node " + node.id() + " caught up");
            assertEquals(secondLeader.stateMachine().fingerprint(), node.stateMachine().fingerprint());
        }
        ExchangeStateMachine state = (ExchangeStateMachine) firstLeader.stateMachine();
        for (ExchangeStateMachine.Result ack : acks) {
            assertNotNull(state.resultFor(ack.requestId()), ack.requestId() + " survived on the restarted node");
        }
        assertTrue(cluster.replicasAgree());
    }

    @Test
    void minorityPartitionCannotCommit() {
        Cluster cluster = new Cluster(7, new RaftNode.Config(150, 300, 50, 32), 5, 20, 0.0);
        cluster.sim().runFor(2_000);
        RaftNode leader = cluster.leader().orElseThrow();
        long committedBefore = leader.commitIndex();

        cluster.isolate(leader.id()); // the old leader is now alone: a minority of one
        List<Object> results = new ArrayList<>();
        leader.submit(ChaosHarness.randomOrder(new Random(1), "lonely", 0), results::add);
        cluster.sim().runFor(3_000);

        assertEquals(committedBefore, leader.commitIndex(), "an isolated leader must not commit anything");
        RaftNode newLeader = cluster.leader().orElseThrow();
        assertNotEquals(leader.id(), newLeader.id(), "the majority elected a new leader");

        cluster.healAll();
        cluster.sim().runFor(3_000);
        assertEquals(RaftNode.Role.FOLLOWER, leader.role(), "the old leader stepped down after rejoining");
        assertTrue(cluster.replicasAgree());
    }

    private static void submit(Cluster cluster, Random rnd, List<ExchangeStateMachine.Result> acks, int from, int count) {
        for (int i = from; i < from + count; i++) {
            cluster.submit(ChaosHarness.randomOrder(rnd, "order-" + i, i), 10_000, result -> {
                if (result instanceof RaftNode.SubmitResult.Applied applied) {
                    acks.add((ExchangeStateMachine.Result) applied.result());
                }
            });
        }
    }
}
