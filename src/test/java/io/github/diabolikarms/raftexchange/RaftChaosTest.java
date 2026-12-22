package io.github.diabolikarms.raftexchange;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Runs the deterministic chaos harness over many seeds. Each seed is a different history of
 * crashes, partitions, dropped and reordered messages; a failure names the seed so it can be replayed.
 */
class RaftChaosTest {

    @Test
    void safetyHoldsUnderMixedFaults() {
        assertAllSeedsPass(ChaosHarness.Profile.MIXED, 200, 15_000);
    }

    @Test
    void safetyHoldsUnderConstantLeaderChurn() {
        assertAllSeedsPass(ChaosHarness.Profile.LEADER_CHURN, 200, 15_000);
    }

    private static void assertAllSeedsPass(ChaosHarness.Profile profile, int seeds, long durationMs) {
        List<String> failures = new ArrayList<>();
        long acknowledged = 0;
        for (long seed = 1; seed <= seeds; seed++) {
            ChaosHarness.Report report = ChaosHarness.run(seed, durationMs, profile);
            acknowledged += report.acknowledged();
            if (!report.ok()) {
                failures.add("seed " + seed + ": " + report.violations().subList(0, Math.min(3, report.violations().size())));
            }
        }
        assertTrue(acknowledged > seeds * 100L, "workload too small to be meaningful: " + acknowledged);
        assertTrue(failures.isEmpty(), profile + " failures:\n" + String.join("\n", failures));
    }
}
