package io.adzubla.blocks.idempotency.store;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.HashSet;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

class PollJitterTest {

    @Test
    void delayVariesAndNeverUndershootsPollInterval() {
        Duration cap = Duration.ofMillis(PollJitter.POLL_INTERVAL_MILLIS + 60);

        Set<Long> observedDelaysMillis = new HashSet<>();
        for (int i = 0; i < 20; i++) {
            long start = System.nanoTime();
            PollJitter.sleep(cap);
            long elapsedMillis = (System.nanoTime() - start) / 1_000_000;
            observedDelaysMillis.add(elapsedMillis);
            assertThat(elapsedMillis).isGreaterThanOrEqualTo(PollJitter.POLL_INTERVAL_MILLIS);
        }

        // Real jitter means 20 samples shouldn't all collapse to one delay.
        assertThat(observedDelaysMillis).hasSizeGreaterThan(1);
    }

    @Test
    void neverSleepsPastTheGivenCap() {
        Duration cap = Duration.ofMillis(30);

        long start = System.nanoTime();
        PollJitter.sleep(cap);
        long elapsedMillis = (System.nanoTime() - start) / 1_000_000;

        assertThat(elapsedMillis).isLessThan(cap.toMillis() + 20);
    }
}
