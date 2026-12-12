package io.adzubla.blocks.idempotency.store;

import java.time.Duration;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Sleeps the base poll interval plus a random jitter, capped so a caller
 * polling toward a deadline never oversleeps past what's left of its budget
 * (ADR 0002: "~100ms, with jitter"). Factored out of {@link IdempotencyStore}'s
 * default {@code await()} so the jitter math is unit-testable on its own.
 *
 * <p>An interrupt ends the sleep early: {@link #sleep} returns {@code false}
 * and leaves the thread's interrupt status set, so the caller can stop waiting
 * and its own caller still sees the interrupt.
 */
final class PollJitter {

    static final int POLL_INTERVAL_MILLIS = 100;
    private static final int MAX_JITTER_MILLIS = 50;

    private PollJitter() {
    }

    /** @return {@code false} if interrupted (the interrupt status is re-set), {@code true} otherwise */
    static boolean sleep(Duration cap) {
        long jitterMillis = ThreadLocalRandom.current().nextLong(MAX_JITTER_MILLIS + 1);
        long delayMillis = Math.min(POLL_INTERVAL_MILLIS + jitterMillis, cap.toMillis());
        try {
            Thread.sleep(delayMillis);
            return true;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }
}
