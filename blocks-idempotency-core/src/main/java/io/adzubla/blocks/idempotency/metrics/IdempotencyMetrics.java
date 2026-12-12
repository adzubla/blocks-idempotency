package io.adzubla.blocks.idempotency.metrics;

import java.util.Locale;

/**
 * Records the outcome of each {@code @Idempotent} call that didn't simply run.
 *
 * <p>{@code route} and {@code handler} are the same identity an {@link
 * io.adzubla.blocks.idempotency.model.EffectiveKey} carries, minus the principal and key value
 * (too high-cardinality for a metric tag), so an outcome can be attributed to a specific
 * endpoint or listener.
 *
 * <p>Implementations may no-op when metrics are disabled ({@code
 * idempotency.metrics.enabled=false}) or no meter registry is available.
 */
@FunctionalInterface
public interface IdempotencyMetrics {

    void record(Outcome outcome, String route, String handler);

    enum Outcome {
        /** A completed record was replayed. */
        REPLAY,
        /** The key was reused with a different payload. */
        COLLISION,
        /** A concurrent duplicate found the key in progress and was rejected or timed out. */
        CONCURRENCY,
        /** The store was unavailable and the call proceeded unprotected. */
        FAIL_OPEN,
        /** The store was unavailable and the call was refused. */
        FAIL_CLOSED,
        /** A completed record had no replayable response: it was over {@code max-body-size}, or never captured. */
        RESPONSE_UNAVAILABLE,
        /** A duplicate delivery of an already-processed key was skipped: the messaging counterpart of a replay. */
        DUPLICATE_SKIPPED;

        /** The value of the {@code outcome} metric tag, e.g. {@code fail_open}. */
        public String tagValue() {
            return name().toLowerCase(Locale.ROOT);
        }
    }
}
