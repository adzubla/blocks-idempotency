package io.adzubla.blocks.idempotency.messaging.kafka;

import io.adzubla.blocks.idempotency.messaging.core.RedeliverLaterException;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.BackOff;
import org.springframework.util.backoff.FixedBackOff;

/** Error handlers for a listener container that runs {@code @Idempotent} listeners. */
public final class KafkaErrorHandlers {

    private static final BackOff UNTIL_PROCESSED = new FixedBackOff(1_000L, FixedBackOff.UNLIMITED_ATTEMPTS);

    private KafkaErrorHandlers() {
    }

    /**
     * Spring Kafka's default error handler, except that a {@link RedeliverLaterException} is
     * retried every second without limit. With the plain default, a record that arrives during a
     * store outage, or whose key is held by a stale lock, is skipped after ten quick attempts.
     * The partition waits meanwhile.
     */
    public static DefaultErrorHandler redeliverLaterWithoutLimit() {
        DefaultErrorHandler handler = new DefaultErrorHandler();
        // null falls back to the handler's own backoff.
        handler.setBackOffFunction((record, exception) -> isRedeliverLater(exception) ? UNTIL_PROCESSED : null);
        return handler;
    }

    /** The container wraps what the listener threw. */
    private static boolean isRedeliverLater(Throwable exception) {
        for (Throwable cause = exception; cause != null; cause = cause.getCause()) {
            if (cause instanceof RedeliverLaterException) {
                return true;
            }
        }
        return false;
    }
}
