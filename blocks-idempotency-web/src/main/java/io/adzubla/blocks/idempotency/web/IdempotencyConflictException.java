package io.adzubla.blocks.idempotency.web;

import io.adzubla.blocks.idempotency.engine.RejectReason;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;


/**
 * A concurrent duplicate found the key in-progress ({@code whenInProgress=REJECT}),
 * a {@code WAIT} caller timed out, or the primary released the key mid-wait. All
 * three are retryable with the same key - carries the {@code Retry-After} the
 * caller should honor.
 */
public final class IdempotencyConflictException extends IdempotencyException {

    /**
     * A constant: how long the first request still needs is unknown, and after {@code released} the key
     * is already free. Sending the lock TTL made clients wait 30 s for requests that take one.
     */
    private static final String RETRY_AFTER_SECONDS = "1";

    public IdempotencyConflictException(RejectReason reason) {
        super(HttpStatus.CONFLICT, reason, "Idempotency conflict: " + reason.wireValue());
        getHeaders().set(HttpHeaders.RETRY_AFTER, RETRY_AFTER_SECONDS);
    }
}
