package io.adzubla.blocks.idempotency.annotation;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Marks a controller handler, or a {@code @KafkaListener}/{@code @RabbitListener}/{@code @JmsListener}
 * message listener, as idempotent. The per-attribute notes below describe the HTTP behavior; for
 * listeners the equivalent outcomes are described on the broker modules' advice classes
 * (ADR 0004/0005): a rejected or invalid delivery is dead-lettered, an in-progress duplicate is
 * redelivered, and {@code WAIT} is rejected at startup.
 *
 * <p>{@link #ttl()}, {@link #store()}, {@link #onStoreFailure()} and {@link #whenInProgress()}
 * apply to both. A listener's {@code ttl} is how long its completion record suppresses duplicates.
 *
 * <p>The key comes from {@link #header()} or from {@link #fieldPath()}; setting both fails
 * startup, and setting neither means the default header. The other attributes except
 * {@link #keyRequired()} inherit the global default when left at their sentinel ({@code ""} for strings, {@code DEFAULT} for enums).
 *
 * <p>See {@code CONTEXT.md} and {@code docs/adr/} for the full design.
 */
@Target(ElementType.METHOD)
@Retention(RetentionPolicy.RUNTIME)
@Documented
public @interface Idempotent {

    /** The header used when neither {@link #header()} nor {@link #fieldPath()} is set (JMS uses {@code IdempotencyKey}). */
    String IDEMPOTENCY_KEY_HEADER = "Idempotency-Key";

    /**
     * Header carrying the client-supplied key (header strategy). {@code ""} means {@value #IDEMPOTENCY_KEY_HEADER},
     * or {@code IdempotencyKey} on a {@code @JmsListener}, because a JMS property name can't contain hyphens.
     * Mutually exclusive with {@link #fieldPath()}.
     */
    String header() default "";

    /** JSONPath to a single value in the request body (body-field strategy). Mutually exclusive with {@link #header()}. */
    String fieldPath() default "";

    /** Store bean qualifier (e.g. {@code "redis"}, {@code "postgres"}). {@code ""} inherits the global default, or the only store there is. */
    String store() default "";

    /** Response TTL as a {@code Duration} string (e.g. {@code "24h"}). {@code ""} inherits the global default. */
    String ttl() default "";

    /**
     * Whether the client must supply the key (HTTP: 400 if absent; a listener delivery without one is
     * dead-lettered). Fixed default; does not inherit the global.
     */
    boolean keyRequired() default true;

    /** Posture when the store is unavailable. {@code DEFAULT} inherits the global. */
    OnStoreFailure onStoreFailure() default OnStoreFailure.DEFAULT;

    /** Behavior for a concurrent request found in-progress. {@code DEFAULT} inherits the global. */
    WhenInProgress whenInProgress() default WhenInProgress.DEFAULT;

    /** Store-failure posture (see ADR 0001 / {@code CONTEXT.md}). */
    enum OnStoreFailure {
        /** Let the request through unprotected. */
        OPEN,
        /** Reject with 503 (a listener delivery is handed back to the broker instead). */
        CLOSED,
        /** Inherit the global default. */
        DEFAULT
    }

    /** Concurrency behavior for an in-progress key (see ADR 0002). */
    enum WhenInProgress {
        /** Immediate 409 (a listener delivery is failed for broker redelivery instead). */
        REJECT,
        /** Block until the primary completes, then replay. HTTP only; rejected at startup on message listeners. */
        WAIT,
        /** Inherit the global default. */
        DEFAULT
    }
}
