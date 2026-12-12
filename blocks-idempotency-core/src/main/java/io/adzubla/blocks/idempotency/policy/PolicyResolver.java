package io.adzubla.blocks.idempotency.policy;

import io.adzubla.blocks.idempotency.annotation.Idempotent;
import io.adzubla.blocks.idempotency.annotation.Idempotent.OnStoreFailure;
import io.adzubla.blocks.idempotency.annotation.Idempotent.WhenInProgress;
import io.adzubla.blocks.idempotency.config.IdempotencyProperties;
import org.springframework.boot.convert.DurationStyle;

import java.time.Duration;

/**
 * Resolves the effective {@link IdempotencyPolicy} for a request: each
 * inheritable {@link Idempotent} attribute left at its sentinel ({@code ""}
 * for strings, {@code DEFAULT} for enums) falls back to the configured global
 * default; an explicit attribute always wins (endpoint &gt; global).
 * {@code keyRequired} is a plain boolean and never inherits.
 */
public final class PolicyResolver {

    private PolicyResolver() {
    }

    public static IdempotencyPolicy resolve(Idempotent annotation, IdempotencyProperties properties) {
        Duration ttl = annotation.ttl().isEmpty()
                ? properties.getDefaultTtl()
                : DurationStyle.detectAndParse(annotation.ttl());
        OnStoreFailure onStoreFailure = annotation.onStoreFailure() == OnStoreFailure.DEFAULT
                ? properties.getDefaultOnStoreFailure()
                : annotation.onStoreFailure();
        WhenInProgress whenInProgress = resolveWhenInProgress(annotation, properties);

        return new IdempotencyPolicy(ttl, onStoreFailure, whenInProgress, annotation.keyRequired());
    }

    /** The one attribute startup validation needs resolved too: messaging listeners reject {@code WAIT}. */
    public static WhenInProgress resolveWhenInProgress(Idempotent annotation, IdempotencyProperties properties) {
        return annotation.whenInProgress() == WhenInProgress.DEFAULT ? properties.getDefaultWhenInProgress() : annotation.whenInProgress();
    }
}
