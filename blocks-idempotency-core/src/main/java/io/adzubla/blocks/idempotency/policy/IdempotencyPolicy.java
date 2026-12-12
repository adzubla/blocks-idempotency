package io.adzubla.blocks.idempotency.policy;

import io.adzubla.blocks.idempotency.annotation.Idempotent;
import io.adzubla.blocks.idempotency.annotation.Idempotent.OnStoreFailure;
import io.adzubla.blocks.idempotency.annotation.Idempotent.WhenInProgress;

import java.time.Duration;

/**
 * The effective per-request policy resolved by {@link PolicyResolver}: every
 * inheritable {@link Idempotent} attribute already settled to either its
 * explicit value or the global default - never a sentinel. The store isn't part of it: {@link
 * io.adzubla.blocks.idempotency.store.IdempotencyStoreQualifiers#resolve} settles that one.
 */
public record IdempotencyPolicy(
        Duration ttl,
        OnStoreFailure onStoreFailure,
        WhenInProgress whenInProgress,
        boolean keyRequired) {
}
