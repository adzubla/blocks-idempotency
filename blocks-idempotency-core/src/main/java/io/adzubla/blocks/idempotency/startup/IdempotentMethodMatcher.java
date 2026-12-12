package io.adzubla.blocks.idempotency.startup;

import io.adzubla.blocks.idempotency.store.IdempotencyStore;

import java.lang.reflect.Method;
import java.util.Map;

/**
 * Tells {@link IdempotentPlacementValidator} which {@code @Idempotent} methods a transport
 * adapter other than the web one intercepts, and checks them. Every messaging module registers one; an
 * adapter built on this module must do the same, or startup rejects its methods.
 */
@FunctionalInterface
public interface IdempotentMethodMatcher {

    /**
     * @param method a bean method annotated with {@code @Idempotent}, possibly through an interface
     * @return whether this adapter applies {@code @Idempotent} to calls of {@code method}
     */
    boolean intercepts(Method method);

    /**
     * Checks the configuration of a method this adapter intercepts. Called once per method, at startup.
     *
     * @param method            a method {@link #intercepts} returned {@code true} for
     * @param storesByQualifier every store bean, keyed by its qualifiers
     * @throws IllegalStateException if the method is misconfigured; it aborts startup
     */
    default void validate(Method method, Map<String, IdempotencyStore> storesByQualifier) {
    }
}
