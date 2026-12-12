package io.adzubla.blocks.idempotency.startup;

import java.lang.reflect.Method;

/**
 * Tells {@link IdempotentPlacementValidator} which {@code @Idempotent} methods a transport
 * adapter other than the web one intercepts. Every messaging module registers one; an
 * adapter built on this module must do the same, or startup rejects its methods.
 */
@FunctionalInterface
public interface IdempotentMethodMatcher {

    /**
     * @param method a bean method annotated with {@code @Idempotent}, possibly through an interface
     * @return whether this adapter applies {@code @Idempotent} to calls of {@code method}
     */
    boolean intercepts(Method method);
}
