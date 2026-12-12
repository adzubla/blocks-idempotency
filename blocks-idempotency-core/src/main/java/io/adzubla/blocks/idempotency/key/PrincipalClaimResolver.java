package io.adzubla.blocks.idempotency.key;

import java.security.Principal;

/**
 * Resolves the string used as the effective key's principal. Implement as a
 * Spring bean to scope by something other than {@link Principal#getName()}
 * (e.g. a JWT claim).
 */
@FunctionalInterface
public interface PrincipalClaimResolver {

    /**
     * Resolves the principal component of the effective key.
     *
     * @param principal the authenticated principal
     * @return the value to scope by, or {@code null} to fall back to {@link Principal#getName()}
     */
    String resolve(Principal principal);
}
