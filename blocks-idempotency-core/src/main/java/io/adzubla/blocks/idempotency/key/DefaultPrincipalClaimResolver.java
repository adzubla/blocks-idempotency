package io.adzubla.blocks.idempotency.key;

import java.security.Principal;

/** Default {@link PrincipalClaimResolver}: always uses {@link Principal#getName()}. */
public final class DefaultPrincipalClaimResolver implements PrincipalClaimResolver {

    @Override
    public String resolve(Principal principal) {
        return principal.getName();
    }
}
