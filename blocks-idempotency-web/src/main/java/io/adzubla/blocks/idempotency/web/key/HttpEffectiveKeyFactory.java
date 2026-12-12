package io.adzubla.blocks.idempotency.web.key;

import io.adzubla.blocks.idempotency.key.PrincipalClaimResolver;
import io.adzubla.blocks.idempotency.model.EffectiveKey;
import jakarta.servlet.http.HttpServletRequest;

import java.security.Principal;

/**
 * Composes the {@link EffectiveKey} from an {@link HttpServletRequest}: route
 * = {@code getRequestURI()}, handler = {@code getMethod()} (see {@code
 * CONTEXT.md} — Key scope).
 */
public final class HttpEffectiveKeyFactory {

    private HttpEffectiveKeyFactory() {
    }

    /**
     * @param principalEnabled whether to scope by the authenticated principal
     *                         ({@code idempotency.scope.principal-enabled}); when
     *                         {@code false}, or the route is unauthenticated, the
     *                         {@link EffectiveKey#NO_PRINCIPAL} sentinel is used.
     * @param resolver         resolves the principal string; a {@code null}
     *                         result falls back to {@link Principal#getName()}.
     */
    public static EffectiveKey create(HttpServletRequest request, String rawKey, boolean principalEnabled,
            PrincipalClaimResolver resolver) {
        String principal = principalEnabled ? principalOf(request, resolver) : EffectiveKey.NO_PRINCIPAL;
        return new EffectiveKey(request.getRequestURI(), request.getMethod(), principal, rawKey);
    }

    private static String principalOf(HttpServletRequest request, PrincipalClaimResolver resolver) {
        Principal principal = request.getUserPrincipal();
        if (principal == null) {
            return EffectiveKey.NO_PRINCIPAL;
        }
        String resolved = resolver.resolve(principal);
        return resolved != null ? resolved : principal.getName();
    }
}
