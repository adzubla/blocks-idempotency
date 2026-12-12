package io.adzubla.blocks.idempotency.web.key;

import io.adzubla.blocks.idempotency.key.DefaultPrincipalClaimResolver;
import io.adzubla.blocks.idempotency.key.PrincipalClaimResolver;
import io.adzubla.blocks.idempotency.model.EffectiveKey;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletRequest;

import static org.assertj.core.api.Assertions.assertThat;

class HttpEffectiveKeyFactoryTest {

    private static final PrincipalClaimResolver DEFAULT_RESOLVER = new DefaultPrincipalClaimResolver();

    @Test
    void scopesByMethodPathPrincipalAndKey() {
        MockHttpServletRequest request = new MockHttpServletRequest("POST", "/orders");
        request.setUserPrincipal(() -> "user-1");

        EffectiveKey key = HttpEffectiveKeyFactory.create(request, "key-1", true, DEFAULT_RESOLVER);

        assertThat(key).isEqualTo(new EffectiveKey("/orders", "POST", "user-1", "key-1"));
    }

    @Test
    void fallsBackToSentinelPrincipalWhenUnauthenticated() {
        MockHttpServletRequest request = new MockHttpServletRequest("POST", "/orders");

        EffectiveKey key = HttpEffectiveKeyFactory.create(request, "key-1", true, DEFAULT_RESOLVER);

        assertThat(key.principal()).isEqualTo(EffectiveKey.NO_PRINCIPAL);
    }

    @Test
    void ignoresPrincipalWhenScopeDisabled() {
        MockHttpServletRequest request = new MockHttpServletRequest("POST", "/orders");
        request.setUserPrincipal(() -> "user-1");

        EffectiveKey key = HttpEffectiveKeyFactory.create(request, "key-1", false, DEFAULT_RESOLVER);

        assertThat(key.principal()).isEqualTo(EffectiveKey.NO_PRINCIPAL);
    }

    @Test
    void customResolverValueIsUsedVerbatimAsThePrincipal() {
        MockHttpServletRequest request = new MockHttpServletRequest("POST", "/orders");
        request.setUserPrincipal(() -> "user-1");
        PrincipalClaimResolver resolver = principal -> "resolved-" + principal.getName();

        EffectiveKey key = HttpEffectiveKeyFactory.create(request, "key-1", true, resolver);

        assertThat(key.principal()).isEqualTo("resolved-user-1");
    }

    @Test
    void resolverReturningNullFallsBackToGetName() {
        MockHttpServletRequest request = new MockHttpServletRequest("POST", "/orders");
        request.setUserPrincipal(() -> "user-1");
        PrincipalClaimResolver resolver = principal -> null;

        EffectiveKey key = HttpEffectiveKeyFactory.create(request, "key-1", true, resolver);

        assertThat(key.principal()).isEqualTo("user-1");
    }
}
