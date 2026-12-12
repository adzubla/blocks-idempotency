package io.adzubla.blocks.idempotency.config;

import io.adzubla.blocks.idempotency.store.IdempotencyStore;
import io.adzubla.blocks.idempotency.store.InMemoryIdempotencyStore;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Configuration;

import static org.assertj.core.api.Assertions.assertThat;

/** {@code DEFAULT} means "inherit the global", so the global itself can't be {@code DEFAULT} (issue 074). */
class GlobalDefaultsAutoConfigurationTest {

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withUserConfiguration(AutoConfig.class)
            .withBean("in-memory", IdempotencyStore.class, InMemoryIdempotencyStore::new);

    @ParameterizedTest
    @ValueSource(strings = {"idempotency.default-on-store-failure", "idempotency.default-when-in-progress"})
    void aGlobalDefaultOfDefaultFailsStartupNamingTheProperty(String property) {
        runner.withPropertyValues(property + "=DEFAULT").run(context -> assertThat(context).getFailure()
                .rootCause().hasMessageContaining(property).hasMessageContaining("must not be DEFAULT"));
    }

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration
    static class AutoConfig {
    }
}
