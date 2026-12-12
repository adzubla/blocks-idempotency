package io.adzubla.blocks.idempotency.messaging.kafka.config;

import io.adzubla.blocks.idempotency.store.IdempotencyStore;
import io.adzubla.blocks.idempotency.store.InMemoryIdempotencyStore;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.CommonLoggingErrorHandler;

import static org.assertj.core.api.Assertions.assertThat;

class IdempotencyKafkaErrorHandlerConfigurationTest {

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withUserConfiguration(AutoConfig.class)
            .withBean("in-memory", IdempotencyStore.class, InMemoryIdempotencyStore::new);

    @Test
    void anErrorHandlerIsRegisteredByDefault() {
        runner.run(context -> assertThat(context).hasSingleBean(CommonErrorHandler.class).hasBean("idempotencyKafkaErrorHandler"));
    }

    @Test
    void theApplicationsOwnErrorHandlerWins() {
        runner.withBean(CommonLoggingErrorHandler.class).run(context -> assertThat(context.getBean(CommonErrorHandler.class))
                .isInstanceOf(CommonLoggingErrorHandler.class));
    }

    @Test
    void noErrorHandlerIsRegisteredWithKafkaTransactions() {
        runner.withPropertyValues("spring.kafka.producer.transaction-id-prefix=tx-").run(context ->
                assertThat(context).hasNotFailed().doesNotHaveBean(CommonErrorHandler.class));
    }

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration
    static class AutoConfig {
    }
}
