package io.adzubla.blocks.idempotency.startup;

import io.adzubla.blocks.idempotency.annotation.Idempotent;
import io.adzubla.blocks.idempotency.config.IdempotencyAutoConfiguration;
import io.adzubla.blocks.idempotency.store.IdempotencyStore;
import io.adzubla.blocks.idempotency.store.InMemoryIdempotencyStore;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import static org.assertj.core.api.Assertions.assertThat;

/** The handler and listener placements that must be accepted are covered by each transport module's own tests. */
class IdempotentPlacementValidatorTest {

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(IdempotencyAutoConfiguration.class))
            .withBean("in-memory", IdempotencyStore.class, InMemoryIdempotencyStore::new);

    @Test
    void idempotentOnAServiceMethodFailsStartup() {
        runner.withBean(PaymentService.class).run(context -> {
            assertThat(context).hasFailed();
            assertThat(context.getStartupFailure()).hasMessageContaining("PaymentService.pay()")
                    .hasMessageContaining("@Idempotent has no effect here");
        });
    }

    @Test
    void idempotentInheritedFromAnInterfaceByAServiceMethodFailsStartup() {
        runner.withBean(OrderService.class).run(context -> {
            assertThat(context).hasFailed();
            assertThat(context.getStartupFailure()).hasMessageContaining("OrderService.create()");
        });
    }

    @Test
    void aContextWithoutIdempotentMethodsStarts() {
        runner.withBean(Object.class).run(context -> assertThat(context).hasNotFailed());
    }

    static class PaymentService {
        @Idempotent(header = Idempotent.IDEMPOTENCY_KEY_HEADER)
        void pay() {
        }
    }

    interface Orders {
        @Idempotent(header = Idempotent.IDEMPOTENCY_KEY_HEADER)
        void create();
    }

    static class OrderService implements Orders {
        @Override
        public void create() {
        }
    }
}
