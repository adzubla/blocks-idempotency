package io.adzubla.blocks.idempotency.messaging.jms;

import io.adzubla.blocks.idempotency.annotation.Idempotent;
import io.adzubla.blocks.idempotency.store.IdempotencyStore;
import io.adzubla.blocks.idempotency.store.InMemoryIdempotencyStore;
import jakarta.jms.Message;
import jakarta.jms.TextMessage;
import org.junit.jupiter.api.Test;
import org.springframework.jms.annotation.JmsListener;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Configuration;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.TransactionSystemException;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.annotation.EnableTransactionManagement;
import org.springframework.transaction.support.AbstractPlatformTransactionManager;
import org.springframework.transaction.support.DefaultTransactionStatus;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * A {@code @Transactional} on the listener itself must commit before the key is
 * completed. If the transaction wrapped the idempotency advice, a failed commit would
 * leave the key completed, and the redelivery would be skipped as a duplicate: the
 * message would be lost.
 */
class JmsTransactionalListenerTest {

    @Test
    void aListenerWhoseCommitFailsRunsAgainOnRedelivery() {
        new ApplicationContextRunner()
                .withUserConfiguration(TestApplication.class)
                .withPropertyValues("idempotency.default-store=in-memory", "spring.jms.listener.auto-startup=false")
                .withBean("in-memory", IdempotencyStore.class, InMemoryIdempotencyStore::new)
                .withBean(CommitFailsOnce.class)
                .withBean(OrdersListener.class)
                .run(context -> {
                    OrdersListener listener = context.getBean(OrdersListener.class);
                    TextMessage message = mock(TextMessage.class);
                    when(message.getText()).thenReturn("{\"orderId\":\"o-1\"}");

                    assertThatThrownBy(() -> listener.onMessage(message)).isInstanceOf(TransactionSystemException.class);
                    listener.onMessage(message);   // the broker's redelivery
                    listener.onMessage(message);   // an ordinary duplicate, after the successful run

                    assertThat(listener.runs()).isEqualTo(2);
                });
    }

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration
    @EnableTransactionManagement
    static class TestApplication {
    }

    static class OrdersListener {

        private int runs;

        @Transactional
        @Idempotent(fieldPath = "$.orderId")
        @JmsListener(id = "orders-listener", destination = "orders")
        public void onMessage(Message message) {
            runs++;
        }

        public int runs() {
            return runs;
        }
    }

    /** The first commit fails, as a constraint checked at commit would; later ones succeed. */
    static class CommitFailsOnce extends AbstractPlatformTransactionManager {

        private int commits;

        @Override
        protected Object doGetTransaction() {
            return new Object();
        }

        @Override
        protected void doBegin(Object transaction, TransactionDefinition definition) {
        }

        @Override
        protected void doCommit(DefaultTransactionStatus status) {
            if (++commits == 1) {
                throw new TransactionSystemException("commit failed");
            }
        }

        @Override
        protected void doRollback(DefaultTransactionStatus status) {
        }
    }
}
