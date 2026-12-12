package io.adzubla.blocks.idempotency.messaging.rabbitmq;

import io.adzubla.blocks.idempotency.annotation.Idempotent;
import io.adzubla.blocks.idempotency.store.IdempotencyStore;
import io.adzubla.blocks.idempotency.store.InMemoryIdempotencyStore;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageBuilder;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Configuration;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.TransactionSystemException;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.annotation.EnableTransactionManagement;
import org.springframework.transaction.support.AbstractPlatformTransactionManager;
import org.springframework.transaction.support.DefaultTransactionStatus;

import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A {@code @Transactional} on the listener itself must commit before the key is
 * completed. If the transaction wrapped the idempotency advice, a failed commit would
 * leave the key completed, and the redelivery would be skipped as a duplicate: the
 * message would be lost.
 */
class RabbitTransactionalListenerTest {

    @Test
    void aListenerWhoseCommitFailsRunsAgainOnRedelivery() {
        new ApplicationContextRunner()
                .withUserConfiguration(TestApplication.class)
                .withPropertyValues("idempotency.default-store=in-memory", "spring.rabbitmq.listener.simple.auto-startup=false")
                .withBean("in-memory", IdempotencyStore.class, InMemoryIdempotencyStore::new)
                .withBean(CommitFailsOnce.class)
                .withBean(OrdersListener.class)
                .run(context -> {
                    OrdersListener listener = context.getBean(OrdersListener.class);
                    Message message = MessageBuilder.withBody("{\"orderId\":\"o-1\"}".getBytes(StandardCharsets.UTF_8)).build();
                    message.getMessageProperties().setConsumerQueue("orders");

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
        @RabbitListener(id = "orders-listener", queues = "orders")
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
