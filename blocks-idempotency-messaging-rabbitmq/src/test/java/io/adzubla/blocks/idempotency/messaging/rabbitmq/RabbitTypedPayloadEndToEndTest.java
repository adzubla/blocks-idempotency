package io.adzubla.blocks.idempotency.messaging.rabbitmq;

import io.adzubla.blocks.idempotency.annotation.Idempotent;
import io.adzubla.blocks.idempotency.store.InMemoryIdempotencyStore;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageBuilder;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.support.converter.JacksonJsonMessageConverter;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.messaging.handler.annotation.Payload;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.rabbitmq.RabbitMQContainer;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** A bare {@code @Idempotent} listener that takes its converted payload next to the raw message. */
@Testcontainers
@SpringBootTest(classes = RabbitTypedPayloadEndToEndTest.TestApplication.class)
class RabbitTypedPayloadEndToEndTest {

    @Container
    @ServiceConnection
    static final RabbitMQContainer RABBITMQ = new RabbitMQContainer("rabbitmq:3.13-management-alpine");

    @Autowired
    private RabbitTemplate rabbitTemplate;

    @Autowired
    private OrdersListener listener;

    @Test
    void aTypedPayloadIsConvertedAndItsDuplicateSkipped() {
        send("typed-1", "{\"id\":\"o-1\"}");
        send("typed-1", "{\"id\":\"o-1\"}");
        send("typed-2", "{\"id\":\"o-2\"}");

        await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> assertThat(listener.orders()).contains(new Order("o-2")));
        assertThat(listener.orders()).containsExactly(new Order("o-1"), new Order("o-2"));
    }

    private void send(String key, String body) {
        rabbitTemplate.send("typed-orders", MessageBuilder.withBody(body.getBytes(StandardCharsets.UTF_8))
                .setContentType("application/json").setHeader("Idempotency-Key", key).build());
    }

    record Order(String id) {
    }

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration
    static class TestApplication {

        @Bean(InMemoryIdempotencyStore.QUALIFIER)
        InMemoryIdempotencyStore idempotencyStore() {
            return new InMemoryIdempotencyStore();
        }

        @Bean
        Queue typedOrders() {
            return new Queue("typed-orders", false);
        }

        @Bean
        JacksonJsonMessageConverter messageConverter() {
            return new JacksonJsonMessageConverter();
        }

        @Bean
        OrdersListener ordersListener() {
            return new OrdersListener();
        }
    }

    static class OrdersListener {

        private final List<Order> orders = new CopyOnWriteArrayList<>();

        // The bean is a proxy: its state is only reachable through methods.
        List<Order> orders() {
            return orders;
        }

        @Idempotent
        @RabbitListener(id = "typed-orders-listener", queues = "typed-orders")
        void onOrder(@Payload Order order, Message message) {
            orders.add(order);
        }
    }
}
