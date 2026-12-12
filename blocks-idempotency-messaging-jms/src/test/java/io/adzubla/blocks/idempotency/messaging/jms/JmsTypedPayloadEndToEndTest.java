package io.adzubla.blocks.idempotency.messaging.jms;

import io.adzubla.blocks.idempotency.annotation.Idempotent;
import io.adzubla.blocks.idempotency.store.InMemoryIdempotencyStore;
import jakarta.jms.Message;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jms.annotation.JmsListener;
import org.springframework.jms.core.JmsTemplate;
import org.springframework.jms.support.converter.JacksonJsonMessageConverter;
import org.springframework.jms.support.converter.MessageType;
import org.springframework.messaging.handler.annotation.Payload;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** A bare {@code @Idempotent} listener that takes its converted payload next to the raw message. */
@SpringBootTest(classes = JmsTypedPayloadEndToEndTest.TestApplication.class, properties = "spring.artemis.mode=embedded")
class JmsTypedPayloadEndToEndTest {

    @Autowired
    private JmsTemplate jmsTemplate;

    @Autowired
    private OrdersListener listener;

    @Test
    void aTypedPayloadIsConvertedAndItsDuplicateSkipped() {
        send("typed-1", new Order("o-1"));
        send("typed-1", new Order("o-1"));
        send("typed-2", new Order("o-2"));

        await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> assertThat(listener.orders()).contains(new Order("o-2")));
        assertThat(listener.orders()).containsExactly(new Order("o-1"), new Order("o-2"));
    }

    private void send(String key, Order order) {
        jmsTemplate.convertAndSend("typed-orders", order, message -> {
            message.setStringProperty("IdempotencyKey", key);
            return message;
        });
    }

    public record Order(String id) {
    }

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration
    static class TestApplication {

        @Bean(InMemoryIdempotencyStore.QUALIFIER)
        InMemoryIdempotencyStore idempotencyStore() {
            return new InMemoryIdempotencyStore();
        }

        /** JSON text, with the target type named by a message property: JMS doesn't infer it from the parameter. */
        @Bean
        JacksonJsonMessageConverter messageConverter() {
            JacksonJsonMessageConverter converter = new JacksonJsonMessageConverter();
            converter.setTargetType(MessageType.TEXT);
            converter.setTypeIdPropertyName("type");
            converter.setTypeIdMappings(Map.of("order", Order.class));
            return converter;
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
        @JmsListener(id = "typed-orders-listener", destination = "typed-orders")
        void onOrder(@Payload Order order, Message message) {
            orders.add(order);
        }
    }
}
