package io.adzubla.blocks.idempotency.messaging.kafka;

import io.adzubla.blocks.idempotency.annotation.Idempotent;
import io.adzubla.blocks.idempotency.fingerprint.Fingerprint;
import io.adzubla.blocks.idempotency.messaging.core.MessagingEffectiveKeyFactory;
import io.adzubla.blocks.idempotency.model.EffectiveKey;
import io.adzubla.blocks.idempotency.store.InMemoryIdempotencyStore;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.converter.RecordMessageConverter;
import org.springframework.kafka.support.converter.StringJacksonJsonMessageConverter;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.messaging.handler.annotation.Payload;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * The module with nothing but Spring Boot's Kafka auto-configuration, and no error handler of the
 * application's own (issue 072). Spring Kafka's default one skips a record after ten quick attempts,
 * a few seconds in all, so each test keeps the cause up for longer than that.
 */
@SpringBootTest(classes = KafkaBootDefaultsEndToEndTest.TestApplication.class, properties = {
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}", "spring.kafka.consumer.auto-offset-reset=earliest"})
@EmbeddedKafka(partitions = 1, topics = {"boot-orders", "boot-failing"})
class KafkaBootDefaultsEndToEndTest {

    private static final Duration LONGER_THAN_TEN_ATTEMPTS = Duration.ofSeconds(12);

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private InMemoryIdempotencyStore store;

    @Autowired
    private OrdersListener listener;

    @BeforeEach
    void reset() {
        store.setUnavailable(false);
        listener.orders().clear();
    }

    @Test
    void aMessageSentDuringAStoreOutageIsProcessedOnceTheStoreIsBack() {
        store.setUnavailable(true);
        send("boot-orders", "outage-1", "{\"id\":\"o-1\"}");
        await().during(LONGER_THAN_TEN_ATTEMPTS).atMost(Duration.ofSeconds(20)).until(() -> listener.orders().isEmpty());

        store.setUnavailable(false);

        await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> assertThat(listener.orders()).containsExactly(new Order("o-1")));
    }

    @Test
    void aMessageWhoseKeyIsHeldByAStaleLockIsProcessedOnceTheLockIsGone() {
        String body = "{\"id\":\"o-2\"}";
        EffectiveKey key = MessagingEffectiveKeyFactory.create("boot-orders", "boot-orders-listener", "stale-1");
        String fenceToken = store.reserve(key, Fingerprint.sha256(key.route(), key.handler(), body.getBytes(StandardCharsets.UTF_8)),
                Duration.ofMinutes(5)).fenceToken().orElseThrow();
        send("boot-orders", "stale-1", body);
        await().during(LONGER_THAN_TEN_ATTEMPTS).atMost(Duration.ofSeconds(20)).until(() -> listener.orders().isEmpty());

        store.release(key, fenceToken);

        await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> assertThat(listener.orders()).containsExactly(new Order("o-2")));
    }

    @Test
    void aTypedPayloadIsConvertedAndItsDuplicateSkipped() {
        send("boot-orders", "typed-1", "{\"id\":\"o-3\"}");
        send("boot-orders", "typed-1", "{\"id\":\"o-3\"}");
        send("boot-orders", "typed-2", "{\"id\":\"o-4\"}");

        await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> assertThat(listener.orders()).contains(new Order("o-4")));
        assertThat(listener.orders()).containsExactly(new Order("o-3"), new Order("o-4"));
    }

    @Test
    void anyOtherFailureIsStillSkippedAfterTheDefaultAttempts() {
        send("boot-failing", "poison", "poison");
        send("boot-failing", "good", "good");

        // One partition: the second record is only reached once the first has been given up on.
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(listener.good()).hasValue(1));
        assertThat(listener.poison()).hasValue(10);
    }

    private void send(String topic, String key, String body) {
        ProducerRecord<String, String> record = new ProducerRecord<>(topic, body);
        record.headers().add("Idempotency-Key", key.getBytes(StandardCharsets.UTF_8));
        kafkaTemplate.send(record).join();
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
        RecordMessageConverter recordMessageConverter() {
            return new StringJacksonJsonMessageConverter();
        }

        @Bean
        OrdersListener ordersListener() {
            return new OrdersListener();
        }
    }

    static class OrdersListener {

        private final List<Order> orders = new CopyOnWriteArrayList<>();
        private final AtomicInteger poison = new AtomicInteger();
        private final AtomicInteger good = new AtomicInteger();

        // The bean is a proxy: its state is only reachable through methods.
        List<Order> orders() {
            return orders;
        }

        AtomicInteger poison() {
            return poison;
        }

        AtomicInteger good() {
            return good;
        }

        @Idempotent
        @KafkaListener(id = "boot-orders-listener", topics = "boot-orders")
        void onOrder(@Payload Order order, ConsumerRecord<String, String> record) {
            orders.add(order);
        }

        @Idempotent
        @KafkaListener(id = "boot-failing-listener", topics = "boot-failing")
        void onFailing(ConsumerRecord<String, String> record) {
            if (record.value().equals("poison")) {
                poison.incrementAndGet();
                throw new IllegalArgumentException("poison");
            }
            good.incrementAndGet();
        }
    }
}
