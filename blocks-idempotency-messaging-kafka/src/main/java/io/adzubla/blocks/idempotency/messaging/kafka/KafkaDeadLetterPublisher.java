package io.adzubla.blocks.idempotency.messaging.kafka;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.kafka.core.KafkaTemplate;

import java.time.Duration;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Publishes a delivery to its dead-letter topic (source topic + a configured
 * suffix, {@code idempotency.kafka.dead-letter-suffix}, default {@code
 * ".DLT"} - the same convention Spring Kafka's own {@code
 * DeadLetterPublishingRecoverer} defaults to) instead of invoking the
 * listener - the terminal cases from the PRD §5 action-mapping table
 * (collision, missing/invalid key) where no
 * consumer-side retry can resolve the delivery.
 *
 * <p>Holds the application's {@link KafkaTemplate} as a raw type
 * deliberately: an application's own template is typically parameterized to
 * its own key/value types (e.g. {@code KafkaTemplate<String, String>}), and
 * Spring's generic-aware injection only matches an exact parameterization -
 * a raw-typed dependency here lets this infrastructure bean bind to whatever
 * template the application already has, republishing the original
 * key/value/headers unchanged without needing to know their type.
 */
@SuppressWarnings({"unchecked", "rawtypes"})
public class KafkaDeadLetterPublisher {

    /** Same as the default of Spring Kafka's own {@code DeadLetterPublishingRecoverer}. */
    private static final Duration SEND_TIMEOUT = Duration.ofSeconds(30);

    private final KafkaTemplate kafkaTemplate;
    private final String deadLetterSuffix;

    public KafkaDeadLetterPublisher(KafkaTemplate kafkaTemplate, String deadLetterSuffix) {
        this.kafkaTemplate = kafkaTemplate;
        this.deadLetterSuffix = deadLetterSuffix;
    }

    /**
     * Republishes {@code record}'s key/value/headers, unchanged, to its dead-letter topic, and waits
     * for the broker to accept it: the caller acks the original as soon as this returns.
     *
     * @throws IllegalStateException if the send fails or isn't confirmed in time
     */
    public void publish(ConsumerRecord<?, ?> record) {
        if (kafkaTemplate == null) {
            throw new IllegalStateException("Idempotency dead-letter routing required for topic=" + record.topic()
                    + " but no KafkaTemplate bean is configured to publish to " + deadLetterTopic(record));
        }
        try {
            kafkaTemplate.send(new ProducerRecord(deadLetterTopic(record), null, record.key(), record.value(), record.headers()))
                    .get(SEND_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        } catch (ExecutionException e) {
            throw sendFailed(record, e.getCause());
        } catch (TimeoutException e) {
            throw sendFailed(record, e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw sendFailed(record, e);
        }
    }

    private IllegalStateException sendFailed(ConsumerRecord<?, ?> record, Throwable cause) {
        return new IllegalStateException("Idempotency dead-letter publish to " + deadLetterTopic(record)
                + " failed - message not acked, awaiting redelivery", cause);
    }

    private String deadLetterTopic(ConsumerRecord<?, ?> record) {
        return record.topic() + deadLetterSuffix;
    }
}
