package io.adzubla.blocks.idempotency.messaging.kafka;

import io.adzubla.blocks.idempotency.config.IdempotencyProperties;
import io.adzubla.blocks.idempotency.engine.IdempotencyEngineRegistry;
import io.adzubla.blocks.idempotency.messaging.core.AbstractMessagingIdempotencyAdvice;
import io.adzubla.blocks.idempotency.messaging.core.MessageDelivery;
import io.adzubla.blocks.idempotency.messaging.core.MessagingListenerId;
import io.adzubla.blocks.idempotency.messaging.core.UnsupportedMessagePayloadException;
import io.adzubla.blocks.idempotency.messaging.kafka.key.KafkaHeaderKeyStrategy;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.aspectj.lang.ProceedingJoinPoint;
import org.aspectj.lang.annotation.Around;
import org.aspectj.lang.annotation.Aspect;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;

import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.util.Optional;

/**
 * Intercepts every {@code @Idempotent} + {@code @KafkaListener} method via
 * Spring AOP - the same {@code @Around}-advice mechanism {@code
 * @Transactional} already uses on listener methods (no buffered-request
 * wrapping needed, unlike {@code web.IdempotencyFilter}/{@code
 * CachedBodyHttpServletRequest} - the message payload already arrives as a
 * plain method argument).
 *
 * <p>The broker-neutral decision skeleton (key resolution, fingerprinting, the
 * reserve/complete/release flow, and the full PRD §5 decision table) lives in
 * {@link AbstractMessagingIdempotencyAdvice}, shared with the RabbitMQ and JMS
 * modules. This class supplies only the Kafka-specific seams via a
 * {@link KafkaMessageDelivery}: reading the header/body off a {@link
 * ConsumerRecord}, and dead-lettering.
 *
 * <p><b>Dead-letter</b> (collision, missing/invalid key - PRD §5 terminal
 * cases no consumer-side retry resolves): the delivery is republished to its
 * dead-letter topic via {@link KafkaDeadLetterPublisher} and acked/skipped.
 *
 * <p>A delivery that can't be processed yet (store down with {@code onStoreFailure=CLOSED},
 * or key still in progress) throws {@link
 * io.adzubla.blocks.idempotency.messaging.core.RedeliverLaterException}. Whether the record is
 * then retried until it can be, or skipped once a retry budget runs out, is up to the container's
 * error handler: {@link KafkaErrorHandlers#redeliverLaterWithoutLimit()} is the one {@code
 * IdempotencyKafkaAutoConfiguration} registers. A {@code ConsumerRecord} value that
 * isn't a {@code byte[]}/{@code String} (or null) throws {@link
 * io.adzubla.blocks.idempotency.messaging.core.UnsupportedMessagePayloadException}.
 */
@Aspect
public class KafkaIdempotencyAdvice extends AbstractMessagingIdempotencyAdvice {

    private static final Logger log = LoggerFactory.getLogger(KafkaIdempotencyAdvice.class);

    private final KafkaDeadLetterPublisher deadLetterPublisher;

    public KafkaIdempotencyAdvice(IdempotencyEngineRegistry engineRegistry, IdempotencyProperties properties,
            KafkaDeadLetterPublisher deadLetterPublisher) {
        super(engineRegistry, properties);
        this.deadLetterPublisher = deadLetterPublisher;
    }

    @Around("@annotation(io.adzubla.blocks.idempotency.annotation.Idempotent) "
            + "&& @annotation(org.springframework.kafka.annotation.KafkaListener)")
    public Object aroundIdempotentListener(ProceedingJoinPoint joinPoint) throws Throwable {
        return handle(joinPoint);
    }

    @Override
    protected MessageDelivery deliveryOf(ProceedingJoinPoint joinPoint, Method method) {
        return new KafkaMessageDelivery(consumerRecordOf(joinPoint.getArgs(), method), listenerIdOf(method));
    }

    /** Kafka seam: reads header/body off a {@link ConsumerRecord} and routes terminal deliveries to the dead-letter topic. */
    private final class KafkaMessageDelivery implements MessageDelivery {

        private final ConsumerRecord<?, ?> record;
        private final String listenerId;

        private KafkaMessageDelivery(ConsumerRecord<?, ?> record, String listenerId) {
            this.record = record;
            this.listenerId = listenerId;
        }

        @Override
        public String destination() {
            return record.topic();
        }

        @Override
        public String listenerId() {
            return listenerId;
        }

        @Override
        public byte[] body() {
            Object value = record.value();
            if (value instanceof byte[] bytes) {
                return bytes;
            }
            if (value instanceof String s) {
                return s.getBytes(StandardCharsets.UTF_8);
            }
            if (value == null) {
                // A tombstone carries no payload - fingerprinted as an empty body.
                return new byte[0];
            }
            throw new UnsupportedMessagePayloadException("@Idempotent @KafkaListener " + listenerId + " on topic "
                    + record.topic() + " received a " + value.getClass().getName() + " value, but idempotency "
                    + "fingerprints the raw payload: use a byte[] or String value deserializer "
                    + "(ByteArrayDeserializer/StringDeserializer) and deserialize inside the listener");
        }

        @Override
        public Optional<String> resolveHeaderKey(String headerName) {
            return KafkaHeaderKeyStrategy.resolve(record.headers(), headerName);
        }

        @Override
        public Object deadLetter(String reason, String value) {
            // WARN: the listener never sees this record, and to Kafka it looks consumed.
            log.warn("Idempotency {} - moving the record to {}: topic={} partition={} offset={} listener={} key={}", reason,
                    deadLetterPublisher.deadLetterTopic(record), record.topic(), record.partition(), record.offset(), listenerId, value);
            deadLetterPublisher.publish(record);
            return null;
        }
    }

    private static ConsumerRecord<?, ?> consumerRecordOf(Object[] args, Method method) {
        for (Object arg : args) {
            if (arg instanceof ConsumerRecord<?, ?> record) {
                return record;
            }
        }
        throw new IllegalStateException(
                "@Idempotent @KafkaListener method " + method.getDeclaringClass().getSimpleName() + "." + method.getName()
                        + "() must accept a ConsumerRecord<?, ?> parameter for key resolution");
    }

    private static String listenerIdOf(Method method) {
        return MessagingListenerId.resolve(method.getAnnotation(KafkaListener.class).id(), method);
    }
}
