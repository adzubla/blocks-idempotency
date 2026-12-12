package io.adzubla.blocks.idempotency.messaging.jms.key;

import jakarta.jms.JMSException;
import jakarta.jms.JMSRuntimeException;
import jakarta.jms.Message;

import java.util.Optional;

/**
 * Header strategy: the effective key's raw value comes from a
 * producer-supplied JMS message string property (see {@code CONTEXT.md} — Key
 * Resolution Strategy; the {@code Message.getStringProperty(...)} equivalent
 * of {@code web.key.HeaderKeyStrategy} and the Kafka/RabbitMQ modules' own
 * header strategies).
 *
 * <p>JMS property names must obey the message-selector identifier syntax (JMS
 * spec §3.5.1) - Java-identifier-like, no hyphens - so the default is {@link
 * #DEFAULT_PROPERTY} rather than HTTP's {@code Idempotency-Key}.
 */
public final class JmsHeaderKeyStrategy {

    /** The property a bare {@code @Idempotent} reads: JMS property names can't contain hyphens. */
    public static final String DEFAULT_PROPERTY = "IdempotencyKey";

    private JmsHeaderKeyStrategy() {
    }

    /** Resolves the raw key from the string property named {@code propertyName}, absent if missing or blank. */
    public static Optional<String> resolve(Message message, String propertyName) {
        String value;
        try {
            value = message.getStringProperty(propertyName);
        } catch (JMSException e) {
            throw new JMSRuntimeException("Failed to read idempotency key property '" + propertyName + "'", e.getErrorCode(), e);
        }
        return value == null || value.isBlank() ? Optional.empty() : Optional.of(value);
    }
}
