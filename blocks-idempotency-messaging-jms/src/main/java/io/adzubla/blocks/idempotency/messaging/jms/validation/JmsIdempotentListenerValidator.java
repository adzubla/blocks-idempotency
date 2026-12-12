package io.adzubla.blocks.idempotency.messaging.jms.validation;

import io.adzubla.blocks.idempotency.annotation.Idempotent;
import io.adzubla.blocks.idempotency.config.IdempotencyProperties;
import io.adzubla.blocks.idempotency.messaging.core.validation.AbstractMessagingListenerValidator;
import io.adzubla.blocks.idempotency.messaging.jms.key.JmsHeaderKeyStrategy;
import jakarta.jms.Message;
import org.springframework.jms.annotation.JmsListener;

import java.lang.reflect.Method;

/**
 * JMS-specific specialization of {@link AbstractMessagingListenerValidator}
 * (the counterpart of the Kafka and RabbitMQ validators): the shared {@code header}/{@code
 * fieldPath}/{@code ttl}/{@code store}/WAIT checks
 * live in the base; this class supplies only the JMS-specific seams
 * - the {@code @JmsListener} marker, the {@link Message} parameter
 * requirement (the advice resolves the key and fingerprint from it, so a
 * POJO/{@code @Payload}-only listener would otherwise fail only at the first
 * delivery), and the WAIT-rejection reason from {@code
 * docs/adr/0005-messaging-wait-disabled.md} (blocking a listener container
 * thread in {@code store.await()} risks similar container-level disruption to
 * a Kafka rebalance or a stalled RabbitMQ consumer, and is redundant given
 * JMS's own broker-native redelivery).
 */
public class JmsIdempotentListenerValidator extends AbstractMessagingListenerValidator {

    public JmsIdempotentListenerValidator(IdempotencyProperties properties) {
        super(properties);
    }

    @Override
    protected boolean isListenerMethod(Method method) {
        return method.isAnnotationPresent(JmsListener.class);
    }

    @Override
    protected void validateListener(Method method, Idempotent annotation) {
        if (!annotation.header().isEmpty() && !isPropertyName(annotation.header())) {
            throw new IllegalStateException(describe(method) + ": header '" + annotation.header() + "' is not a valid JMS property "
                    + "name, which can't contain hyphens or dots - use a name such as '" + defaultHeader() + "', the default");
        }
        for (Class<?> parameterType : method.getParameterTypes()) {
            if (Message.class.isAssignableFrom(parameterType)) {
                return;
            }
        }
        throw new IllegalStateException(describe(method) + ": must accept a " + Message.class.getName()
                + " parameter for key resolution (a POJO/@Payload-only @JmsListener is not supported)");
    }

    /** JMS only allows property names that are valid Java identifiers. */
    private static boolean isPropertyName(String name) {
        return Character.isJavaIdentifierStart(name.charAt(0)) && name.chars().allMatch(Character::isJavaIdentifierPart);
    }

    @Override
    protected String waitNotSupportedMessage(Method method) {
        return describe(method) + ": whenInProgress=WAIT is not supported on a @JmsListener method "
                + "(blocking a listener container thread in store.await() risks similar container-level disruption to a "
                + "Kafka rebalance or a stalled RabbitMQ consumer, and is redundant given JMS's own broker-native redelivery) "
                + "- set whenInProgress=REJECT on @Idempotent or idempotency.default-when-in-progress";
    }

    @Override
    protected String defaultHeader() {
        return JmsHeaderKeyStrategy.DEFAULT_PROPERTY;
    }

    @Override
    protected String brokerName() {
        return "JMS";
    }
}
