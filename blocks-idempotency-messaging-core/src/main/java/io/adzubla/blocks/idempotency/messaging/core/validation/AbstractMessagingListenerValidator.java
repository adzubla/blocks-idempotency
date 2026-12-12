package io.adzubla.blocks.idempotency.messaging.core.validation;

import io.adzubla.blocks.idempotency.annotation.Idempotent;
import io.adzubla.blocks.idempotency.annotation.Idempotent.WhenInProgress;
import io.adzubla.blocks.idempotency.config.IdempotencyProperties;
import io.adzubla.blocks.idempotency.policy.PolicyResolver;
import io.adzubla.blocks.idempotency.startup.IdempotentAnnotationChecks;
import io.adzubla.blocks.idempotency.startup.IdempotentMethodMatcher;
import io.adzubla.blocks.idempotency.store.IdempotencyStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.reflect.Method;
import java.util.Map;

/**
 * The startup checks shared by every message-listener broker, run on each {@code @Idempotent}
 * listener method core's {@code IdempotentPlacementValidator} finds: the same {@link
 * IdempotentAnnotationChecks} as HTTP, plus the WAIT-rejection rule from {@code
 * docs/adr/0005-messaging-wait-disabled.md}.
 *
 * <p>The broker-specific pieces are left to subclass seams: which listener annotation marks a
 * method ({@link #isListenerMethod}), the required message parameter ({@link #validateListener} -
 * the advice reads the key and fingerprint from a raw {@code ConsumerRecord}/{@code Message}, so
 * a POJO/{@code @Payload}-only listener would otherwise fail only at the first delivery), and the
 * wording of the WAIT rejection ({@link #waitNotSupportedMessage}).
 */
public abstract class AbstractMessagingListenerValidator implements IdempotentMethodMatcher {

    private static final Logger log = LoggerFactory.getLogger(AbstractMessagingListenerValidator.class);

    protected final IdempotencyProperties properties;

    protected AbstractMessagingListenerValidator(IdempotencyProperties properties) {
        this.properties = properties;
    }

    /** Broker seam: does {@code method} carry this broker's listener annotation (e.g. {@code @KafkaListener})? */
    protected abstract boolean isListenerMethod(Method method);

    /** Broker seam: fail if {@code method} doesn't accept this broker's raw message-parameter type. */
    protected abstract void validateListener(Method method, Idempotent annotation);

    /** Broker seam: the WAIT-rejection message, citing this broker's own reason for the ADR 0005 restriction. */
    protected abstract String waitNotSupportedMessage(Method method);

    /** Broker seam: broker name for the startup log (e.g. {@code "Kafka"}). */
    protected abstract String brokerName();

    /** Broker seam: the header used by a bare {@code @Idempotent}, as {@code MessageDelivery#defaultHeader()}. */
    protected String defaultHeader() {
        return Idempotent.IDEMPOTENCY_KEY_HEADER;
    }

    /** The advice matches both annotations on the method itself, not inherited ones. */
    @Override
    public final boolean intercepts(Method method) {
        return method.isAnnotationPresent(Idempotent.class) && isListenerMethod(method);
    }

    @Override
    public final void validate(Method method, Map<String, IdempotencyStore> storesByQualifier) {
        Idempotent annotation = method.getAnnotation(Idempotent.class);
        if (PolicyResolver.resolveWhenInProgress(annotation, properties) == WhenInProgress.WAIT) {
            throw new IllegalStateException(waitNotSupportedMessage(method));
        }
        IdempotentAnnotationChecks.check(method, annotation, properties, storesByQualifier);
        validateListener(method, annotation);
        log.info("Idempotent {} listener: {} strategy={} store={}", brokerName(), describe(method),
                IdempotentAnnotationChecks.keyStrategy(annotation, defaultHeader()),
                IdempotentAnnotationChecks.storeQualifier(method, annotation, properties, storesByQualifier));
    }

    protected static String describe(Method method) {
        return IdempotentAnnotationChecks.describe(method);
    }
}
