package io.adzubla.blocks.idempotency.messaging.core;

import io.adzubla.blocks.idempotency.annotation.Idempotent;
import io.adzubla.blocks.idempotency.config.IdempotencyProperties;
import io.adzubla.blocks.idempotency.engine.EngineDecision;
import io.adzubla.blocks.idempotency.engine.IdempotencyEngine;
import io.adzubla.blocks.idempotency.engine.IdempotencyEngineRegistry;
import io.adzubla.blocks.idempotency.engine.RejectReason;
import io.adzubla.blocks.idempotency.fingerprint.Fingerprint;
import io.adzubla.blocks.idempotency.key.BodyFieldKeyStrategy;
import io.adzubla.blocks.idempotency.key.KeyFormat;
import io.adzubla.blocks.idempotency.model.Body;
import io.adzubla.blocks.idempotency.model.CachedResponse;
import io.adzubla.blocks.idempotency.model.EffectiveKey;
import io.adzubla.blocks.idempotency.policy.IdempotencyPolicy;
import io.adzubla.blocks.idempotency.policy.PolicyResolver;
import io.adzubla.blocks.idempotency.startup.IdempotentAnnotationChecks;
import org.aspectj.lang.ProceedingJoinPoint;
import org.aspectj.lang.reflect.MethodSignature;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;

import java.lang.reflect.Method;
import java.util.Optional;

/**
 * The broker-neutral {@code @Around}-advice skeleton (before/complete/release
 * call sequence against the {@link IdempotencyEngine}, plus the full PRD §5
 * decision-to-action mapping) shared by every message-listener broker. A
 * concrete subclass in each broker module supplies the {@code @Aspect} +
 * {@code @Around} pointcut (which annotation pair to intercept) and adapts the
 * intercepted arguments to a {@link MessageDelivery} via {@link #deliveryOf};
 * everything below the seam - key resolution order, size/charset validation,
 * fingerprinting, the reserve/complete/release flow, and the decision table -
 * is identical across brokers and lives here, so the brokers cannot drift apart.
 *
 * <p>The one action whose <em>mechanism</em> genuinely differs between brokers,
 * dead-lettering a poison message, is delegated to {@link
 * MessageDelivery#deadLetter}. A delivery that can't be processed yet - the store is
 * down and the posture is {@code CLOSED}, or its key is still in progress - is neither
 * acked nor dead-lettered: it fails with a {@link RedeliverLaterException} so the
 * broker redelivers it (ADR 0005, amended). {@code
 * whenInProgress=WAIT} is disabled for v1 (ADR 0005, enforced at startup by
 * {@code AbstractMessagingListenerValidator}), so {@link RejectReason#RELEASED}/
 * {@link RejectReason#TIMEOUT} (WAIT-only outcomes) aren't expected to reach
 * this advice - a stray occurrence falls through to the catch-all thrown
 * exception below rather than being silently ack-skipped.
 *
 * <p>Ordered just outside {@code @Transactional} (whose default order is the lowest
 * precedence), so a transaction on the listener itself commits before the key is
 * completed. The other way round, a failed commit would leave the key completed and
 * the redelivery would be skipped as a duplicate, losing the message.
 */
@Order(Ordered.LOWEST_PRECEDENCE - 1)
public abstract class AbstractMessagingIdempotencyAdvice {

    private static final Logger log = LoggerFactory.getLogger(AbstractMessagingIdempotencyAdvice.class);

    protected final IdempotencyEngineRegistry engineRegistry;
    protected final IdempotencyProperties properties;

    protected AbstractMessagingIdempotencyAdvice(IdempotencyEngineRegistry engineRegistry, IdempotencyProperties properties) {
        this.engineRegistry = engineRegistry;
        this.properties = properties;
    }

    /**
     * Broker seam: adapt the intercepted invocation to a {@link MessageDelivery}. Called once per
     * delivery, before any engine interaction. Implementations extract the raw broker message from
     * {@code joinPoint.getArgs()} and resolve the listener id from {@code method}.
     */
    protected abstract MessageDelivery deliveryOf(ProceedingJoinPoint joinPoint, Method method);

    /**
     * Runs one intercepted {@code @Idempotent} listener delivery through the reserve/complete/release
     * flow and the PRD §5 decision table. A concrete broker subclass calls this from its {@code
     * @Around} advice method.
     */
    protected final Object handle(ProceedingJoinPoint joinPoint) throws Throwable {
        Method method = ((MethodSignature) joinPoint.getSignature()).getMethod();
        Idempotent annotation = method.getAnnotation(Idempotent.class);
        MessageDelivery delivery = deliveryOf(joinPoint, method);

        IdempotencyPolicy policy = PolicyResolver.resolve(annotation, properties);
        Body body = Body.of(delivery.body());

        Optional<String> rawKey = annotation.fieldPath().isEmpty()
                ? delivery.resolveHeaderKey(IdempotentAnnotationChecks.header(annotation, delivery.defaultHeader()))
                : BodyFieldKeyStrategy.resolve(body, annotation.fieldPath());
        if (rawKey.isEmpty()) {
            if (policy.keyRequired()) {
                return delivery.deadLetter("key missing but required ("
                        + IdempotentAnnotationChecks.keyStrategy(annotation, delivery.defaultHeader()) + ")", "n/a");
            }
            // keyRequired=false: protection is a client opt-in - pass through unprotected, nothing cached.
            return joinPoint.proceed();
        }
        if (!KeyFormat.isValid(rawKey.get(), properties.getKey().getMaxLength())) {
            return delivery.deadLetter(KeyFormat.describeInvalid(rawKey.get(), properties.getKey().getMaxLength()), "n/a");
        }

        EffectiveKey key = MessagingEffectiveKeyFactory.create(delivery.destination(), delivery.listenerId(), rawKey.get());
        String fingerprint = Fingerprint.sha256(key.route(), key.handler(), body);

        IdempotencyEngine engine = engineRegistry.engine(annotation.store());
        EngineDecision decision = engine.before(key, fingerprint, properties.getLockTtl(), policy.onStoreFailure(),
                policy.whenInProgress(), properties.getWaitTimeout());

        if (decision instanceof EngineDecision.Proceed proceed) {
            try {
                Object result = joinPoint.proceed();
                engine.complete(key, proceed.fenceToken(), CachedResponse.empty(), policy.ttl());
                return result;
            } catch (Throwable t) {
                engine.release(key, proceed.fenceToken());
                throw t;
            }
        }
        if (decision instanceof EngineDecision.ProceedUnprotected) {
            // The store is down and the posture is fail-open: run the listener unprotected.
            return joinPoint.proceed();
        }
        if (decision instanceof EngineDecision.AlreadyProcessed) {
            log.debug("Duplicate delivery acked without re-invoking the listener: destination={} listener={} key={}",
                    key.route(), key.handler(), key.value());
            return null;
        }
        if (decision instanceof EngineDecision.Collision) {
            return delivery.deadLetter("collision (fingerprint mismatch)", key.value());
        }
        if (decision instanceof EngineDecision.Reject reject && reject.reason() == RejectReason.IN_PROGRESS) {
            // Not acked: the in-progress holder may be a crashed or failed primary whose stale
            // lock outlives it, and this may be the broker's redelivery of that very message
            // (ADR 0005, amended). Failing it hands it back to the broker until the key resolves.
            log.debug("Delivery of an in-progress key failed for broker redelivery: destination={} listener={} key={}",
                    key.route(), key.handler(), key.value());
            throw new DeliveryInProgressException("Idempotency key still in progress for destination=" + key.route()
                    + " listener=" + key.handler() + " - delivery not acked, awaiting broker redelivery");
        }
        if (decision instanceof EngineDecision.FailClosed) {
            // Transient trouble, not a poison message: hand it back to the broker. The engine has logged the outage.
            throw new RedeliverLaterException("Idempotency store unavailable (onStoreFailure=CLOSED) for destination=" + key.route()
                    + " listener=" + key.handler() + " - listener not invoked, delivery not acked, awaiting broker redelivery");
        }
        throw new IllegalStateException("Idempotency decision " + decision + " is not yet handled for destination="
                + delivery.destination() + " listener=" + delivery.listenerId());
    }
}
