package io.adzubla.blocks.idempotency.startup;

import io.adzubla.blocks.idempotency.annotation.Idempotent;
import io.adzubla.blocks.idempotency.config.IdempotencyProperties;
import io.adzubla.blocks.idempotency.store.IdempotencyStore;
import org.springframework.boot.convert.DurationStyle;

import java.lang.reflect.Method;
import java.util.Map;

/**
 * The startup checks on an {@link Idempotent} annotation that don't depend on the
 * transport: exactly one key strategy, a parseable {@code ttl}, and a store that exists.
 * Shared by the web validator and every messaging validator.
 */
public final class IdempotentAnnotationChecks {

    private IdempotentAnnotationChecks() {
    }

    /**
     * @param storesByQualifier every store bean, keyed by its qualifier
     * @return the store the method resolves to
     * @throws IllegalStateException if the annotation is misconfigured
     */
    public static IdempotencyStore check(Method method, Idempotent annotation, IdempotencyProperties properties,
            Map<String, IdempotencyStore> storesByQualifier) {
        checkKeyStrategy(method, annotation);
        checkTtl(method, annotation);
        return checkStore(method, storeQualifier(annotation, properties), storesByQualifier);
    }

    /** The store qualifier the annotation resolves to: its own, or the global default. */
    public static String storeQualifier(Idempotent annotation, IdempotencyProperties properties) {
        return annotation.store().isEmpty() ? properties.getDefaultStore() : annotation.store();
    }

    /** {@code header=...} or {@code fieldPath=...}, for the startup log. */
    public static String keyStrategy(Idempotent annotation) {
        return annotation.header().isEmpty() ? "fieldPath=" + annotation.fieldPath() : "header=" + annotation.header();
    }

    /** {@code Class.method()}, as error messages and the startup log name a handler. */
    public static String describe(Method method) {
        return method.getDeclaringClass().getSimpleName() + "." + method.getName() + "()";
    }

    private static void checkKeyStrategy(Method method, Idempotent annotation) {
        boolean hasHeader = !annotation.header().isEmpty();
        boolean hasFieldPath = !annotation.fieldPath().isEmpty();
        if (hasHeader == hasFieldPath) {
            throw new IllegalStateException(describe(method) + ": exactly one of header()/fieldPath() must be set, found "
                    + (hasHeader ? "both" : "neither"));
        }
    }

    private static void checkTtl(Method method, Idempotent annotation) {
        if (annotation.ttl().isEmpty()) {
            return;
        }
        try {
            DurationStyle.detectAndParse(annotation.ttl());
        } catch (IllegalArgumentException e) {
            throw new IllegalStateException(describe(method) + ": ttl '" + annotation.ttl() + "' is not a valid Duration", e);
        }
    }

    private static IdempotencyStore checkStore(Method method, String qualifier, Map<String, IdempotencyStore> storesByQualifier) {
        if (qualifier.isEmpty()) {
            throw new IllegalStateException(describe(method)
                    + ": no store configured - set store on @Idempotent or idempotency.default-store");
        }
        IdempotencyStore store = storesByQualifier.get(qualifier);
        if (store == null) {
            throw new IllegalStateException(describe(method) + ": no " + IdempotencyStore.class.getSimpleName()
                    + " bean found for store qualifier '" + qualifier + "' - is the idempotency-store-" + qualifier
                    + " module on the classpath?");
        }
        return store;
    }
}
