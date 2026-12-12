package io.adzubla.blocks.idempotency.startup;

import com.jayway.jsonpath.InvalidPathException;
import com.jayway.jsonpath.JsonPath;
import io.adzubla.blocks.idempotency.annotation.Idempotent;
import io.adzubla.blocks.idempotency.config.IdempotencyProperties;
import io.adzubla.blocks.idempotency.store.IdempotencyStore;
import io.adzubla.blocks.idempotency.store.IdempotencyStoreQualifiers;
import org.springframework.boot.convert.DurationStyle;

import java.lang.reflect.Method;
import java.util.Map;

/**
 * The startup checks on an {@link Idempotent} annotation that don't depend on the
 * transport: one key strategy, a usable {@code fieldPath}, a parseable {@code ttl}, and a store that exists.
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
        return checkStore(method, storeQualifier(method, annotation, properties, storesByQualifier), storesByQualifier);
    }

    /** The store qualifier the annotation resolves to, see {@link IdempotencyStoreQualifiers#resolve}. */
    public static String storeQualifier(Method method, Idempotent annotation, IdempotencyProperties properties,
            Map<String, IdempotencyStore> storesByQualifier) {
        try {
            return IdempotencyStoreQualifiers.resolve(annotation.store(), properties.getDefaultStore(), storesByQualifier);
        } catch (IllegalStateException e) {
            throw new IllegalStateException(describe(method) + ": " + e.getMessage(), e);
        }
    }

    /** The header the key is read from when the annotation has no {@code fieldPath}. */
    public static String header(Idempotent annotation, String defaultHeader) {
        return annotation.header().isEmpty() ? defaultHeader : annotation.header();
    }

    /** {@code header=...} or {@code fieldPath=...}, for the startup log. */
    public static String keyStrategy(Idempotent annotation, String defaultHeader) {
        return annotation.fieldPath().isEmpty() ? "header=" + header(annotation, defaultHeader) : "fieldPath=" + annotation.fieldPath();
    }

    /** {@code Class.method()}, as error messages and the startup log name a handler. */
    public static String describe(Method method) {
        return method.getDeclaringClass().getSimpleName() + "." + method.getName() + "()";
    }

    private static void checkKeyStrategy(Method method, Idempotent annotation) {
        if (annotation.fieldPath().isEmpty()) {
            return;
        }
        if (!annotation.header().isEmpty()) {
            throw new IllegalStateException(describe(method) + ": set header() or fieldPath(), not both");
        }
        boolean singleValue;
        try {
            singleValue = JsonPath.compile(annotation.fieldPath()).isDefinite();
        } catch (InvalidPathException e) {
            throw new IllegalStateException(describe(method) + ": fieldPath '" + annotation.fieldPath() + "' is not a valid JSONPath", e);
        }
        if (!singleValue) {
            throw new IllegalStateException(describe(method) + ": fieldPath '" + annotation.fieldPath()
                    + "' can match several values - it must point to exactly one");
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
        IdempotencyStore store = storesByQualifier.get(qualifier);
        if (store == null) {
            throw new IllegalStateException(describe(method) + ": no " + IdempotencyStore.class.getSimpleName()
                    + " bean found for store qualifier '" + qualifier + "' - is the idempotency-store-" + qualifier
                    + " module on the classpath?");
        }
        return store;
    }
}
