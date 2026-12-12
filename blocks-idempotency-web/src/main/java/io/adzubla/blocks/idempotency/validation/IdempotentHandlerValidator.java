package io.adzubla.blocks.idempotency.validation;

import io.adzubla.blocks.idempotency.annotation.Idempotent;
import io.adzubla.blocks.idempotency.config.IdempotencyProperties;
import io.adzubla.blocks.idempotency.startup.IdempotentAnnotationChecks;
import io.adzubla.blocks.idempotency.store.IdempotencyStore;
import io.adzubla.blocks.idempotency.store.IdempotencyStoreQualifiers;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.beans.factory.config.ConfigurableListableBeanFactory;
import org.springframework.core.ReactiveAdapterRegistry;
import org.springframework.core.ResolvableType;
import org.springframework.http.HttpEntity;
import org.springframework.web.context.request.async.DeferredResult;
import org.springframework.web.context.request.async.WebAsyncTask;
import org.springframework.web.method.HandlerMethod;
import org.springframework.web.servlet.mvc.method.annotation.RequestMappingHandlerMapping;
import org.springframework.web.servlet.mvc.method.annotation.ResponseBodyEmitter;
import org.springframework.web.servlet.mvc.method.annotation.StreamingResponseBody;

import java.lang.reflect.Method;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletionStage;

/**
 * Fails application startup with a clear message if any {@code @Idempotent}
 * handler is misconfigured: the transport-neutral {@link IdempotentAnnotationChecks}
 * (key strategy, ttl, store), or {@link #validateAsyncSupport
 * async support} (an asynchronous handler on a store whose reservation is
 * thread-bound, i.e. Postgres, is rejected). Runs once, after every
 * singleton (including {@link RequestMappingHandlerMapping}) has finished
 * initializing, so the full set of mapped handlers is available to scan.
 */
public class IdempotentHandlerValidator implements SmartInitializingSingleton {

    /** Return types Spring MVC completes on a different thread than the one that invoked the handler. */
    private static final List<Class<?>> ASYNC_RETURN_TYPES = List.of(Callable.class, WebAsyncTask.class,
            DeferredResult.class, CompletionStage.class, ResponseBodyEmitter.class, StreamingResponseBody.class);

    private static final Logger log = LoggerFactory.getLogger(IdempotentHandlerValidator.class);

    private final ConfigurableListableBeanFactory beanFactory;
    private final RequestMappingHandlerMapping handlerMapping;
    private final IdempotencyProperties properties;

    public IdempotentHandlerValidator(ConfigurableListableBeanFactory beanFactory, RequestMappingHandlerMapping handlerMapping,
            IdempotencyProperties properties) {
        this.beanFactory = beanFactory;
        this.handlerMapping = handlerMapping;
        this.properties = properties;
    }

    @Override
    public void afterSingletonsInstantiated() {
        Map<String, IdempotencyStore> storesByQualifier = IdempotencyStoreQualifiers.byQualifier(beanFactory);
        int validatedCount = 0;
        for (HandlerMethod handlerMethod : handlerMapping.getHandlerMethods().values()) {
            Method method = handlerMethod.getMethod();
            // Same lookup as IdempotencyInterceptor, so an @Idempotent declared on an interface method
            // (e.g. one generated from an OpenAPI spec) is validated as well as applied.
            Idempotent annotation = handlerMethod.getMethodAnnotation(Idempotent.class);
            if (annotation == null) {
                continue;
            }
            IdempotencyStore store = IdempotentAnnotationChecks.check(method, annotation, properties, storesByQualifier);
            String qualifier = IdempotentAnnotationChecks.storeQualifier(method, annotation, properties, storesByQualifier);
            validateAsyncSupport(method, store, qualifier);
            validatedCount++;
            log.info("Idempotent endpoint: {} strategy={} store={}", IdempotentAnnotationChecks.describe(method),
                    IdempotentAnnotationChecks.keyStrategy(annotation, Idempotent.IDEMPOTENCY_KEY_HEADER), qualifier);
        }
        // Reached only if every @Idempotent handler above passed validation -
        // any failure throws IllegalStateException and aborts startup instead.
        log.info("Idempotency configuration valid: {} @Idempotent endpoint(s) validated", validatedCount);
    }

    /**
     * Rejects an asynchronous handler on a store whose reservation is bound to the reserving
     * thread ({@link IdempotencyStore#supportsAsyncHandlers()} - Postgres): the handler would
     * finish on another thread, its result would never be committed, and the open reservation
     * would stay bound to a pooled servlet thread.
     */
    private static void validateAsyncSupport(Method method, IdempotencyStore store, String qualifier) {
        if (store.supportsAsyncHandlers() || !isAsyncReturnType(ResolvableType.forMethodReturnType(method))) {
            return;
        }
        throw new IllegalStateException(IdempotentAnnotationChecks.describe(method) + ": returns " + method.getGenericReturnType().getTypeName()
                + ", an async result, but store '" + qualifier + "' doesn't support async handlers - its reservation is "
                + "bound to the reserving thread. Make the handler synchronous, or use a store that supports async handlers");
    }

    private static boolean isAsyncReturnType(ResolvableType returnType) {
        Class<?> type = returnType.resolve(Object.class);
        if (HttpEntity.class.isAssignableFrom(type)) {
            // ResponseEntity<StreamingResponseBody>, ResponseEntity<DeferredResult<...>>, etc.
            return isAsyncReturnType(returnType.as(HttpEntity.class).getGeneric(0));
        }
        for (Class<?> asyncType : ASYNC_RETURN_TYPES) {
            if (asyncType.isAssignableFrom(type)) {
                return true;
            }
        }
        // Reactive types (Mono, Flux, ...) that Spring MVC adapts to an async result.
        return ReactiveAdapterRegistry.getSharedInstance().getAdapter(type) != null;
    }
}
