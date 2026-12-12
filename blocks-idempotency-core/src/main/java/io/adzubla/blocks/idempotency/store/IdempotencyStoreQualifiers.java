package io.adzubla.blocks.idempotency.store;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.config.ConfigurableListableBeanFactory;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Resolves every {@link IdempotencyStore} bean in the context to the qualifier(s)
 * a {@code @Idempotent(store = ...)}/{@code idempotency.default-store} value can
 * address it by: its bean name, and, if present, the {@code @Qualifier} on its
 * {@code @Bean} factory method (the convention every store module uses, e.g.
 * {@code @Bean @Qualifier("redis")} - see the web module's {@code
 * IdempotentHandlerValidator}, the original home of this resolution logic, and {@link
 * io.adzubla.blocks.idempotency.engine.IdempotencyEngineRegistry}, which uses it
 * to route each request to the store its endpoint asked for.
 */
public final class IdempotencyStoreQualifiers {

    private IdempotencyStoreQualifiers() {
    }

    public static Map<String, IdempotencyStore> byQualifier(ConfigurableListableBeanFactory beanFactory) {
        Map<String, IdempotencyStore> stores = new LinkedHashMap<>();
        for (String beanName : beanFactory.getBeanNamesForType(IdempotencyStore.class)) {
            IdempotencyStore store = beanFactory.getBean(beanName, IdempotencyStore.class);
            stores.put(beanName, store);
            Qualifier qualifierAnnotation = beanFactory.findAnnotationOnBean(beanName, Qualifier.class);
            if (qualifierAnnotation != null) {
                stores.put(qualifierAnnotation.value(), store);
            }
        }
        return stores;
    }

    /**
     * The qualifier of the store an {@code @Idempotent} method uses: its own {@code store}, else the
     * global default, else the only store there is.
     *
     * @param annotationStore   the annotation's {@code store}, empty if unset
     * @param defaultStore      {@code idempotency.default-store}, empty if unset
     * @param storesByQualifier the result of {@link #byQualifier}
     * @return the qualifier, which may match no store when it was set explicitly
     * @throws IllegalStateException if neither is set and there are several stores
     */
    public static String resolve(String annotationStore, String defaultStore, Map<String, IdempotencyStore> storesByQualifier) {
        if (!annotationStore.isEmpty()) {
            return annotationStore;
        }
        if (!defaultStore.isEmpty()) {
            return defaultStore;
        }
        // A store is listed under its bean name and then its @Qualifier: the last one is the name to show.
        Map<IdempotencyStore, String> nameByStore = new LinkedHashMap<>();
        storesByQualifier.forEach((qualifier, store) -> nameByStore.put(store, qualifier));
        if (nameByStore.size() != 1) {
            throw new IllegalStateException("no store configured - set store on @Idempotent or idempotency.default-store to one of "
                    + nameByStore.values());
        }
        return nameByStore.values().iterator().next();
    }
}
