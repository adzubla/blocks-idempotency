package io.adzubla.blocks.idempotency.startup;

import io.adzubla.blocks.idempotency.annotation.Idempotent;
import io.adzubla.blocks.idempotency.store.IdempotencyStore;
import io.adzubla.blocks.idempotency.store.IdempotencyStoreQualifiers;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.aop.framework.autoproxy.AutoProxyUtils;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.beans.factory.config.ConfigurableListableBeanFactory;
import org.springframework.core.MethodIntrospector;
import org.springframework.core.annotation.MergedAnnotations;
import org.springframework.core.annotation.MergedAnnotations.SearchStrategy;

import java.lang.reflect.Method;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Fails application startup if {@code @Idempotent} is on a bean method the library never
 * intercepts, such as a service method or a {@code @KafkaHandler}: it would run
 * unprotected without any sign of it.
 *
 * <p>One rule: the method must be a request mapping, or be claimed by an {@link
 * IdempotentMethodMatcher} bean (one per messaging module), which then validates it. This is the
 * only scan of the beans; the web module validates request mappings from its own handler mapping. A request mapping is accepted
 * whether or not the web module is active, and matched by name because this module depends
 * on no transport: an application may start the same controllers without a web server, in
 * a test or a batch job, where no request can reach them.
 */
public class IdempotentPlacementValidator implements SmartInitializingSingleton {

    private static final Logger log = LoggerFactory.getLogger(IdempotentPlacementValidator.class);

    private static final String REQUEST_MAPPING = "org.springframework.web.bind.annotation.RequestMapping";

    private final ConfigurableListableBeanFactory beanFactory;

    public IdempotentPlacementValidator(ConfigurableListableBeanFactory beanFactory) {
        this.beanFactory = beanFactory;
    }

    @Override
    public void afterSingletonsInstantiated() {
        Collection<IdempotentMethodMatcher> matchers = beanFactory.getBeansOfType(IdempotentMethodMatcher.class).values();
        Map<String, IdempotencyStore> storesByQualifier = IdempotencyStoreQualifiers.byQualifier(beanFactory);
        for (String beanName : beanFactory.getBeanNamesForType(Object.class, true, false)) {
            for (Method method : idempotentMethods(beanName)) {
                List<IdempotentMethodMatcher> claimedBy = matchers.stream().filter(matcher -> matcher.intercepts(method)).toList();
                claimedBy.forEach(matcher -> matcher.validate(method, storesByQualifier));
                if (claimedBy.isEmpty() && !hierarchy(method).isPresent(REQUEST_MAPPING)) {
                    throw new IllegalStateException(IdempotentAnnotationChecks.describe(method)
                            + ": @Idempotent has no effect here - put it on a controller handler method, or directly on a "
                            + "@KafkaListener/@RabbitListener/@JmsListener method whose messaging module is on the classpath");
                }
            }
        }
    }

    private Set<Method> idempotentMethods(String beanName) {
        try {
            Class<?> type = AutoProxyUtils.determineTargetClass(beanFactory, beanName);
            return type == null ? Set.of() : MethodIntrospector.selectMethods(type,
                    (Method method) -> hierarchy(method).isPresent(Idempotent.class));
        } catch (Throwable unresolvable) {
            // A type missing from the classpath in some unrelated bean's signature. Spring's own
            // scan for @EventListener methods skips such a bean too.
            log.debug("Could not look for @Idempotent methods on bean '{}'", beanName, unresolvable);
            return Set.of();
        }
    }

    private static MergedAnnotations hierarchy(Method method) {
        return MergedAnnotations.from(method, SearchStrategy.TYPE_HIERARCHY);
    }
}
