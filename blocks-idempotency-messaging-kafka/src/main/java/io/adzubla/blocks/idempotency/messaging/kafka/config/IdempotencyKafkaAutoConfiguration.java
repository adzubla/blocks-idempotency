package io.adzubla.blocks.idempotency.messaging.kafka.config;

import io.adzubla.blocks.idempotency.config.IdempotencyAutoConfiguration;
import io.adzubla.blocks.idempotency.config.IdempotencyProperties;
import io.adzubla.blocks.idempotency.engine.IdempotencyEngineRegistry;
import io.adzubla.blocks.idempotency.messaging.kafka.KafkaDeadLetterPublisher;
import io.adzubla.blocks.idempotency.messaging.kafka.KafkaErrorHandlers;
import io.adzubla.blocks.idempotency.messaging.kafka.KafkaIdempotencyAdvice;
import io.adzubla.blocks.idempotency.messaging.kafka.validation.KafkaIdempotentListenerValidator;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.AutoConfigureAfter;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.transaction.KafkaAwareTransactionManager;

/**
 * Kafka messaging auto-configuration: registers the {@link
 * KafkaIdempotencyAdvice} bean that intercepts every {@code @Idempotent} +
 * {@code @KafkaListener} method, plus the {@link KafkaDeadLetterPublisher} it
 * uses for terminal deliveries (collision, missing/invalid key).
 *
 * <p>{@code @AutoConfigureAfter(IdempotencyAutoConfiguration.class)} paired
 * with {@code @ConditionalOnBean(IdempotencyEngineRegistry.class)} mirrors
 * {@code IdempotencyWebAutoConfiguration}'s exact technique (ADR 0006):
 * without it, this class's condition could be evaluated before core's
 * {@code IdempotencyEngineRegistry} bean exists, and the advice would
 * silently never get registered.
 *
 * <p>The {@code KafkaTemplate} used for dead-lettering is resolved
 * optionally: an application with no producer configured simply can't
 * dead-letter, which only surfaces as a thrown exception the moment a
 * collision actually occurs, rather than blocking every {@code @Idempotent}
 * listener from being registered at all.
 *
 * <p>Also registers the {@link KafkaIdempotentListenerValidator}
 * that fails startup fast on a misconfigured {@code @Idempotent}
 * {@code @KafkaListener} method, including {@code whenInProgress=WAIT}
 * (ADR 0005) and one whose store qualifier resolves to no bean at all.
 */
@AutoConfiguration
@ConditionalOnClass(KafkaListener.class)
@AutoConfigureAfter(value = IdempotencyAutoConfiguration.class,
        name = "org.springframework.boot.kafka.autoconfigure.KafkaAutoConfiguration")
@ConditionalOnBean(IdempotencyEngineRegistry.class)
@EnableConfigurationProperties(IdempotencyKafkaProperties.class)
public class IdempotencyKafkaAutoConfiguration {

    @SuppressWarnings("rawtypes")
    @Bean
    public KafkaDeadLetterPublisher kafkaDeadLetterPublisher(ObjectProvider<KafkaTemplate> kafkaTemplateProvider,
            IdempotencyKafkaProperties kafkaProperties) {
        return new KafkaDeadLetterPublisher(kafkaTemplateProvider.getIfAvailable(), kafkaProperties.getDeadLetterSuffix());
    }

    @Bean
    public KafkaIdempotencyAdvice kafkaIdempotencyAdvice(IdempotencyEngineRegistry engineRegistry, IdempotencyProperties properties,
            KafkaDeadLetterPublisher deadLetterPublisher) {
        return new KafkaIdempotencyAdvice(engineRegistry, properties, deadLetterPublisher);
    }

    @Bean
    public KafkaIdempotentListenerValidator kafkaIdempotentListenerValidator(IdempotencyProperties properties) {
        return new KafkaIdempotentListenerValidator(properties);
    }

    /**
     * Spring Boot hands the single {@code CommonErrorHandler} bean to the container factory it
     * configures. Not registered when the application has its own, or uses Kafka transactions: such
     * a container has no error handler by default, but an {@code AfterRollbackProcessor}, and
     * giving it one would change how every listener's failures are handled.
     */
    @Bean
    @ConditionalOnMissingBean({CommonErrorHandler.class, KafkaAwareTransactionManager.class})
    public DefaultErrorHandler idempotencyKafkaErrorHandler() {
        return KafkaErrorHandlers.redeliverLaterWithoutLimit();
    }
}
