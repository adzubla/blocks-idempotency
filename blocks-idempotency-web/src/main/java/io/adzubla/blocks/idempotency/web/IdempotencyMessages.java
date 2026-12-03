package io.adzubla.blocks.idempotency.web;

import org.springframework.context.i18n.LocaleContextHolder;
import org.springframework.context.support.ResourceBundleMessageSource;

import java.nio.charset.StandardCharsets;

/**
 * The library's default {@code title}/{@code detail} texts for {@link IdempotencyException}s,
 * from its own namespaced bundle, so it never clashes with the application's
 * {@code messages.properties}.
 */
final class IdempotencyMessages {

    static final String BASENAME = "io/adzubla/blocks/idempotency/web/messages";

    private static final ResourceBundleMessageSource DEFAULTS = new ResourceBundleMessageSource();

    static {
        DEFAULTS.setBasename(BASENAME);
        DEFAULTS.setDefaultEncoding(StandardCharsets.UTF_8.name());
        // A locale with no bundle of its own gets the English root bundle, not the JVM's locale.
        DEFAULTS.setFallbackToSystemLocale(false);
    }

    private IdempotencyMessages() {
    }

    static String get(String key, String defaultMessage) {
        return DEFAULTS.getMessage(key, null, defaultMessage, LocaleContextHolder.getLocale());
    }
}
