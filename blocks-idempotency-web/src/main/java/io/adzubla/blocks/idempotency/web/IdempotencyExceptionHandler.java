package io.adzubla.blocks.idempotency.web;

import org.springframework.context.MessageSource;
import org.springframework.context.i18n.LocaleContextHolder;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

/**
 * Default translation of the library's {@link IdempotencyException}s into
 * {@code application/problem+json} responses (see ADR 0008): the status, the
 * headers and the RFC 9457 body each exception carries. Every one has
 * {@code Idempotency-Reject-Reason} (see ADR 0002); only
 * {@link IdempotencyConflictException} additionally has {@code Retry-After},
 * since it alone is the "resend with the same key" case.
 *
 * <p>{@code title} and {@code detail} are looked up in the application's
 * {@link MessageSource} first, through the exception's message codes, so an
 * application can reword or translate them; the library's own texts are the
 * default. This is what Spring's {@code ResponseEntityExceptionHandler} does
 * for any {@code ErrorResponseException}, so an application error handler
 * built on it answers these exceptions the same way, whichever advice runs
 * first.
 *
 * <p>Ordered last ({@link Ordered#LOWEST_PRECEDENCE}) so an application's own
 * {@code @ControllerAdvice} can override any single one of these by declaring
 * an {@code @ExceptionHandler} for the same exception type (or
 * {@link IdempotencyException} itself).
 */
@RestControllerAdvice
@Order(Ordered.LOWEST_PRECEDENCE)
public class IdempotencyExceptionHandler {

    private final MessageSource messageSource;

    /** Answers with the library's own texts only. */
    public IdempotencyExceptionHandler() {
        this(null);
    }

    /** Lets {@code messageSource} override the library's texts; may be {@code null}. */
    public IdempotencyExceptionHandler(MessageSource messageSource) {
        this.messageSource = messageSource;
    }

    @ExceptionHandler(IdempotencyException.class)
    public ResponseEntity<ProblemDetail> handle(IdempotencyException ex) {
        ProblemDetail body = ex.updateAndGetBody(messageSource, LocaleContextHolder.getLocale());
        return ResponseEntity.status(ex.getStatusCode()).headers(ex.getHeaders()).body(body);
    }
}
