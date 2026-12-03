package io.adzubla.blocks.idempotency.web;

import io.adzubla.blocks.idempotency.engine.RejectReason;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.ErrorResponseException;

import java.net.URI;

/**
 * Base type for the exceptions {@link IdempotencyInterceptor} throws instead of
 * writing the response directly. Thrown from {@code preHandle}, which runs
 * inside {@code DispatcherServlet}'s normal dispatch, so it reaches Spring's
 * {@code HandlerExceptionResolver} chain exactly like an exception thrown from
 * a handler method - {@link IdempotencyExceptionHandler} is the library's own
 * fallback {@code @ControllerAdvice} for these, but an application can declare
 * an {@code @ExceptionHandler} for any of these types (or this common
 * supertype) in its own {@code @ControllerAdvice} to override the response.
 *
 * <p>Each one is an {@link ErrorResponseException} that carries its whole
 * response (see ADR 0008): its status, the {@code Idempotency-Reject-Reason}
 * header (see ADR 0002) - plus {@code Retry-After} on
 * {@link IdempotencyConflictException} - and an RFC 9457 {@link ProblemDetail}
 * body with a stable {@code code} property ({@code IDEMPOTENCY_<REASON>}, see
 * {@link #code()}) and a {@code type} of {@code urn:problem-type:idempotency-<reason>}.
 * So whichever advice handles it - the library's, Spring's own
 * {@code ResponseEntityExceptionHandler}, or an application error handler built
 * on it - the client gets the same response, without depending on advice order.
 *
 * <p>{@code title} and {@code detail} are translated from the library's bundle
 * ({@value IdempotencyMessages#BASENAME}, English and pt_BR) for the request's
 * locale, and can be overridden from the application's {@code MessageSource}
 * with the keys {@code error.idempotency-<reason>.title} and
 * {@code .detail}, e.g. {@code error.idempotency-collision.title}.
 */
public sealed abstract class IdempotencyException extends ErrorResponseException
        permits IdempotencyKeyRequiredException, IdempotencyKeyInvalidException, IdempotencyCollisionException,
                IdempotencyConflictException, IdempotencyResponseUnavailableException, IdempotencyFailClosedException,
                IdempotencyRequestTooLargeException {

    /** The prefix of every idempotency problem {@code type}; the rest is {@code idempotency-<reason>}. */
    public static final String TYPE_PREFIX = "urn:problem-type:";

    private final HttpStatus status;
    private final RejectReason reason;
    private final String message;

    protected IdempotencyException(HttpStatus status, RejectReason reason, String message) {
        super(status, ProblemDetail.forStatus(status), null, messageKey(reason, "detail"), null);
        this.status = status;
        this.reason = reason;
        this.message = message;
        // Defaults from the library's bundle, resolved now: the interceptor runs inside the
        // DispatcherServlet, so the request's locale is already known. An application MessageSource
        // that defines the same keys overrides them when the response is written.
        getBody().setType(URI.create(TYPE_PREFIX + slug(reason)));
        getBody().setTitle(IdempotencyMessages.get(messageKey(reason, "title"), status.getReasonPhrase()));
        getBody().setDetail(IdempotencyMessages.get(messageKey(reason, "detail"), message));
        getBody().setProperty("code", code(reason));
        getHeaders().set(RejectReason.HEADER_NAME, reason.wireValue());
    }

    /** The response status. */
    public HttpStatus status() {
        return status;
    }

    /** The value written to {@code Idempotency-Reject-Reason}. */
    public RejectReason reason() {
        return reason;
    }

    /** The stable {@code code} of the problem body: {@code IDEMPOTENCY_} followed by the reason, e.g. {@code IDEMPOTENCY_COLLISION}. */
    public String code() {
        return code(reason);
    }

    @Override
    public String getTitleMessageCode() {
        return messageKey(reason, "title");
    }

    /** The plain description given at construction, not {@link ErrorResponseException}'s status-and-body summary. */
    @Override
    public String getMessage() {
        return message;
    }

    static String code(RejectReason reason) {
        return "IDEMPOTENCY_" + reason.name();
    }

    private static String slug(RejectReason reason) {
        return "idempotency-" + reason.wireValue().replace('_', '-');
    }

    private static String messageKey(RejectReason reason, String part) {
        return "error." + slug(reason) + "." + part;
    }
}
