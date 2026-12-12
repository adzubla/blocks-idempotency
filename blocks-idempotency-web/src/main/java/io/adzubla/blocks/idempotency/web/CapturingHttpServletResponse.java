package io.adzubla.blocks.idempotency.web;

import jakarta.servlet.http.HttpServletResponse;
import jakarta.servlet.http.HttpServletResponseWrapper;
import org.springframework.web.util.ContentCachingResponseWrapper;

import java.io.IOException;

/**
 * A response wrapper that writes straight through until {@link
 * #startCapture()} is called, and from then on buffers the body in a {@link
 * ContentCachingResponseWrapper} so it can be captured for caching, or replaced if the
 * effect is rolled back, before {@link #copyBodyToResponse()} sends it to the client.
 *
 * <p>{@link IdempotencyFilter} wraps every response before the handler is
 * known; only a request {@link IdempotencyInterceptor} actually reserves a
 * key for is ever buffered. Every other response - streaming, server-sent
 * events, large downloads, async results - is written exactly as it would be
 * without the library.
 */
public class CapturingHttpServletResponse extends HttpServletResponseWrapper {

    private volatile ContentCachingResponseWrapper capture;

    public CapturingHttpServletResponse(HttpServletResponse response) {
        super(response);
    }

    /** Starts buffering the whole body. Must be called before the handler obtains the output stream or writer. */
    public void startCapture() {
        if (capture == null) {
            capture = new ContentCachingResponseWrapper((HttpServletResponse) getResponse());
            setResponse(capture);
        }
    }

    @Override
    public void sendRedirect(String location) throws IOException {
        sendRedirect(location, SC_FOUND, true);
    }

    @Override
    public void sendRedirect(String location, int status) throws IOException {
        sendRedirect(location, status, true);
    }

    @Override
    public void sendRedirect(String location, boolean clearBuffer) throws IOException {
        sendRedirect(location, SC_FOUND, clearBuffer);
    }

    /**
     * While capturing, only sets the status and {@code Location}. {@link ContentCachingResponseWrapper}
     * would send the redirect at once, before the store has committed the effect it points to.
     */
    @Override
    public void sendRedirect(String location, int status, boolean clearBuffer) throws IOException {
        if (capture == null) {
            super.sendRedirect(location, status, clearBuffer);
            return;
        }
        if (clearBuffer) {
            resetBuffer();
        }
        setStatus(status);
        setHeader("Location", location);
    }

    /** Sends the buffered body, if any was captured, to the client. */
    public void copyBodyToResponse() throws IOException {
        ContentCachingResponseWrapper current = capture;
        if (current != null) {
            current.copyBodyToResponse();
        }
    }
}
