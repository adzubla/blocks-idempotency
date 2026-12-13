package io.adzubla.blocks.idempotency.web;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.web.servlet.HandlerExceptionResolver;
import org.springframework.web.servlet.HandlerMapping;
import org.springframework.web.servlet.ModelAndView;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Replaces the handler's buffered response when the store could not commit its effect (ADR
 * 0009). {@code DispatcherServlet} is already past its exception handling by then, so
 * this hands the cause to the same {@link HandlerExceptionResolver}s, and the
 * application answers it as if the handler had thrown it. If none does, the response
 * is a bare {@code 500}.
 */
class RolledBackEffectResponder {

    private static final Logger log = LoggerFactory.getLogger(RolledBackEffectResponder.class);

    private static final String ATTR_INITIAL_HEADERS = RolledBackEffectResponder.class.getName() + ".initialHeaders";

    /** Looked up per failure: the interceptor is part of the MVC configuration that creates these beans. */
    private final ObjectProvider<HandlerExceptionResolver> resolvers;

    RolledBackEffectResponder(ObjectProvider<HandlerExceptionResolver> resolvers) {
        this.resolvers = resolvers;
    }

    /** Remembers the headers set before the handler runs (CORS, filters): the only ones an error response keeps. */
    void beforeHandler(HttpServletRequest request, HttpServletResponse response) {
        Map<String, List<String>> headers = new LinkedHashMap<>();
        for (String name : response.getHeaderNames()) {
            headers.put(name, new ArrayList<>(response.getHeaders(name)));
        }
        request.setAttribute(ATTR_INITIAL_HEADERS, headers);
    }

    /** Must only be called while the response isn't committed. */
    void respond(HttpServletRequest request, HttpServletResponse response, Object handler, Throwable cause) {
        discardHandlerResponse(request, response);
        if (!resolve(request, response, handler, cause) && !response.isCommitted()) {
            discardHandlerResponse(request, response);
            response.setStatus(HttpServletResponse.SC_INTERNAL_SERVER_ERROR);
        }
    }

    @SuppressWarnings("unchecked")
    private static void discardHandlerResponse(HttpServletRequest request, HttpServletResponse response) {
        response.reset();
        Map<String, List<String>> initial = (Map<String, List<String>>) request.getAttribute(ATTR_INITIAL_HEADERS);
        if (initial != null) {
            initial.forEach((name, values) -> values.forEach(value -> response.addHeader(name, value)));
        }
    }

    /** Mirrors {@code DispatcherServlet.processHandlerException}, except that a view is not rendered. */
    private boolean resolve(HttpServletRequest request, HttpServletResponse response, Object handler, Throwable cause) {
        if (!(cause instanceof Exception exception)) {
            return false;
        }
        // The error may have another content type than the handler's response.
        request.removeAttribute(HandlerMapping.PRODUCIBLE_MEDIA_TYPES_ATTRIBUTE);
        try {
            for (HandlerExceptionResolver resolver : resolvers.orderedStream().toList()) {
                ModelAndView resolved = resolver.resolveException(request, response, handler, exception);
                if (resolved != null) {
                    return resolved.isEmpty();
                }
            }
        } catch (RuntimeException e) {
            // The cause itself, rethrown, is logged by the caller.
            if (e != cause) {
                log.warn("An exception resolver failed while answering the failed commit of an idempotent effect", e);
            }
        }
        return false;
    }
}
