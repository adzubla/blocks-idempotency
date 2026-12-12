package io.adzubla.blocks.idempotency.response;

import io.adzubla.blocks.idempotency.model.CachedResponse;
import jakarta.servlet.http.HttpServletResponse;

import java.io.IOException;
import java.util.Set;

/**
 * Replays a {@link CachedResponse}, flagged with the replay header.
 *
 * <p>The record also holds headers that filters and CORS processing set on the
 * original response, and they have already set their own on this one. So a header
 * the response already has is left alone: the current request's value wins, and
 * none is sent twice. The denylist is applied again here, for records stored
 * before it was changed.
 */
public final class ResponseReplayer {

    /** Flags a replayed response. */
    public static final String REPLAYED_HEADER = "Idempotency-Replayed";

    private ResponseReplayer() {
    }

    public static void replay(HttpServletResponse response, CachedResponse cached, String[] headerDenylist) throws IOException {
        // First: a filter may add its headers only once the status is known.
        response.setStatus(cached.status());
        Set<String> denylist = ResponseCapture.denylist(headerDenylist);
        cached.headers().forEach((name, values) -> {
            if (!denylist.contains(name) && !response.containsHeader(name)) {
                values.forEach(value -> response.addHeader(name, value));
            }
        });
        response.setHeader(REPLAYED_HEADER, "true");
        if (cached.hasBody()) {
            response.getOutputStream().write(cached.body());
        }
    }
}
