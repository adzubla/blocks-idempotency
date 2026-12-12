package io.adzubla.blocks.idempotency.key;

import com.jayway.jsonpath.JsonPath;
import io.adzubla.blocks.idempotency.model.Body;
import com.jayway.jsonpath.JsonPathException;

import java.util.Optional;

/**
 * Body-field strategy: the effective key's raw value comes from a JSONPath
 * into the buffered raw request body (see {@code CONTEXT.md} — Key
 * Resolution Strategy). Represents business identity rather than the
 * client's own intent (contrast the web module's {@code HeaderKeyStrategy}).
 */
public final class BodyFieldKeyStrategy {

    private BodyFieldKeyStrategy() {
    }

    /**
     * Resolves the raw key from {@code fieldPath} over {@code body}, absent
     * when the path doesn't resolve to a scalar value: missing field,
     * malformed JSON, or a match that is itself a JSON object/array (a key must be a
     * scalar identity, not a compound structure). A number or boolean match is
     * coerced to its string form.
     *
     * @param body      the raw request or message body; may be {@code null} or empty
     * @param fieldPath a JSONPath expression, e.g. {@code $.orderId}
     * @return the key as a string, or empty if it cannot be resolved
     */
    public static Optional<String> resolve(byte[] body, String fieldPath) {
        return resolve(Body.of(body), fieldPath);
    }

    /**
     * Same as {@link #resolve(byte[], String)}, from a body whose parsed tree is then
     * reused for the fingerprint.
     *
     * @param body      the body
     * @param fieldPath a JSONPath expression, e.g. {@code $.orderId}
     * @return the key as a string, or empty if it cannot be resolved
     */
    public static Optional<String> resolve(Body body, String fieldPath) {
        Optional<Object> tree = body.json();
        if (tree.isEmpty()) {
            return Optional.empty();
        }
        try {
            return toScalarString(JsonPath.parse(tree.get()).read(fieldPath));
        } catch (JsonPathException e) {
            return Optional.empty();
        }
    }

    private static Optional<String> toScalarString(Object value) {
        if (value instanceof String s) {
            return s.isBlank() ? Optional.empty() : Optional.of(s);
        }
        if (value instanceof Number || value instanceof Boolean) {
            return Optional.of(value.toString());
        }
        // null, or a non-scalar match (Map/List) - no key found.
        return Optional.empty();
    }
}
