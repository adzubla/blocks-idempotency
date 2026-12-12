# Slice 082 — Merge the startup scans and the metrics methods

> Source: usage-simplification review (2026-12-12) · Type: AFK
> Status: done

Severity: **low**. No change for users, except those with their own `IdempotencyMetrics` bean.

## What to build

**One scan.** `IdempotentPlacementValidator` goes through every bean looking for
`@Idempotent` methods, and each messaging module's `AbstractMessagingListenerValidator` goes
through them all again. Scan once in `core`, and hand each method to the messaging module
that claims it (the `IdempotentMethodMatcher` beans already say which one) for its own checks.
The web validator reads the request mappings, not the beans, and stays as it is.

**One metrics method.** `IdempotencyMetrics` has seven methods with the same two parameters.
Replace them with `record(Outcome outcome, String route, String handler)`. The enum maps to
the `outcome` tag values that exist today, so dashboards are unaffected.

*Gives up:* an application's own `IdempotencyMetrics` has to be rewritten, once.

After 074, so its new checks are added before the validators move.

## Acceptance criteria

- [x] One pass over the beans at startup, whatever the number of messaging modules.
- [x] Every startup error that exists today is still reported, with a message naming the method.
- [x] `idempotency.outcomes` keeps its name, tags and tag values.
- [x] The full test suite passes.

## Blocked by

- [074](074-configuration-mistakes-fail-at-startup.md)

## Comments

**2026-12-12 (implemented):** `IdempotentPlacementValidator` does the only scan and calls the validator of the module that claims each method. `IdempotencyMetrics` has one method, `record(Outcome, route, handler)`. The "N listener method(s) validated" line of each broker is gone; the line per listener stays.
