# Slice 078 — BOM and a shorter dependency list

> Source: usage-simplification review (2026-12-12) · Type: AFK
> Status: done

Severity: **low**.

## What to build

README 3.1 tells users to add `core`, a transport and a store, repeating the version three
times. Every transport and store module already brings `core` at compile scope.

- Add a `blocks-idempotency-bom` module that manages every published module.
- `blocks-idempotency-store-postgres` is missing from the parent's `dependencyManagement`.
  Add it.
- README 3.1: import the BOM, then add one transport and one store. `core` is described as
  something that comes with them.

ADR 0006 says HTTP users depend on `core` **and** `web`; note there that `web` is enough.

## Acceptance criteria

- [x] An application that imports the BOM and declares only `web` and `store-redis`, without versions, compiles and runs an `@Idempotent` endpoint (checked once by hand or in a test project).
- [x] The parent and the BOM manage every module, `store-postgres` included.
- [x] README 3.1 and 3.2 and ADR 0006 updated.

## Blocked by

—

## Comments

**2026-12-12 (implemented):** The BOM has no parent on purpose: an imported BOM brings in what its parents manage, which would be all of Spring Boot's versions. Checked once with a separate Spring Boot project that imports the BOM and declares `web` and `store-redis` without versions: a bare `@Idempotent` endpoint replayed and rejected a collision against a real Redis, with no `idempotency.*` setting.
