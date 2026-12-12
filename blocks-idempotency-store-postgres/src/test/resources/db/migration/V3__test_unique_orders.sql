-- Test-only tables whose unique violation surfaces at commit (ADR 0009): one because the
-- constraint is deferred, the other because JPA only flushes the INSERT then.
CREATE TABLE test_deferred_orders (
    reference TEXT NOT NULL UNIQUE DEFERRABLE INITIALLY DEFERRED
);
CREATE TABLE test_jpa_orders (
    id        UUID PRIMARY KEY,
    reference TEXT NOT NULL UNIQUE
);
