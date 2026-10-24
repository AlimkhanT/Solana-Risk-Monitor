# Data
Times: UTC epoch seconds. Quantities: integer strings in SQLite (no floats, no SQL SUM).

Tables: discoveries (all known candidates), admissions (decision + reason per candidate),
sampling_windows (one row per decided window), observations, scheduled_checks (expected),
snapshots (received), label_results (outcome, reason, coverage_ok), source_gaps, usage_counters.
source_gaps and usage_counters exist but nothing writes to them yet.

admissions.decision/reason: ADMITTED/ranked_within_limit; NOT_SELECTED/window_cap;
NO_CAPACITY/no_free_slots; NOT_SELECTED/late_after_window_decided.
sampling_windows: window_start (PK, aligned), decided_at (the as_of used), candidate_count,
free_slots, sampling_version. A window with a row here can never be decided again.

label_results.coverage_ok: 1 = coverage rules satisfied; 0 = not satisfied; NULL = row written by an
older schema (reported as LEGACY_NO_COVERAGE_FLAG). A POSITIVE with coverage_ok=0 is real evidence of
the event from an incomplete observation. NEGATIVE is only produced when coverage_ok=1.

PRAGMA user_version records the schema version (3). db.migrate upgrades older databases.

quote_status: FOUND / NO_ROUTE / SOURCE_ERROR. A planned check without a snapshot is MISSED.
Initial route unavailable => quantity unknown; do not invent a sell quote.

Raw files: a raw record is written BEFORE its snapshot. If the snapshot is then rejected
(duplicate, check already closed), the raw record remains with no snapshot referencing it.
This is harmless; do not delete raw records. Each raw record carries a SHA256 of its payload.
