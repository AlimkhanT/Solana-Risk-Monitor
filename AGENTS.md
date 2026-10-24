# Project constraints
Read docs/protocol.md and docs/cursor_tasks.md before editing.
Read-only: no wallets, keys, signing, sendTransaction or trades.
No LLM calls in the collector. No invented program IDs, account layouts or error codes.
Keep FOUND / NO_ROUTE / SOURCE_ERROR / MISSED distinct.
The set of verified Jupiter "no route" codes is EMPTY on purpose. Fill it only from
current official docs plus a captured real response. Until then NO_ROUTE cannot occur.
Sampling: a minute window is decided exactly once, and only after it is closed.
Never bypass admit_window's checks; never re-run a decided window.
Do not change label/sampling definitions in place; create a new version.
Schema changes need a migration in db.migrate plus a test on an old-schema database.
Replay uses saved data only. Raw data and missingness must remain visible.
Never log URLs containing API keys. Use tests, small commits, explicit limitations.
Live discovery, live collector and transaction simulation are NOT implemented.
