# Protocol v1
Purpose: reproducible observations, not trading profitability or a safety certificate.
User: personal read-only token/pool review before a possible manual decision.
Scope: one pool type, Raydium CPMM, wSOL quote side (integration still TODO).

Registry precedes filtering. Sampling is per fixed minute window aligned to window_seconds.
A window is decided exactly ONCE and only after it is closed (as_of >= window_start + window_seconds).
The decision (candidate count, free slots, sampling version) is stored in sampling_windows.
Hash-ranked, <=2 admissions per window, subject to free capacity.
Excluded candidates are stored with a reason: window_cap (ranked below the per-window limit),
no_free_slots (no capacity), late_after_window_decided (discovered after the window was decided).
Report all of them. Do not call the discovered subset the complete market.

Primary labels:
1. POOL_RESERVE_DROP_80: selected pool wSOL reserve <=20% of first valid reserve within 60 min
after that baseline. Sensitivity: 50%, 90%.
2. ROUTE_LOSS_3: a route existed for FIXED quantity q, then 3 consecutive valid NO_ROUTE results
at minute-spaced checks. Sensitivity: 5. Error/missed check breaks the sequence.
Never initially available => NOT_ESTABLISHED, not loss.
These labels do not establish fraud or global inability to sell.

Negative results require >=90% valid planned checks, <=2 consecutive missing, and a timely final
check (within 30 s). Positive evidence survives later gaps BUT is stored with coverage_ok=0 and
reported as INCOMPLETE_COVERAGE. Missing baseline or inadequate coverage => UNKNOWN.
Discovery-to-baseline delays >120s form a separate late cohort.

Live scheduling must start the 60 min horizon at the FIRST VALID POOL SNAPSHOT, not at admission.
Preserve time before baseline, baseline failures and late starts.

Time budget: 6-8 hours/week, 6 weeks; scope can shrink. Cash ceiling: $50, no wallet.
Week 3: 72h run, forced disconnect/restart, >=90% planned checks; otherwise shrink.
Week 6: >=80% per-label coverage among ALL admitted elapsed observations, replay pass,
unknown-outcome report, spending within limit. This permits a new research decision only.

Pre-register sensitivity; do not optimize thresholds after seeing results.
Rare events: case descriptions, no claims from a few examples.
