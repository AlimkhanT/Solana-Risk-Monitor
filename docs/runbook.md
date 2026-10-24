# Runbook
Start offline: install, pytest, init-db, demo, report, replay.
Before live: verify current provider docs, IDs, layouts, auth, quotas; no secrets in Git.

Week 3 gate: 72h; force process/network failure; restart with no duplicate snapshots;
count every planned check including those never attempted; >=90% execution.

Mandatory final checklist:
- [ ] Count/share UNKNOWN per label and reasons
- [ ] POSITIVE labels split by coverage_ok
- [ ] Discovered / window_cap / no_free_slots / late_after_window_decided / admitted / failed-start counts
- [ ] Unknowns by discovery time and initial attributes
- [ ] Delay median, p90, p95; late cohort separately
- [ ] State unavailable comparisons and selection/missingness bias
- [ ] Replay and cost ceiling checked

Cut first: UI, secondary attributes, cohort size. Never cut raw evidence,
missed-check accounting, versioning or UNKNOWN. No real purchases in this phase.
