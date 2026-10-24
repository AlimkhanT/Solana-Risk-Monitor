import sqlite3
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
db_path = ROOT / "data" / "monitor.sqlite3"
conn = sqlite3.connect(db_path)
conn.row_factory = sqlite3.Row

rows = conn.execute("""
    SELECT 
        signature,
        raw_ref as source,
        event_source_type as live_raw_or_recovered,
        funnel_stage,
        COALESCE(exclusion_reason, 'NONE') as exclusion_reason,
        COALESCE(pool_address, 'NONE') as pool_address,
        CASE WHEN funnel_stage = 'ADMITTED' THEN 'ADMITTED' ELSE 'REJECTED' END as admitted_or_rejected
    FROM fee_account_events
    ORDER BY id ASC
""").fetchall()

print("| # | Signature | Source | Provenance | Funnel Stage | Exclusion Reason | Pool Address | Admitted / Rejected |")
print("|---|---|---|---|---|---|---|---|")
for idx, r in enumerate(rows, 1):
    sig = r["signature"]
    sig_fmt = f"`{sig[:10]}...{sig[-10:]}`"
    pool = r["pool_address"]
    pool_fmt = f"`{pool[:10]}...{pool[-10:]}`" if pool != "NONE" else "NONE"
    print(f"| {idx} | {sig_fmt} | `{r['source']}` | `{r['live_raw_or_recovered']}` | `{r['funnel_stage']}` | `{r['exclusion_reason']}` | {pool_fmt} | **{r['admitted_or_rejected']}** |")
