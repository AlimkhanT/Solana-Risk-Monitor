from __future__ import annotations

from pathlib import Path
import sqlite3
import threading
import time

SCHEMA_VERSION = 12
_MIGRATE_LOCK = threading.RLock()

PILOT_QUOTES_DDL = """
CREATE TABLE IF NOT EXISTS pilot_quotes(
 id INTEGER PRIMARY KEY,
 pool_address TEXT NOT NULL,
 target_mint TEXT NOT NULL,
 stage TEXT NOT NULL,
 direction TEXT NOT NULL,
 input_mint TEXT NOT NULL,
 output_mint TEXT NOT NULL,
 in_amount TEXT NOT NULL,
 quote_status TEXT NOT NULL,
 http_status INTEGER,
 out_amount TEXT,
 update_context_slot TEXT,
 context_slot INTEGER,
 route_labels TEXT,
 latency_s REAL NOT NULL,
 limiter_wait_s REAL NOT NULL,
 taken_at REAL NOT NULL,
 raw_ref TEXT,
 UNIQUE(pool_address,stage,direction));
"""

SIMULATIONS_DDL = """
CREATE TABLE IF NOT EXISTS simulations(
 id INTEGER PRIMARY KEY,
 observation_id INTEGER REFERENCES observations(id),
 check_id INTEGER REFERENCES scheduled_checks(id),
 pool TEXT NOT NULL,
 mint TEXT NOT NULL,
 trigger_reason TEXT NOT NULL,
 variant TEXT NOT NULL,
 payer_pubkey TEXT,
 in_amount TEXT NOT NULL,
 sim_status TEXT NOT NULL,
 sim_out_amount TEXT,
 sim_out_ratio REAL,
 rpc_error TEXT,
 units_consumed INTEGER,
 logs_json TEXT,
 context_slot INTEGER,
 taken_at REAL NOT NULL,
 raw_ref TEXT
);
"""

WATCH_QUEUE_DDL = """
CREATE TABLE IF NOT EXISTS watch_queue(
 id INTEGER PRIMARY KEY,pool TEXT NOT NULL UNIQUE,status TEXT NOT NULL DEFAULT 'PENDING',
 added_at REAL NOT NULL,processed_at REAL,window_start INTEGER,rejection_reason TEXT);
"""

FEE_ACCOUNT_EVENTS_DDL = """
CREATE TABLE IF NOT EXISTS fee_account_events(
 id INTEGER PRIMARY KEY,
 signature TEXT NOT NULL UNIQUE,
 slot INTEGER,
 block_time REAL,
 detected_at REAL,
 payer TEXT,
 pool_creator TEXT,
 pool_address TEXT,
 token_0_mint TEXT,
 token_1_mint TEXT,
 target_mint TEXT,
 is_wsol INTEGER,
 instruction_name TEXT NOT NULL,
 discriminator TEXT,
 inner_instruction_name TEXT,
 inner_discriminator TEXT,
 has_initialize_with_permission INTEGER NOT NULL DEFAULT 0,
 is_migration INTEGER NOT NULL DEFAULT 0,
 funnel_stage TEXT NOT NULL,
 exclusion_reason TEXT,
 event_source_type TEXT NOT NULL DEFAULT 'LIVE_RAW_EVENT',
 recovered_from TEXT,
 original_raw_event TEXT DEFAULT 'AVAILABLE',
 raw_ref TEXT,
 received_at_unknown INTEGER NOT NULL DEFAULT 0
);
"""

COHORT4_DRAIN_VERIFICATIONS_DDL = """
CREATE TABLE IF NOT EXISTS cohort4_drain_verifications(
 id INTEGER PRIMARY KEY,
 observation_id INTEGER NOT NULL REFERENCES observations(id),
 pool TEXT NOT NULL,
 pool_creator TEXT NOT NULL,
 signature TEXT NOT NULL,
 instruction_name TEXT NOT NULL,
 signer TEXT NOT NULL,
 signer_is_creator INTEGER NOT NULL,
 creator_lp_pre INTEGER NOT NULL,
 creator_lp_post INTEGER NOT NULL,
 lp_mint TEXT,
 lp_supply_pre INTEGER NOT NULL,
 creator_lp_share_pre REAL NOT NULL,
 lp_burned INTEGER NOT NULL,
 wsol_delta INTEGER NOT NULL,
 target_delta INTEGER NOT NULL,
 both_vault_deltas_negative INTEGER NOT NULL,
 criterion_b_passed INTEGER NOT NULL,
 recorded_at REAL NOT NULL,
 evidence_json_path TEXT NOT NULL,
 UNIQUE(observation_id, signature)
);
"""

LP_STATUS_LOG_DDL = """
CREATE TABLE IF NOT EXISTS lp_status_log(
 id INTEGER PRIMARY KEY,
 observation_id INTEGER NOT NULL REFERENCES observations(id),
 pool TEXT NOT NULL,
 lp_mint TEXT NOT NULL,
 creator_lp_ata TEXT NOT NULL,
 timestamp REAL NOT NULL,
 slot INTEGER,
 signature TEXT NOT NULL,
 instruction_name TEXT,
 event_type TEXT NOT NULL,
 creator_lp_balance_before INTEGER,
 creator_lp_balance_after INTEGER,
 creator_lp_delta INTEGER,
 lp_supply_before INTEGER,
 lp_supply_after INTEGER,
 burn_amount INTEGER NOT NULL DEFAULT 0,
 transfer_to TEXT,
 lp_status TEXT NOT NULL DEFAULT 'UNKNOWN',
 time_to_lp_protection_s REAL,
 recorded_at REAL NOT NULL,
 raw_ref TEXT,
 UNIQUE(observation_id, signature, event_type)
);
"""

SCHEMA = """
CREATE TABLE IF NOT EXISTS discoveries(
 id INTEGER PRIMARY KEY, mint TEXT NOT NULL, pool TEXT NOT NULL,
 detected_at REAL NOT NULL, event_time REAL, source TEXT NOT NULL,
 dex TEXT NOT NULL DEFAULT 'raydium_cpmm',
 initial_wsol_raw TEXT, initial_target_raw TEXT, initial_k_raw TEXT,
 is_migration INTEGER NOT NULL DEFAULT 0,
 pool_creator TEXT, payer TEXT, signature TEXT, instruction_name TEXT,
 funnel_stage TEXT, exclusion_reason TEXT,
 UNIQUE(mint,pool));
CREATE TABLE IF NOT EXISTS admissions(
 id INTEGER PRIMARY KEY, discovery_id INTEGER UNIQUE REFERENCES discoveries(id),
 decision TEXT, reason TEXT, window_start REAL, sampling_version TEXT);
CREATE TABLE IF NOT EXISTS sampling_windows(
 window_start REAL PRIMARY KEY, decided_at REAL NOT NULL,
 candidate_count INTEGER NOT NULL, free_slots INTEGER NOT NULL, sampling_version TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS observations(
 id INTEGER PRIMARY KEY, discovery_id INTEGER REFERENCES discoveries(id),
 mint TEXT NOT NULL,pool TEXT NOT NULL,started_at REAL NOT NULL,
 horizon_s INTEGER NOT NULL,interval_s INTEGER NOT NULL,
 baseline_raw TEXT NOT NULL,pilot INTEGER NOT NULL DEFAULT 1,
 scope_version TEXT NOT NULL DEFAULT 'scope_v1',
 q_amount TEXT, wsol_vault TEXT,
 source TEXT DEFAULT 'manual',
 dex TEXT NOT NULL DEFAULT 'raydium_cpmm',
 target_vault TEXT,
 amm_config TEXT,
 wsol_is_token_0 INTEGER,
 trade_fee_rate INTEGER,
 protocol_fee_rate INTEGER,
 fund_fee_rate INTEGER,
 creator_fee_rate INTEGER,
 creator_fee_on INTEGER,
 enable_creator_fee INTEGER,
 mint_decimals INTEGER,
 transfer_fee_bps INTEGER,
 transfer_fee_max TEXT,
 baseline_target_raw TEXT,
 baseline_k_raw TEXT,
 baseline_supply_raw TEXT,
 baseline_mint_authority TEXT,
 baseline_freeze_authority TEXT,
 extensions_status TEXT,
 permanent_delegate TEXT,
 initial_wsol_raw TEXT,
 initial_target_raw TEXT,
 initial_k_raw TEXT,
 failed_start INTEGER NOT NULL DEFAULT 0,
 unobserved_delay_s REAL,
 route_first_seen_minute INTEGER,
 is_migration INTEGER NOT NULL DEFAULT 0,
 pool_creator TEXT,
 payer TEXT,
 collection_mode TEXT,
 pool_age_at_first_snapshot_minutes REAL,
 exclude_from_early_rug INTEGER NOT NULL DEFAULT 0,
 exclude_from_blind_window INTEGER NOT NULL DEFAULT 0,
 exclude_from_horizon_stats INTEGER NOT NULL DEFAULT 0,
 cohort_label TEXT,
 UNIQUE(mint,pool,started_at));
CREATE TABLE IF NOT EXISTS scheduled_checks(
 id INTEGER PRIMARY KEY,observation_id INTEGER NOT NULL REFERENCES observations(id),
 due_at REAL NOT NULL,status TEXT NOT NULL DEFAULT 'PENDING', cancel_reason TEXT, UNIQUE(observation_id,due_at));
CREATE TABLE IF NOT EXISTS snapshots(
 check_id INTEGER PRIMARY KEY REFERENCES scheduled_checks(id), taken_at REAL NOT NULL,
 reserve_raw TEXT,quote_status TEXT,raw_ref TEXT,
 target_reserve_raw TEXT,
 effective_wsol_raw TEXT,
 effective_target_raw TEXT,
 k_raw TEXT,
 jup_out_amount TEXT,
 jup_route_labels TEXT,
 local_sell_out_raw TEXT,
 quote_divergence_bps REAL,
 rt_001_bps INTEGER,
 rt_01_bps INTEGER,
 rt_1_bps INTEGER,
 rt_5_bps INTEGER,
 pi_001_bps INTEGER,
 pi_01_bps INTEGER,
 pi_1_bps INTEGER,
 pi_5_bps INTEGER,
 mint_supply_raw TEXT,
 mint_authority TEXT,
 freeze_authority TEXT,
 permanent_delegate TEXT,
 route_first_seen_minute INTEGER,
 vault_rpc_request_started_at REAL,
 vault_rpc_received_at REAL);
CREATE TABLE IF NOT EXISTS label_results(
 observation_id INTEGER REFERENCES observations(id),label TEXT,version TEXT,
 outcome TEXT,reason TEXT,coverage_ok INTEGER,
 PRIMARY KEY(observation_id,label,version));
CREATE TABLE IF NOT EXISTS source_gaps(id INTEGER PRIMARY KEY,source TEXT,start REAL,end REAL,reason TEXT);
CREATE TABLE IF NOT EXISTS usage_counters(day TEXT,provider TEXT,requests INTEGER,
 PRIMARY KEY(day,provider));
""" + PILOT_QUOTES_DDL + SIMULATIONS_DDL + WATCH_QUEUE_DDL + FEE_ACCOUNT_EVENTS_DDL + COHORT4_DRAIN_VERIFICATIONS_DDL + LP_STATUS_LOG_DDL


def migrate(c):
    """Upgrade databases created by older versions. CREATE IF NOT EXISTS never alters existing tables."""
    c.executescript(COHORT4_DRAIN_VERIFICATIONS_DDL)
    c.executescript(LP_STATUS_LOG_DDL)
    _cols = lambda tbl: {r[1] if isinstance(r, tuple) else r['name'] for r in c.execute(f'PRAGMA table_info({tbl})')}
    cols = _cols('label_results')
    if 'coverage_ok' not in cols:
        c.execute('ALTER TABLE label_results ADD COLUMN coverage_ok INTEGER')

    disc_cols = _cols('discoveries')
    for col_name, col_type in (
        ('dex', "TEXT NOT NULL DEFAULT 'raydium_cpmm'"),
        ('initial_wsol_raw', 'TEXT'),
        ('initial_target_raw', 'TEXT'),
        ('initial_k_raw', 'TEXT'),
        ('is_migration', 'INTEGER NOT NULL DEFAULT 0'),
        ('pool_creator', 'TEXT'),
        ('payer', 'TEXT'),
        ('signature', 'TEXT'),
        ('instruction_name', 'TEXT'),
        ('funnel_stage', 'TEXT'),
        ('exclusion_reason', 'TEXT'),
    ):
        if disc_cols and col_name not in disc_cols:
            c.execute(f'ALTER TABLE discoveries ADD COLUMN {col_name} {col_type}')

    obs_cols = _cols('observations')
    for col_name, col_type in (
        ('q_amount', 'TEXT'),
        ('wsol_vault', 'TEXT'),
        ('source', "TEXT DEFAULT 'manual'"),
        ('dex', "TEXT NOT NULL DEFAULT 'raydium_cpmm'"),
        ('target_vault', 'TEXT'),
        ('amm_config', 'TEXT'),
        ('wsol_is_token_0', 'INTEGER'),
        ('trade_fee_rate', 'INTEGER'),
        ('protocol_fee_rate', 'INTEGER'),
        ('fund_fee_rate', 'INTEGER'),
        ('creator_fee_rate', 'INTEGER'),
        ('creator_fee_on', 'INTEGER'),
        ('enable_creator_fee', 'INTEGER'),
        ('mint_decimals', 'INTEGER'),
        ('transfer_fee_bps', 'INTEGER'),
        ('transfer_fee_max', 'TEXT'),
        ('baseline_target_raw', 'TEXT'),
        ('baseline_k_raw', 'TEXT'),
        ('baseline_supply_raw', 'TEXT'),
        ('baseline_mint_authority', 'TEXT'),
        ('baseline_freeze_authority', 'TEXT'),
        ('extensions_status', 'TEXT'),
        ('permanent_delegate', 'TEXT'),
        ('initial_wsol_raw', 'TEXT'),
        ('initial_target_raw', 'TEXT'),
        ('initial_k_raw', 'TEXT'),
        ('failed_start', 'INTEGER NOT NULL DEFAULT 0'),
        ('unobserved_delay_s', 'REAL'),
        ('route_first_seen_minute', 'INTEGER'),
        ('is_migration', 'INTEGER NOT NULL DEFAULT 0'),
        ('pool_creator', 'TEXT'),
        ('payer', 'TEXT'),
        ('collection_mode', 'TEXT'),
        ('pool_age_at_first_snapshot_minutes', 'REAL'),
        ('exclude_from_early_rug', 'INTEGER NOT NULL DEFAULT 0'),
        ('exclude_from_blind_window', 'INTEGER NOT NULL DEFAULT 0'),
        ('exclude_from_horizon_stats', 'INTEGER NOT NULL DEFAULT 0'),
        ('cohort_label', 'TEXT'),
    ):
        if obs_cols and col_name not in obs_cols:
            c.execute(f'ALTER TABLE observations ADD COLUMN {col_name} {col_type}')

    snap_cols = _cols('snapshots')
    for col_name, col_type in (
        ('target_reserve_raw', 'TEXT'),
        ('effective_wsol_raw', 'TEXT'),
        ('effective_target_raw', 'TEXT'),
        ('k_raw', 'TEXT'),
        ('jup_out_amount', 'TEXT'),
        ('jup_route_labels', 'TEXT'),
        ('local_sell_out_raw', 'TEXT'),
        ('quote_divergence_bps', 'REAL'),
        ('rt_001_bps', 'INTEGER'),
        ('rt_01_bps', 'INTEGER'),
        ('rt_1_bps', 'INTEGER'),
        ('rt_5_bps', 'INTEGER'),
        ('pi_001_bps', 'INTEGER'),
        ('pi_01_bps', 'INTEGER'),
        ('pi_1_bps', 'INTEGER'),
        ('pi_5_bps', 'INTEGER'),
        ('mint_supply_raw', 'TEXT'),
        ('mint_authority', 'TEXT'),
        ('freeze_authority', 'TEXT'),
        ('permanent_delegate', 'TEXT'),
        ('route_first_seen_minute', 'INTEGER'),
        ('vault_rpc_request_started_at', 'REAL'),
        ('vault_rpc_received_at', 'REAL'),
    ):
        if snap_cols and col_name not in snap_cols:
            c.execute(f'ALTER TABLE snapshots ADD COLUMN {col_name} {col_type}')

    # Backfill route_first_seen_minute from existing snapshots
    if 'route_first_seen_minute' in _cols('observations') and 'route_first_seen_minute' in _cols('snapshots'):
        c.execute("""
            UPDATE observations
            SET route_first_seen_minute = (
                SELECT CAST(ROUND((sc.due_at - o.started_at) / o.interval_s) AS INTEGER)
                FROM snapshots sn
                JOIN scheduled_checks sc ON sn.check_id = sc.id
                JOIN observations o ON sc.observation_id = o.id
                WHERE o.id = observations.id AND sn.quote_status = 'FOUND'
                ORDER BY sc.due_at ASC
                LIMIT 1
            )
            WHERE route_first_seen_minute IS NULL
        """)
        c.execute("""
            UPDATE snapshots
            SET route_first_seen_minute = (
                SELECT o.route_first_seen_minute
                FROM scheduled_checks sc
                JOIN observations o ON sc.observation_id = o.id
                WHERE sc.id = snapshots.check_id
            )
            WHERE route_first_seen_minute IS NULL
        """)

    c.executescript(PILOT_QUOTES_DDL)
    pq_cols = _cols('pilot_quotes')
    for col_name, col_type in (
        ('direction', "TEXT NOT NULL DEFAULT 'buy'"),
        ('output_mint', "TEXT NOT NULL DEFAULT ''"),
        ('http_status', 'INTEGER'),
        ('update_context_slot', 'TEXT'),
        ('context_slot', 'INTEGER'),
        ('route_labels', 'TEXT'),
        ('limiter_wait_s', 'REAL NOT NULL DEFAULT 0.0'),
    ):
        if col_name not in pq_cols:
            c.execute(f'ALTER TABLE pilot_quotes ADD COLUMN {col_name} {col_type}')

    c.executescript(SIMULATIONS_DDL)
    sim_cols = {r['name'] for r in c.execute('PRAGMA table_info(simulations)')}
    for col_name, col_type in (
        ('sim_out_amount', 'TEXT'),
        ('sim_out_ratio', 'REAL'),
    ):
        if col_name not in sim_cols:
            c.execute(f'ALTER TABLE simulations ADD COLUMN {col_name} {col_type}')

    c.executescript(WATCH_QUEUE_DDL)
    c.executescript(FEE_ACCOUNT_EVENTS_DDL)
    fae_cols = _cols('fee_account_events')
    for col_name, col_type in (
        ('inner_instruction_name', 'TEXT'),
        ('inner_discriminator', 'TEXT'),
        ('has_initialize_with_permission', 'INTEGER NOT NULL DEFAULT 0'),
        ('event_source_type', "TEXT NOT NULL DEFAULT 'LIVE_RAW_EVENT'"),
        ('recovered_from', 'TEXT'),
        ('original_raw_event', "TEXT DEFAULT 'AVAILABLE'"),
        ('received_at_unknown', "INTEGER NOT NULL DEFAULT 0"),
    ):
        if fae_cols and col_name not in fae_cols:
            c.execute(f'ALTER TABLE fee_account_events ADD COLUMN {col_name} {col_type}')

    sc_cols = _cols('scheduled_checks')
    if 'cancel_reason' not in sc_cols and sc_cols:
        c.execute('ALTER TABLE scheduled_checks ADD COLUMN cancel_reason TEXT')

    det_at_notnull = any(r[1] == 'detected_at' and r[3] == 1 for r in c.execute('PRAGMA table_info(fee_account_events)').fetchall())
    if det_at_notnull:
        c.execute("ALTER TABLE fee_account_events RENAME TO fee_account_events_old_notnull")
        c.execute(FEE_ACCOUNT_EVENTS_DDL)
        old_cols = [r[1] for r in c.execute("PRAGMA table_info(fee_account_events_old_notnull)").fetchall()]
        new_cols = [r[1] for r in c.execute("PRAGMA table_info(fee_account_events)").fetchall()]
        common = [col for col in old_cols if col in new_cols]
        cols_str = ",".join(common)
        c.execute(f"INSERT INTO fee_account_events ({cols_str}) SELECT {cols_str} FROM fee_account_events_old_notnull")
        c.execute("DROP TABLE fee_account_events_old_notnull")

    c.execute(f'PRAGMA user_version={SCHEMA_VERSION}')
    c.commit()


def connect(path):
    if str(path) == ":memory:":
        c = sqlite3.connect(str(path))
        c.row_factory = sqlite3.Row
        c.execute("PRAGMA foreign_keys=ON")
        c.executescript(SCHEMA)
        migrate(c)
        return c
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    c = sqlite3.connect(str(path), timeout=30.0)
    c.row_factory = sqlite3.Row
    c.execute("PRAGMA busy_timeout=30000")
    c.execute("PRAGMA foreign_keys=ON")
    with _MIGRATE_LOCK:
        curr_mode = str(c.execute("PRAGMA journal_mode").fetchone()[0]).lower()
        if curr_mode != "wal":
            c.execute("PRAGMA journal_mode=WAL")
        user_ver = c.execute("PRAGMA user_version").fetchone()[0]
        if user_ver != SCHEMA_VERSION:
            c.executescript(SCHEMA)
            migrate(c)
    return c


def create_observation(
    c,
    mint,
    pool,
    start,
    base,
    horizon=3600,
    interval=60,
    pilot=True,
    discovery_id=None,
    q_amount=None,
    wsol_vault=None,
    *,
    source="manual",
    dex="raydium_cpmm",
    target_vault=None,
    amm_config=None,
    wsol_is_token_0=None,
    trade_fee_rate=None,
    protocol_fee_rate=None,
    fund_fee_rate=None,
    creator_fee_rate=None,
    creator_fee_on=None,
    enable_creator_fee=None,
    mint_decimals=None,
    transfer_fee_bps=None,
    transfer_fee_max=None,
    baseline_target_raw=None,
    baseline_k_raw=None,
    baseline_supply_raw=None,
    baseline_mint_authority=None,
    baseline_freeze_authority=None,
    extensions_status=None,
    permanent_delegate=None,
    initial_wsol_raw=None,
    initial_target_raw=None,
    initial_k_raw=None,
    failed_start=0,
    unobserved_delay_s=None,
    is_migration=0,
    pool_creator=None,
    payer=None,
):
    if interval <= 0 or horizon < 0 or (horizon > 0 and horizon % interval):
        raise ValueError("horizon must be a nonnegative multiple of interval")
    if int(base) <= 0 and not failed_start:
        raise ValueError("positive baseline required")
    with c:
        c.execute(
            """INSERT OR IGNORE INTO observations(
                mint,pool,started_at,baseline_raw,horizon_s,interval_s,pilot,discovery_id,
                q_amount,wsol_vault,source,dex,target_vault,amm_config,wsol_is_token_0,
                trade_fee_rate,protocol_fee_rate,fund_fee_rate,creator_fee_rate,
                creator_fee_on,enable_creator_fee,mint_decimals,transfer_fee_bps,transfer_fee_max,
                baseline_target_raw,baseline_k_raw,baseline_supply_raw,
                baseline_mint_authority,baseline_freeze_authority,extensions_status,permanent_delegate,
                initial_wsol_raw,initial_target_raw,initial_k_raw,failed_start,unobserved_delay_s,
                is_migration,pool_creator,payer
            ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (
                mint,
                pool,
                start,
                str(base),
                horizon,
                interval,
                int(pilot),
                discovery_id,
                str(q_amount) if q_amount is not None else None,
                str(wsol_vault) if wsol_vault is not None else None,
                str(source) if source is not None else "manual",
                str(dex) if dex is not None else "raydium_cpmm",
                str(target_vault) if target_vault is not None else None,
                str(amm_config) if amm_config is not None else None,
                int(wsol_is_token_0) if wsol_is_token_0 is not None else None,
                int(trade_fee_rate) if trade_fee_rate is not None else None,
                int(protocol_fee_rate) if protocol_fee_rate is not None else None,
                int(fund_fee_rate) if fund_fee_rate is not None else None,
                int(creator_fee_rate) if creator_fee_rate is not None else None,
                int(creator_fee_on) if creator_fee_on is not None else None,
                int(enable_creator_fee) if enable_creator_fee is not None else None,
                int(mint_decimals) if mint_decimals is not None else None,
                int(transfer_fee_bps) if transfer_fee_bps is not None else None,
                str(transfer_fee_max) if transfer_fee_max is not None else None,
                str(baseline_target_raw) if baseline_target_raw is not None else None,
                str(baseline_k_raw) if baseline_k_raw is not None else None,
                str(baseline_supply_raw) if baseline_supply_raw is not None else None,
                str(baseline_mint_authority) if baseline_mint_authority is not None else None,
                str(baseline_freeze_authority) if baseline_freeze_authority is not None else None,
                str(extensions_status) if extensions_status is not None else None,
                str(permanent_delegate) if permanent_delegate is not None else None,
                str(initial_wsol_raw) if initial_wsol_raw is not None else None,
                str(initial_target_raw) if initial_target_raw is not None else None,
                str(initial_k_raw) if initial_k_raw is not None else None,
                int(failed_start),
                float(unobserved_delay_s) if unobserved_delay_s is not None else None,
                int(is_migration),
                str(pool_creator) if pool_creator is not None else None,
                str(payer) if payer is not None else None,
            ),
        )
        row = c.execute("SELECT * FROM observations WHERE mint=? AND pool=? AND started_at=?",(mint,pool,start)).fetchone()
        if (row['baseline_raw'], row['horizon_s'], row['interval_s'], row['pilot']) != (str(base),horizon,interval,int(pilot)):
            raise ValueError("conflicting observation metadata")
        oid=row['id']
        c.executemany("INSERT OR IGNORE INTO scheduled_checks(observation_id,due_at) VALUES(?,?)",
                      [(oid,start+i*interval) for i in range(horizon//interval+1)])
    return oid


def record_snapshot(
    c,
    check_id,
    at,
    reserve,
    status,
    raw_ref=None,
    *,
    target_reserve_raw=None,
    effective_wsol_raw=None,
    effective_target_raw=None,
    k_raw=None,
    jup_out_amount=None,
    jup_route_labels=None,
    local_sell_out_raw=None,
    quote_divergence_bps=None,
    rt_001_bps=None,
    rt_01_bps=None,
    rt_1_bps=None,
    rt_5_bps=None,
    pi_001_bps=None,
    pi_01_bps=None,
    pi_1_bps=None,
    pi_5_bps=None,
    mint_supply_raw=None,
    mint_authority=None,
    freeze_authority=None,
    permanent_delegate=None,
    route_first_seen_minute=None,
    vault_rpc_request_started_at=None,
    vault_rpc_received_at=None,
):
    if status not in ('FOUND','ROUTE_LOSS','NO_ROUTE','SOURCE_ERROR'):
        raise ValueError('invalid quote status')
    # Normalize legacy NO_ROUTE alias to canonical ROUTE_LOSS for all new writes
    if status == 'NO_ROUTE':
        status = 'ROUTE_LOSS'
    if reserve is not None and int(reserve)<0:
        raise ValueError('negative reserve')
    with c:
        existing=c.execute('SELECT 1 FROM snapshots WHERE check_id=?',(check_id,)).fetchone()
        if existing:
            return False
        row=c.execute('SELECT status FROM scheduled_checks WHERE id=?',(check_id,)).fetchone()
        if row is None or row['status']!='PENDING':
            raise ValueError('check unavailable')

        if route_first_seen_minute is None:
            obs_row = c.execute(
                """SELECT o.id, o.started_at, o.interval_s, o.route_first_seen_minute
                   FROM scheduled_checks sc
                   JOIN observations o ON sc.observation_id = o.id
                   WHERE sc.id = ?""",
                (check_id,),
            ).fetchone()
            if obs_row is not None:
                first_seen = obs_row[3] if isinstance(obs_row, tuple) else obs_row['route_first_seen_minute']
                if first_seen is None and status == 'FOUND':
                    started_at = obs_row[1] if isinstance(obs_row, tuple) else obs_row['started_at']
                    interval_s = obs_row[2] if isinstance(obs_row, tuple) else obs_row['interval_s']
                    oid_val = obs_row[0] if isinstance(obs_row, tuple) else obs_row['id']
                    first_seen = int(round((at - started_at) / interval_s))
                    c.execute("UPDATE observations SET route_first_seen_minute = ? WHERE id = ?", (first_seen, oid_val))
                route_first_seen_minute = first_seen

        c.execute(
            """INSERT INTO snapshots(
                check_id,taken_at,reserve_raw,quote_status,raw_ref,
                target_reserve_raw,effective_wsol_raw,effective_target_raw,k_raw,
                jup_out_amount,jup_route_labels,local_sell_out_raw,quote_divergence_bps,
                rt_001_bps,rt_01_bps,rt_1_bps,rt_5_bps,
                pi_001_bps,pi_01_bps,pi_1_bps,pi_5_bps,
                mint_supply_raw,mint_authority,freeze_authority,permanent_delegate,
                route_first_seen_minute,vault_rpc_request_started_at,vault_rpc_received_at
            ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (
                check_id,
                at,
                str(reserve) if reserve is not None else None,
                status,
                raw_ref,
                str(target_reserve_raw) if target_reserve_raw is not None else None,
                str(effective_wsol_raw) if effective_wsol_raw is not None else None,
                str(effective_target_raw) if effective_target_raw is not None else None,
                str(k_raw) if k_raw is not None else None,
                str(jup_out_amount) if jup_out_amount is not None else None,
                str(jup_route_labels) if jup_route_labels is not None else None,
                str(local_sell_out_raw) if local_sell_out_raw is not None else None,
                float(quote_divergence_bps) if quote_divergence_bps is not None else None,
                int(rt_001_bps) if rt_001_bps is not None else None,
                int(rt_01_bps) if rt_01_bps is not None else None,
                int(rt_1_bps) if rt_1_bps is not None else None,
                int(rt_5_bps) if rt_5_bps is not None else None,
                int(pi_001_bps) if pi_001_bps is not None else None,
                int(pi_01_bps) if pi_01_bps is not None else None,
                int(pi_1_bps) if pi_1_bps is not None else None,
                int(pi_5_bps) if pi_5_bps is not None else None,
                str(mint_supply_raw) if mint_supply_raw is not None else None,
                str(mint_authority) if mint_authority is not None else None,
                str(freeze_authority) if freeze_authority is not None else None,
                str(permanent_delegate) if permanent_delegate is not None else None,
                int(route_first_seen_minute) if route_first_seen_minute is not None else None,
                float(vault_rpc_request_started_at) if vault_rpc_request_started_at is not None else None,
                float(vault_rpc_received_at) if vault_rpc_received_at is not None else None,
            ),
        )
        c.execute("UPDATE scheduled_checks SET status='DONE' WHERE id=?",(check_id,))
    return True


def record_simulation(
    c,
    *,
    pool: str,
    mint: str,
    trigger_reason: str,
    variant: str,
    in_amount: int | str,
    sim_status: str,
    taken_at: float,
    observation_id: int | None = None,
    check_id: int | None = None,
    payer_pubkey: str | None = None,
    sim_out_amount: int | str | None = None,
    sim_out_ratio: float | None = None,
    rpc_error: str | None = None,
    units_consumed: int | None = None,
    logs_json: str | None = None,
    context_slot: int | None = None,
    raw_ref: str | None = None,
) -> int:
    valid_statuses = ("SELL_EXECUTES", "SELL_OK", "SELL_BLOCKED", "SIM_FAILED_UNCLASSIFIED", "SOURCE_ERROR")
    if sim_status not in valid_statuses:
        raise ValueError(f"invalid sim_status: {sim_status}")
    if variant not in ("holder_sell", "atomic_buy_sell"):
        raise ValueError(f"invalid simulation variant: {variant}")
    if int(in_amount) <= 0:
        raise ValueError("positive in_amount required")
    with c:
        cur = c.execute(
            """INSERT INTO simulations(
                observation_id,check_id,pool,mint,trigger_reason,variant,
                payer_pubkey,in_amount,sim_status,sim_out_amount,sim_out_ratio,
                rpc_error,units_consumed,logs_json,context_slot,taken_at,raw_ref
            ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (
                observation_id,
                check_id,
                str(pool),
                str(mint),
                str(trigger_reason),
                str(variant),
                str(payer_pubkey) if payer_pubkey is not None else None,
                str(int(in_amount)),
                sim_status,
                str(int(sim_out_amount)) if sim_out_amount is not None else None,
                float(sim_out_ratio) if sim_out_ratio is not None else None,
                str(rpc_error) if rpc_error is not None else None,
                int(units_consumed) if units_consumed is not None else None,
                str(logs_json) if logs_json is not None else None,
                int(context_slot) if context_slot is not None else None,
                float(taken_at),
                raw_ref,
            ),
        )
        return int(cur.lastrowid)


def series(c,oid):
    return c.execute('SELECT s.*,p.due_at,p.id AS planned_id FROM scheduled_checks p LEFT JOIN snapshots s ON s.check_id=p.id WHERE p.observation_id=? ORDER BY p.due_at',(oid,)).fetchall()


def record_pilot_quote(
    c,
    pool_address: str,
    target_mint: str,
    stage: str,
    direction: str,
    input_mint: str,
    output_mint: str,
    in_amount: int,
    quote_status: str,
    http_status: int | None,
    out_amount: int | None,
    context_slot: int | None,
    route_labels: str | None,
    latency_s: float,
    limiter_wait_s: float,
    taken_at: float,
    raw_ref: str | None = None,
    update_context_slot: str | int | None = None,
):
    if stage not in ('t0', 't1h'):
        raise ValueError('invalid pilot stage')
    if direction not in ('buy', 'sell'):
        raise ValueError('invalid pilot direction')
    if quote_status not in ('FOUND', 'ROUTE_LOSS', 'NO_ROUTE', 'SOURCE_ERROR'):
        raise ValueError('invalid pilot quote status')
    if quote_status == 'NO_ROUTE':
        quote_status = 'ROUTE_LOSS'
    if int(in_amount) <= 0:
        raise ValueError('positive in_amount required')
    if out_amount is not None and int(out_amount) <= 0:
        raise ValueError('positive out_amount required when present')
    with c:
        c.execute(
            """INSERT INTO pilot_quotes(
                pool_address,target_mint,stage,direction,input_mint,output_mint,
                in_amount,quote_status,http_status,out_amount,update_context_slot,
                context_slot,route_labels,latency_s,limiter_wait_s,taken_at,raw_ref
            ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (
                pool_address,
                target_mint,
                stage,
                direction,
                input_mint,
                output_mint,
                str(int(in_amount)),
                quote_status,
                http_status,
                str(int(out_amount)) if out_amount is not None else None,
                str(update_context_slot) if update_context_slot is not None else None,
                context_slot,
                route_labels,
                float(latency_s),
                float(limiter_wait_s),
                float(taken_at),
                raw_ref,
            ),
        )


def increment_usage(c, day: str, provider: str, count: int = 1):
    if count <= 0:
        raise ValueError('positive count required')
    with c:
        c.execute(
            """INSERT INTO usage_counters(day,provider,requests) VALUES(?,?,?)
               ON CONFLICT(day,provider) DO UPDATE SET requests=requests+excluded.requests""",
            (day, provider, int(count)),
        )


def get_daily_usage(c, day: str, provider: str) -> int:
    row = c.execute(
        "SELECT requests FROM usage_counters WHERE day=? AND provider=?",
        (day, provider),
    ).fetchone()
    return int(row["requests"]) if row else 0


def record_gap_start(
    c,
    source: str,
    start: float,
    reason: str,
    end: float | None = None,
) -> int:
    """Record a source gap. If an open gap with the same source and reason already exists, return its id."""
    with c:
        if end is None:
            existing = c.execute(
                "SELECT id FROM source_gaps WHERE source=? AND reason=? AND end IS NULL ORDER BY id DESC LIMIT 1",
                (source, reason),
            ).fetchone()
            if existing:
                return int(existing["id"])
        cur = c.execute(
            "INSERT INTO source_gaps(source,start,end,reason) VALUES(?,?,?,?)",
            (source, float(start), float(end) if end is not None else None, reason),
        )
        return int(cur.lastrowid)


def close_open_gaps(
    c,
    end_time: float,
    source: str | None = None,
    reason: str | None = None,
) -> int:
    """Close any open source_gaps (end IS NULL) by setting end = max(start, end_time)."""
    query = "SELECT id, start FROM source_gaps WHERE end IS NULL"
    params: list = []
    if source is not None:
        query += " AND source=?"
        params.append(source)
    if reason is not None:
        query += " AND reason=?"
        params.append(reason)
    rows = c.execute(query, params).fetchall()
    if not rows:
        return 0
    with c:
        for r in rows:
            actual_end = max(float(r["start"]), float(end_time))
            c.execute("UPDATE source_gaps SET end=? WHERE id=?", (actual_end, r["id"]))
    return len(rows)


def get_gaps(c, source: str | None = None, open_only: bool = False):
    query = "SELECT * FROM source_gaps WHERE 1=1"
    params: list = []
    if source is not None:
        query += " AND source=?"
        params.append(source)
    if open_only:
        query += " AND end IS NULL"
    query += " ORDER BY id"
    return c.execute(query, params).fetchall()


def enqueue_watch_pools(c, pools: list[str], added_at: float | None = None) -> int:
    """Enqueue pool addresses into watch_queue with PENDING status.
    Duplicate addresses are ignored. Returns count of newly inserted pools."""
    if added_at is None:
        added_at = time.time()
    inserted = 0
    clean = []
    seen = set()
    for p in pools:
        p = p.strip() if p else ""
        if p and p not in seen:
            seen.add(p)
            clean.append(p)
    with c:
        for p in clean:
            cur = c.execute(
                "INSERT OR IGNORE INTO watch_queue(pool, status, added_at) VALUES(?, 'PENDING', ?)",
                (p, added_at),
            )
            if cur.rowcount > 0:
                inserted += 1
    return inserted


enqueue_watch_queue = enqueue_watch_pools



def get_pending_watch_queue(
    c,
    limit: int | None = None,
    min_added_at: float | None = None,
    max_added_at: float | None = None,
) -> list[sqlite3.Row]:
    """Retrieve pending pools from watch_queue ordered by id ASC (FIFO).

    When min_added_at and/or max_added_at are specified, only rows with
    added_at within those bounds are returned so stale PENDING rows from
    previous cohort windows are never admitted into a new cohort.
    """
    clauses = ["status = 'PENDING'"]
    params: list[float | int] = []
    if min_added_at is not None:
        clauses.append("added_at >= ?")
        params.append(float(min_added_at))
    if max_added_at is not None:
        clauses.append("added_at <= ?")
        params.append(float(max_added_at))
    where_sql = " AND ".join(clauses)
    if limit is not None:
        params.append(int(limit))
        return c.execute(
            f"SELECT * FROM watch_queue WHERE {where_sql} ORDER BY id ASC LIMIT ?",
            tuple(params),
        ).fetchall()
    return c.execute(
        f"SELECT * FROM watch_queue WHERE {where_sql} ORDER BY id ASC",
        tuple(params),
    ).fetchall()


def update_watch_queue_item(
    c,
    pool: str,
    status: str,
    processed_at: float | None = None,
    window_start: int | float | None = None,
    rejection_reason: str | None = None,
):
    with c:
        c.execute(
            """UPDATE watch_queue
               SET status = ?, processed_at = ?, window_start = ?, rejection_reason = ?
               WHERE pool = ?""",
            (status, processed_at, int(window_start) if window_start is not None else None, rejection_reason, pool),
        )


def get_watch_queue_item(c, pool: str) -> sqlite3.Row | None:
    return c.execute("SELECT * FROM watch_queue WHERE pool = ?", (pool,)).fetchone()


def get_all_watch_queue(c) -> list[sqlite3.Row]:
    return c.execute("SELECT * FROM watch_queue ORDER BY id ASC").fetchall()


def record_fee_account_event(
    c,
    signature: str,
    detected_at: float | None,
    instruction_name: str,
    funnel_stage: str,
    *,
    slot: int | None = None,
    block_time: float | None = None,
    payer: str | None = None,
    pool_creator: str | None = None,
    pool_address: str | None = None,
    token_0_mint: str | None = None,
    token_1_mint: str | None = None,
    target_mint: str | None = None,
    is_wsol: bool | int | None = None,
    discriminator: str | None = None,
    inner_instruction_name: str | None = None,
    inner_discriminator: str | None = None,
    has_initialize_with_permission: bool | int = False,
    is_migration: bool | int = False,
    exclusion_reason: str | None = None,
    event_source_type: str = "LIVE_RAW_EVENT",
    recovered_from: str | None = None,
    original_raw_event: str = "AVAILABLE",
    raw_ref: str | None = None,
    received_at_unknown: bool | int = False,
) -> int:
    with c:
        c.execute(
            """INSERT OR IGNORE INTO fee_account_events(
                signature, slot, block_time, detected_at, payer, pool_creator,
                pool_address, token_0_mint, token_1_mint, target_mint, is_wsol,
                instruction_name, discriminator, inner_instruction_name, inner_discriminator,
                has_initialize_with_permission, is_migration, funnel_stage,
                exclusion_reason, event_source_type, recovered_from, original_raw_event, raw_ref,
                received_at_unknown
            ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (
                signature,
                slot,
                block_time,
                detected_at,
                payer,
                pool_creator,
                pool_address,
                token_0_mint,
                token_1_mint,
                target_mint,
                1 if is_wsol else (0 if is_wsol is not None else None),
                instruction_name,
                discriminator,
                inner_instruction_name,
                inner_discriminator,
                1 if has_initialize_with_permission else 0,
                1 if is_migration else 0,
                funnel_stage,
                exclusion_reason,
                event_source_type,
                recovered_from,
                original_raw_event,
                raw_ref,
                1 if received_at_unknown else 0,
            ),
        )
        row = c.execute("SELECT id FROM fee_account_events WHERE signature=?", (signature,)).fetchone()
        return row[0] if row else 0


def get_funnel_summary(c) -> dict:
    """Computes closed funnel summary counts from fee_account_events and observations."""
    total_events = c.execute("SELECT count(*) FROM fee_account_events").fetchone()[0]
    live_raw_events = c.execute(
        "SELECT count(*) FROM fee_account_events WHERE event_source_type = 'LIVE_RAW_EVENT'"
    ).fetchone()[0]
    recovered_events = c.execute(
        "SELECT count(*) FROM fee_account_events WHERE event_source_type = 'RECOVERED_HISTORICAL_EVENT'"
    ).fetchone()[0]

    migrations = c.execute("SELECT count(*) FROM fee_account_events WHERE is_migration=1").fetchone()[0]
    migrate_to_cpswap = c.execute(
        "SELECT count(*) FROM fee_account_events WHERE instruction_name='migrate_to_cpswap'"
    ).fetchone()[0]
    initialize_with_permission = c.execute(
        "SELECT count(*) FROM fee_account_events WHERE instruction_name='initialize_with_permission'"
    ).fetchone()[0]
    other_migrations = migrations - (migrate_to_cpswap + initialize_with_permission)

    migrations_with_init_perm = c.execute(
        "SELECT count(*) FROM fee_account_events WHERE is_migration=1 AND has_initialize_with_permission=1"
    ).fetchone()[0]

    cpmm_init_candidates = c.execute(
        "SELECT count(*) FROM fee_account_events WHERE is_migration=0 AND instruction_name='initialize'"
    ).fetchone()[0]
    no_wsol = c.execute(
        "SELECT count(*) FROM fee_account_events WHERE is_migration=0 AND is_wsol=0"
    ).fetchone()[0]
    admitted = c.execute(
        "SELECT count(*) FROM fee_account_events WHERE is_migration=0 AND is_wsol=1"
    ).fetchone()[0]

    # Observations queue counts
    failed_start = c.execute(
        "SELECT count(*) FROM observations WHERE failed_start=1"
    ).fetchone()[0]
    completed_60m = c.execute(
        "SELECT count(*) FROM observations WHERE failed_start=0 AND horizon_s >= 3600"
    ).fetchone()[0]

    other_unclassified = c.execute(
        "SELECT count(*) FROM fee_account_events WHERE is_migration=0 AND instruction_name != 'initialize'"
    ).fetchone()[0]

    is_closed = (total_events == (migrations + no_wsol + admitted + other_unclassified))
    invariants_ok = (
        (migrations == migrate_to_cpswap + initialize_with_permission + other_migrations)
        and (migrations_with_init_perm <= migrations)
        and (total_events == live_raw_events + recovered_events)
    )

    return {
        "all_fee_account_events": total_events,
        "live_raw_events": live_raw_events,
        "recovered_historical_events": recovered_events,
        "migrations_detected": migrations,
        "migrate_to_cpswap": migrate_to_cpswap,
        "initialize_with_permission": initialize_with_permission,
        "other_migrations": other_migrations,
        "migrations_with_initialize_with_permission": migrations_with_init_perm,
        "cpmm_initialize_candidates": cpmm_init_candidates,
        "no_wsol": no_wsol,
        "admitted": admitted,
        "failed_start": failed_start,
        "completed_60m": completed_60m,
        "other_unclassified": other_unclassified,
        "is_closed": is_closed and invariants_ok,
    }


def record_drain_verification(conn: sqlite3.Connection, record: dict) -> None:
    """Record verified live drain event and Criterion B LP balances into DB."""
    with conn:
        conn.execute(
            """
            INSERT OR REPLACE INTO cohort4_drain_verifications(
                observation_id, pool, pool_creator, signature, instruction_name,
                signer, signer_is_creator, creator_lp_pre, creator_lp_post,
                lp_mint, lp_supply_pre, creator_lp_share_pre, lp_burned,
                wsol_delta, target_delta, both_vault_deltas_negative,
                criterion_b_passed, recorded_at, evidence_json_path
            ) VALUES (
                :observation_id, :pool, :pool_creator, :signature, :instruction_name,
                :signer, :signer_is_creator, :creator_lp_pre, :creator_lp_post,
                :lp_mint, :lp_supply_pre, :creator_lp_share_pre, :lp_burned,
                :wsol_delta, :target_delta, :both_vault_deltas_negative,
                :criterion_b_passed, :recorded_at, :evidence_json_path
            )
            """,
            record,
        )


def get_drain_verifications(conn: sqlite3.Connection) -> list[sqlite3.Row]:
    """Retrieve all recorded drain verifications."""
    return conn.execute(
        "SELECT * FROM cohort4_drain_verifications ORDER BY observation_id ASC"
    ).fetchall()


def record_lp_status_event(conn: sqlite3.Connection, record: dict) -> int:
    """Record a real-time LP status log event (INITIAL, BURN, TRANSFER, LOCK_INDICATOR, OTHER)."""
    payload = {
        "observation_id": int(record["observation_id"]),
        "pool": str(record["pool"]),
        "lp_mint": str(record["lp_mint"]),
        "creator_lp_ata": str(record["creator_lp_ata"]),
        "timestamp": float(record["timestamp"]),
        "slot": int(record["slot"]) if record.get("slot") is not None else None,
        "signature": str(record["signature"]),
        "instruction_name": (
            str(record["instruction_name"])
            if record.get("instruction_name") is not None
            else None
        ),
        "event_type": str(record["event_type"]),
        "creator_lp_balance_before": (
            int(record["creator_lp_balance_before"])
            if record.get("creator_lp_balance_before") is not None
            else None
        ),
        "creator_lp_balance_after": (
            int(record["creator_lp_balance_after"])
            if record.get("creator_lp_balance_after") is not None
            else None
        ),
        "creator_lp_delta": (
            int(record["creator_lp_delta"])
            if record.get("creator_lp_delta") is not None
            else None
        ),
        "lp_supply_before": (
            int(record["lp_supply_before"])
            if record.get("lp_supply_before") is not None
            else None
        ),
        "lp_supply_after": (
            int(record["lp_supply_after"])
            if record.get("lp_supply_after") is not None
            else None
        ),
        "burn_amount": int(record.get("burn_amount") or 0),
        "transfer_to": (
            str(record["transfer_to"])
            if record.get("transfer_to") is not None
            else None
        ),
        "lp_status": str(record.get("lp_status") or "UNKNOWN"),
        "time_to_lp_protection_s": (
            float(record["time_to_lp_protection_s"])
            if record.get("time_to_lp_protection_s") is not None
            else None
        ),
        "recorded_at": float(record.get("recorded_at") or time.time()),
        "raw_ref": str(record["raw_ref"]) if record.get("raw_ref") is not None else None,
    }
    with conn:
        cur = conn.execute(
            """
            INSERT OR REPLACE INTO lp_status_log(
                observation_id, pool, lp_mint, creator_lp_ata,
                timestamp, slot, signature, instruction_name, event_type,
                creator_lp_balance_before, creator_lp_balance_after, creator_lp_delta,
                lp_supply_before, lp_supply_after, burn_amount, transfer_to,
                lp_status, time_to_lp_protection_s, recorded_at, raw_ref
            ) VALUES (
                :observation_id, :pool, :lp_mint, :creator_lp_ata,
                :timestamp, :slot, :signature, :instruction_name, :event_type,
                :creator_lp_balance_before, :creator_lp_balance_after, :creator_lp_delta,
                :lp_supply_before, :lp_supply_after, :burn_amount, :transfer_to,
                :lp_status, :time_to_lp_protection_s, :recorded_at, :raw_ref
            )
            """,
            payload,
        )
        return int(cur.lastrowid)


def get_lp_status_events(
    conn: sqlite3.Connection, observation_id: int | None = None
) -> list[sqlite3.Row]:
    """Retrieve LP status log events ordered chronologically."""
    if observation_id is not None:
        return conn.execute(
            "SELECT * FROM lp_status_log WHERE observation_id = ? ORDER BY timestamp ASC, id ASC",
            (int(observation_id),),
        ).fetchall()
    return conn.execute(
        "SELECT * FROM lp_status_log ORDER BY observation_id ASC, timestamp ASC, id ASC"
    ).fetchall()


def get_pool_lp_status(conn: sqlite3.Connection, observation_id: int) -> dict | None:
    """Compute current LP status and time_to_lp_protection for an observation from lp_status_log."""
    rows = get_lp_status_events(conn, observation_id=observation_id)
    if not rows:
        return None
    latest = rows[-1]
    first_protection = None
    for r in rows:
        if r["time_to_lp_protection_s"] is not None:
            first_protection = float(r["time_to_lp_protection_s"])
            break
    return {
        "observation_id": int(observation_id),
        "pool": latest["pool"],
        "lp_mint": latest["lp_mint"],
        "creator_lp_ata": latest["creator_lp_ata"],
        "lp_status": latest["lp_status"],
        "creator_lp_balance": latest["creator_lp_balance_after"],
        "lp_supply": latest["lp_supply_after"],
        "time_to_lp_protection_s": first_protection,
        "events_count": len(rows),
        "last_event_type": latest["event_type"],
        "last_signature": latest["signature"],
        "last_timestamp": latest["timestamp"],
    }



