import sqlite3
from risk_monitor import db,labels,reporting
from risk_monitor.settings import load

OLD_SCHEMA = """
CREATE TABLE observations(
 id INTEGER PRIMARY KEY, discovery_id INTEGER, mint TEXT NOT NULL,pool TEXT NOT NULL,started_at REAL NOT NULL,
 horizon_s INTEGER NOT NULL,interval_s INTEGER NOT NULL,baseline_raw TEXT NOT NULL,pilot INTEGER NOT NULL DEFAULT 1,
 scope_version TEXT NOT NULL DEFAULT 'scope_v1', UNIQUE(mint,pool,started_at));
CREATE TABLE label_results(
 observation_id INTEGER,label TEXT,version TEXT,outcome TEXT,reason TEXT,
 PRIMARY KEY(observation_id,label,version));
INSERT INTO observations(id,mint,pool,started_at,horizon_s,interval_s,baseline_raw) VALUES(1,'old','p',0,60,60,'1000');
INSERT INTO label_results VALUES(1,'ROUTE_LOSS_3','labels_v1','NEGATIVE','ok');
"""


def test_old_v02_database_is_migrated(tmp_path):
    path=tmp_path/'old.sqlite3'
    raw=sqlite3.connect(path); raw.executescript(OLD_SCHEMA); raw.commit(); raw.close()
    c=db.connect(path)
    cols={r['name'] for r in c.execute('PRAGMA table_info(label_results)')}
    assert 'coverage_ok' in cols
    assert c.execute('PRAGMA user_version').fetchone()[0]==db.SCHEMA_VERSION
    assert c.execute('SELECT coverage_ok FROM label_results').fetchone()[0] is None
    assert 'LEGACY_NO_COVERAGE_FLAG' in reporting.report(c,'labels_v1')
    oid=db.create_observation(c,'new','p',0,1000,horizon=120)
    for row in db.series(c,oid):
        db.record_snapshot(c,row['planned_id'],row['due_at'],1000,'FOUND')
    labels.evaluate(c,oid,load()['labels'],10000)
    assert c.execute('SELECT COUNT(*) FROM label_results').fetchone()[0]==6
    c.close()


def test_connect_twice_is_safe(tmp_path):
    db.connect(tmp_path/'x.sqlite3').close()
    c=db.connect(tmp_path/'x.sqlite3')
    assert c.execute('PRAGMA user_version').fetchone()[0]==db.SCHEMA_VERSION
    c.close()


OLD_V3_SCHEMA = """
PRAGMA user_version=3;
CREATE TABLE observations(
 id INTEGER PRIMARY KEY, discovery_id INTEGER, mint TEXT NOT NULL,pool TEXT NOT NULL,started_at REAL NOT NULL,
 horizon_s INTEGER NOT NULL,interval_s INTEGER NOT NULL,baseline_raw TEXT NOT NULL,pilot INTEGER NOT NULL DEFAULT 1,
 scope_version TEXT NOT NULL DEFAULT 'scope_v1', UNIQUE(mint,pool,started_at));
CREATE TABLE label_results(
 observation_id INTEGER,label TEXT,version TEXT,outcome TEXT,reason TEXT,coverage_ok INTEGER,
 PRIMARY KEY(observation_id,label,version));
CREATE TABLE usage_counters(day TEXT,provider TEXT,requests INTEGER, PRIMARY KEY(day,provider));
"""


def test_old_v03_database_is_migrated_to_v5(tmp_path):
    path = tmp_path / 'old_v3.sqlite3'
    raw = sqlite3.connect(path)
    raw.executescript(OLD_V3_SCHEMA)
    raw.commit()
    raw.close()

    c = db.connect(path)
    assert c.execute('PRAGMA user_version').fetchone()[0] == db.SCHEMA_VERSION
    pq_cols = {r['name'] for r in c.execute('PRAGMA table_info(pilot_quotes)')}
    for expected_col in (
        'pool_address',
        'target_mint',
        'stage',
        'direction',
        'input_mint',
        'output_mint',
        'in_amount',
        'quote_status',
        'http_status',
        'out_amount',
        'update_context_slot',
        'context_slot',
        'route_labels',
        'latency_s',
        'limiter_wait_s',
        'taken_at',
        'raw_ref',
    ):
        assert expected_col in pq_cols

    db.record_pilot_quote(
        c,
        pool_address='P1',
        target_mint='M1',
        stage='t0',
        direction='buy',
        input_mint='So11111111111111111111111111111111111111112',
        output_mint='M1',
        in_amount=10_000_000,
        quote_status='FOUND',
        http_status=200,
        out_amount=500_000,
        context_slot=123456,
        route_labels='["Raydium CPMM"]',
        latency_s=0.25,
        limiter_wait_s=0.0,
        taken_at=1000.0,
        raw_ref='raw_1.json',
        update_context_slot='123000',
    )
    row = c.execute("SELECT * FROM pilot_quotes WHERE pool_address='P1'").fetchone()
    assert row['out_amount'] == '500000'
    assert row['update_context_slot'] == '123000'
    assert row['direction'] == 'buy'
    assert row['http_status'] == 200
    assert row['context_slot'] == 123456
    assert row['route_labels'] == '["Raydium CPMM"]'
    c.close()


OLD_V4_SCHEMA = """
PRAGMA user_version=4;
CREATE TABLE pilot_quotes(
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
 context_slot INTEGER,
 route_labels TEXT,
 latency_s REAL NOT NULL,
 limiter_wait_s REAL NOT NULL,
 taken_at REAL NOT NULL,
 raw_ref TEXT,
 UNIQUE(pool_address,stage,direction));
INSERT INTO pilot_quotes(
 pool_address,target_mint,stage,direction,input_mint,output_mint,
 in_amount,quote_status,http_status,out_amount,context_slot,
 route_labels,latency_s,limiter_wait_s,taken_at,raw_ref
) VALUES('P_OLD','M_OLD','t0','buy','So111','M_OLD','10000000','FOUND',200,'189140',459327301,'["Raydium CP"]',0.467,0.0,1000.0,'r1.json');
"""


def test_old_v04_database_is_migrated_to_v5(tmp_path):
    path = tmp_path / 'old_v4.sqlite3'
    raw = sqlite3.connect(path)
    raw.executescript(OLD_V4_SCHEMA)
    raw.commit()
    raw.close()

    c = db.connect(path)
    assert c.execute('PRAGMA user_version').fetchone()[0] == db.SCHEMA_VERSION
    pq_cols = {r['name'] for r in c.execute('PRAGMA table_info(pilot_quotes)')}
    assert 'update_context_slot' in pq_cols
    old_row = c.execute("SELECT * FROM pilot_quotes WHERE pool_address='P_OLD'").fetchone()
    assert old_row['out_amount'] == '189140'
    assert old_row['update_context_slot'] is None
    c.close()


OLD_V5_SCHEMA = """
PRAGMA user_version=5;
CREATE TABLE observations(
 id INTEGER PRIMARY KEY, discovery_id INTEGER, mint TEXT NOT NULL,pool TEXT NOT NULL,started_at REAL NOT NULL,
 horizon_s INTEGER NOT NULL,interval_s INTEGER NOT NULL,baseline_raw TEXT NOT NULL,pilot INTEGER NOT NULL DEFAULT 1,
 scope_version TEXT NOT NULL DEFAULT 'scope_v1', UNIQUE(mint,pool,started_at));
CREATE TABLE scheduled_checks(
 id INTEGER PRIMARY KEY,observation_id INTEGER NOT NULL REFERENCES observations(id),
 due_at REAL NOT NULL,status TEXT NOT NULL DEFAULT 'PENDING', UNIQUE(observation_id,due_at));
INSERT INTO observations(id,mint,pool,started_at,horizon_s,interval_s,baseline_raw) VALUES(1,'m_v5','p_v5',0,3600,60,'5000000');
"""


def test_old_v05_database_is_migrated_to_v6(tmp_path):
    path = tmp_path / 'old_v5.sqlite3'
    raw = sqlite3.connect(path)
    raw.executescript(OLD_V5_SCHEMA)
    raw.commit()
    raw.close()

    c = db.connect(path)
    assert c.execute('PRAGMA user_version').fetchone()[0] == db.SCHEMA_VERSION
    obs_cols = {r['name'] for r in c.execute('PRAGMA table_info(observations)')}
    assert 'q_amount' in obs_cols
    assert 'wsol_vault' in obs_cols
    row = c.execute("SELECT * FROM observations WHERE id=1").fetchone()
    assert row['baseline_raw'] == '5000000'
    assert row['q_amount'] is None
    assert row['wsol_vault'] is None

    # Verify create_observation with q_amount and wsol_vault works
    oid = db.create_observation(c, 'm_new', 'p_new', 1000, 2000, horizon=120, q_amount='189140', wsol_vault='V_WSOL')
    row_new = c.execute("SELECT * FROM observations WHERE id=?", (oid,)).fetchone()
    assert row_new['q_amount'] == '189140'
    assert row_new['wsol_vault'] == 'V_WSOL'
    c.close()


OLD_V6_SCHEMA = """
PRAGMA user_version=6;
CREATE TABLE discoveries(
 id INTEGER PRIMARY KEY, mint TEXT NOT NULL, pool TEXT NOT NULL,
 detected_at REAL NOT NULL, event_time REAL, source TEXT NOT NULL,
 UNIQUE(mint,pool));
CREATE TABLE observations(
 id INTEGER PRIMARY KEY, discovery_id INTEGER REFERENCES discoveries(id),
 mint TEXT NOT NULL,pool TEXT NOT NULL,started_at REAL NOT NULL,
 horizon_s INTEGER NOT NULL,interval_s INTEGER NOT NULL,
 baseline_raw TEXT NOT NULL,pilot INTEGER NOT NULL DEFAULT 1,
 scope_version TEXT NOT NULL DEFAULT 'scope_v1',
 q_amount TEXT, wsol_vault TEXT,
 UNIQUE(mint,pool,started_at));
CREATE TABLE scheduled_checks(
 id INTEGER PRIMARY KEY,observation_id INTEGER NOT NULL REFERENCES observations(id),
 due_at REAL NOT NULL,status TEXT NOT NULL DEFAULT 'PENDING', UNIQUE(observation_id,due_at));
CREATE TABLE snapshots(
 check_id INTEGER PRIMARY KEY REFERENCES scheduled_checks(id), taken_at REAL NOT NULL,
 reserve_raw TEXT,quote_status TEXT,raw_ref TEXT);
INSERT INTO discoveries(id,mint,pool,detected_at,event_time,source) VALUES(1,'m_v6','p_v6',100.0,99.0,'manual');
INSERT INTO observations(id,discovery_id,mint,pool,started_at,horizon_s,interval_s,baseline_raw,q_amount,wsol_vault)
 VALUES(1,1,'m_v6','p_v6',105.0,120,60,'1000000000','250000','VaultWsol1');
INSERT INTO scheduled_checks(id,observation_id,due_at,status) VALUES(1,1,105.0,'DONE');
INSERT INTO scheduled_checks(id,observation_id,due_at,status) VALUES(2,1,165.0,'PENDING');
INSERT INTO snapshots(check_id,taken_at,reserve_raw,quote_status,raw_ref)
 VALUES(1,105.1,'1000000000','FOUND','raw_v6_0.json');
"""


def test_old_v06_database_is_migrated_to_v7(tmp_path):
    path = tmp_path / 'old_v6.sqlite3'
    raw = sqlite3.connect(path)
    raw.executescript(OLD_V6_SCHEMA)
    raw.commit()
    raw.close()

    c = db.connect(path)
    assert c.execute('PRAGMA user_version').fetchone()[0] == db.SCHEMA_VERSION

    # 1. Verify discoveries migration
    disc_cols = {r['name'] for r in c.execute('PRAGMA table_info(discoveries)')}
    assert 'dex' in disc_cols
    disc_row = c.execute("SELECT * FROM discoveries WHERE id=1").fetchone()
    assert disc_row['dex'] == 'raydium_cpmm'
    assert disc_row['source'] == 'manual'

    # 2. Verify observations migration
    obs_cols = {r['name'] for r in c.execute('PRAGMA table_info(observations)')}
    for col in (
        'source', 'dex', 'target_vault', 'amm_config', 'wsol_is_token_0',
        'trade_fee_rate', 'protocol_fee_rate', 'fund_fee_rate', 'creator_fee_rate',
        'creator_fee_on', 'enable_creator_fee', 'mint_decimals', 'transfer_fee_bps',
        'transfer_fee_max', 'baseline_target_raw', 'baseline_k_raw',
        'baseline_supply_raw', 'baseline_mint_authority', 'baseline_freeze_authority',
        'extensions_status',
    ):
        assert col in obs_cols
    obs_row = c.execute("SELECT * FROM observations WHERE id=1").fetchone()
    assert obs_row['dex'] == 'raydium_cpmm'
    assert obs_row['source'] == 'manual'
    assert obs_row['target_vault'] is None
    assert obs_row['baseline_k_raw'] is None

    # 3. Verify snapshots migration & backward-compatible record_snapshot + v7 fields
    snap_cols = {r['name'] for r in c.execute('PRAGMA table_info(snapshots)')}
    for col in (
        'target_reserve_raw', 'effective_wsol_raw', 'effective_target_raw', 'k_raw',
        'jup_out_amount', 'jup_route_labels', 'local_sell_out_raw', 'quote_divergence_bps',
        'rt_001_bps', 'rt_01_bps', 'rt_1_bps', 'rt_5_bps',
        'pi_001_bps', 'pi_01_bps', 'pi_1_bps', 'pi_5_bps',
        'mint_supply_raw', 'mint_authority', 'freeze_authority',
    ):
        assert col in snap_cols

    old_snap = c.execute("SELECT * FROM snapshots WHERE check_id=1").fetchone()
    assert old_snap['reserve_raw'] == '1000000000'
    assert old_snap['effective_wsol_raw'] is None

    # Record check 2 with v7 fields
    ok = db.record_snapshot(
        c,
        2,
        165.2,
        950_000_000,
        'FOUND',
        'raw_v7_1.json',
        target_reserve_raw='500000000000',
        effective_wsol_raw='949000000',
        effective_target_raw='499500000000',
        k_raw='474025500000000000000',
        jup_out_amount='9800000',
        jup_route_labels='["Raydium CP"]',
        local_sell_out_raw='9795000',
        quote_divergence_bps=5.1,
        rt_001_bps=9940,
        rt_01_bps=9850,
        rt_1_bps=9100,
        rt_5_bps=6800,
        pi_001_bps=10,
        pi_01_bps=100,
        pi_1_bps=850,
        pi_5_bps=3100,
        mint_supply_raw='1000000000000000',
        mint_authority=None,
        freeze_authority=None,
    )
    assert ok is True
    new_snap = c.execute("SELECT * FROM snapshots WHERE check_id=2").fetchone()
    assert new_snap['k_raw'] == '474025500000000000000'
    assert new_snap['rt_001_bps'] == 9940
    assert new_snap['mint_supply_raw'] == '1000000000000000'

    # 4. Verify simulations table and record_simulation
    sim_id = db.record_simulation(
        c,
        observation_id=1,
        check_id=1,
        pool='p_v6',
        mint='m_v6',
        trigger_reason='promotion',
        variant='holder_sell',
        payer_pubkey='HolderPubkey1111111111111111111111111111111',
        in_amount=250000,
        sim_status='SELL_OK',
        rpc_error=None,
        units_consumed=42500,
        logs_json='["Program CPMMoo... invoke [1]", "Program CPMMoo... success"]',
        context_slot=460000123,
        taken_at=105.5,
        raw_ref='sim_raw_1.json',
    )
    sim_row = c.execute("SELECT * FROM simulations WHERE id=?", (sim_id,)).fetchone()
    assert sim_row['sim_status'] == 'SELL_OK'
    assert sim_row['variant'] == 'holder_sell'
    assert sim_row['units_consumed'] == 42500
    assert sim_row['in_amount'] == '250000'

    # 5. Verify watch_queue table and queue helpers
    tables = {r['name'] for r in c.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    assert 'watch_queue' in tables
    ins = db.enqueue_watch_pools(c, ['pool_migrated_1', 'pool_migrated_2'], 105.0)
    assert ins == 2
    pending = db.get_pending_watch_queue(c)
    assert len(pending) == 2
    assert pending[0]['pool'] == 'pool_migrated_1'
    c.close()


OLD_V7_SCHEMA = """
PRAGMA user_version=7;
CREATE TABLE discoveries(
 id INTEGER PRIMARY KEY,mint TEXT NOT NULL,pool TEXT NOT NULL,detected_at REAL NOT NULL,
 event_time REAL,source TEXT NOT NULL DEFAULT 'manual',dex TEXT NOT NULL DEFAULT 'raydium_cpmm',
 UNIQUE(mint,pool));
CREATE TABLE observations(
 id INTEGER PRIMARY KEY, discovery_id INTEGER REFERENCES discoveries(id),
 mint TEXT NOT NULL,pool TEXT NOT NULL,started_at REAL NOT NULL,
 horizon_s INTEGER NOT NULL,interval_s INTEGER NOT NULL,
 baseline_raw TEXT NOT NULL,pilot INTEGER NOT NULL DEFAULT 1,
 scope_version TEXT NOT NULL DEFAULT 'scope_v1',
 q_amount TEXT, wsol_vault TEXT, source TEXT NOT NULL DEFAULT 'manual',
 dex TEXT NOT NULL DEFAULT 'raydium_cpmm', target_vault TEXT,
 amm_config TEXT, wsol_is_token_0 INTEGER, trade_fee_rate INTEGER,
 protocol_fee_rate INTEGER, fund_fee_rate INTEGER, creator_fee_rate INTEGER,
 creator_fee_on INTEGER, enable_creator_fee INTEGER, mint_decimals INTEGER,
 transfer_fee_bps INTEGER, transfer_fee_max TEXT, baseline_target_raw TEXT,
 baseline_k_raw TEXT, baseline_supply_raw TEXT, baseline_mint_authority TEXT,
 baseline_freeze_authority TEXT, extensions_status TEXT, permanent_delegate TEXT,
 UNIQUE(mint,pool,started_at));
CREATE TABLE scheduled_checks(
 id INTEGER PRIMARY KEY,observation_id INTEGER NOT NULL REFERENCES observations(id),
 due_at REAL NOT NULL,status TEXT NOT NULL DEFAULT 'PENDING', UNIQUE(observation_id,due_at));
CREATE TABLE snapshots(
 check_id INTEGER PRIMARY KEY REFERENCES scheduled_checks(id), taken_at REAL NOT NULL,
 reserve_raw TEXT,quote_status TEXT,raw_ref TEXT,
 target_reserve_raw TEXT, effective_wsol_raw TEXT, effective_target_raw TEXT, k_raw TEXT,
 jup_out_amount TEXT, jup_route_labels TEXT, local_sell_out_raw TEXT, quote_divergence_bps REAL,
 rt_001_bps INTEGER, rt_01_bps INTEGER, rt_1_bps INTEGER, rt_5_bps INTEGER,
 pi_001_bps INTEGER, pi_01_bps INTEGER, pi_1_bps INTEGER, pi_5_bps INTEGER,
 mint_supply_raw TEXT, mint_authority TEXT, freeze_authority TEXT, permanent_delegate TEXT);
INSERT INTO discoveries(id,mint,pool,detected_at,event_time,source,dex) VALUES(1,'m_v7','p_v7',100.0,99.0,'manual','raydium_cpmm');
INSERT INTO observations(id,discovery_id,mint,pool,started_at,horizon_s,interval_s,baseline_raw,q_amount,wsol_vault)
 VALUES(1,1,'m_v7','p_v7',105.0,120,60,'1000000000','250000','VaultWsol1');
"""


def test_old_v07_database_is_migrated_to_v8(tmp_path):
    path = tmp_path / 'old_v7.sqlite3'
    raw = sqlite3.connect(path)
    raw.executescript(OLD_V7_SCHEMA)
    raw.commit()
    raw.close()

    c = db.connect(path)
    assert c.execute('PRAGMA user_version').fetchone()[0] == db.SCHEMA_VERSION

    # 1. Discoveries migration
    disc_cols = {r['name'] for r in c.execute('PRAGMA table_info(discoveries)')}
    for col in ('initial_wsol_raw', 'initial_target_raw', 'initial_k_raw'):
        assert col in disc_cols

    disc_row = c.execute("SELECT * FROM discoveries WHERE id=1").fetchone()
    assert disc_row['initial_wsol_raw'] is None

    # 2. Observations migration
    obs_cols = {r['name'] for r in c.execute('PRAGMA table_info(observations)')}
    for col in ('initial_wsol_raw', 'initial_target_raw', 'initial_k_raw', 'failed_start', 'unobserved_delay_s'):
        assert col in obs_cols

    obs_row = c.execute("SELECT * FROM observations WHERE id=1").fetchone()
    assert obs_row['failed_start'] == 0
    assert obs_row['initial_wsol_raw'] is None
    assert obs_row['unobserved_delay_s'] is None

    # 3. Create observation with v8 fields (failed_start = 1, horizon = 0)
    oid = db.create_observation(
        c,
        mint='m_failed',
        pool='p_failed',
        start=200.0,
        base=0,
        horizon=0,
        interval=60,
        initial_wsol_raw='5000000000',
        initial_target_raw='100000000000',
        initial_k_raw='500000000000000000000',
        failed_start=1,
        unobserved_delay_s=45.2,
    )
    failed_row = c.execute("SELECT * FROM observations WHERE id=?", (oid,)).fetchone()
    assert failed_row['failed_start'] == 1
    assert failed_row['horizon_s'] == 0
    assert failed_row['initial_wsol_raw'] == '5000000000'
    assert failed_row['unobserved_delay_s'] == 45.2
    c.close()


OLD_V8_SCHEMA = """
PRAGMA user_version=8;
CREATE TABLE observations(
 id INTEGER PRIMARY KEY, discovery_id INTEGER, mint TEXT NOT NULL,pool TEXT NOT NULL,started_at REAL NOT NULL,
 horizon_s INTEGER NOT NULL,interval_s INTEGER NOT NULL,baseline_raw TEXT NOT NULL,pilot INTEGER NOT NULL DEFAULT 1,
 scope_version TEXT NOT NULL DEFAULT 'scope_v1',
 q_amount TEXT, wsol_vault TEXT, source TEXT DEFAULT 'manual', dex TEXT NOT NULL DEFAULT 'raydium_cpmm',
 target_vault TEXT, amm_config TEXT, wsol_is_token_0 INTEGER, trade_fee_rate INTEGER, protocol_fee_rate INTEGER,
 fund_fee_rate INTEGER, creator_fee_rate INTEGER, creator_fee_on INTEGER, enable_creator_fee INTEGER,
 mint_decimals INTEGER, transfer_fee_bps INTEGER, transfer_fee_max TEXT,
 baseline_target_raw TEXT, baseline_k_raw TEXT, baseline_supply_raw TEXT,
 baseline_mint_authority TEXT, baseline_freeze_authority TEXT, extensions_status TEXT, permanent_delegate TEXT,
 initial_wsol_raw TEXT, initial_target_raw TEXT, initial_k_raw TEXT, failed_start INTEGER NOT NULL DEFAULT 0,
 unobserved_delay_s REAL,
 UNIQUE(mint,pool,started_at));
CREATE TABLE scheduled_checks(
 id INTEGER PRIMARY KEY,observation_id INTEGER NOT NULL REFERENCES observations(id),
 due_at REAL NOT NULL,status TEXT NOT NULL DEFAULT 'PENDING', UNIQUE(observation_id,due_at));
CREATE TABLE snapshots(
 check_id INTEGER PRIMARY KEY REFERENCES scheduled_checks(id), taken_at REAL NOT NULL,
 reserve_raw TEXT,quote_status TEXT,raw_ref TEXT,
 target_reserve_raw TEXT, effective_wsol_raw TEXT, effective_target_raw TEXT, k_raw TEXT,
 jup_out_amount TEXT, jup_route_labels TEXT, local_sell_out_raw TEXT, quote_divergence_bps REAL,
 rt_001_bps INTEGER, rt_01_bps INTEGER, rt_1_bps INTEGER, rt_5_bps INTEGER,
 pi_001_bps INTEGER, pi_01_bps INTEGER, pi_1_bps INTEGER, pi_5_bps INTEGER,
 mint_supply_raw TEXT, mint_authority TEXT, freeze_authority TEXT, permanent_delegate TEXT);
CREATE TABLE label_results(
 observation_id INTEGER REFERENCES observations(id),label TEXT,version TEXT,
 outcome TEXT,reason TEXT,coverage_ok INTEGER,
 PRIMARY KEY(observation_id,label,version));
CREATE TABLE source_gaps(id INTEGER PRIMARY KEY,source TEXT,start REAL,end REAL,reason TEXT);
CREATE TABLE usage_counters(day TEXT,provider TEXT,requests INTEGER, PRIMARY KEY(day,provider));
"""


def test_old_v08_database_is_migrated_to_v9(tmp_path):
    path = tmp_path / 'old_v8.sqlite3'
    raw = sqlite3.connect(path)
    raw.executescript(OLD_V8_SCHEMA)
    raw.execute("INSERT INTO observations(id, mint, pool, started_at, horizon_s, interval_s, baseline_raw) VALUES(1, 'm1', 'p1', 100.0, 180, 60, '5000000')")
    raw.execute("INSERT INTO scheduled_checks(id, observation_id, due_at, status) VALUES(1, 1, 100.0, 'DONE'), (2, 1, 160.0, 'DONE'), (3, 1, 220.0, 'DONE'), (4, 1, 280.0, 'PENDING')")
    raw.execute("INSERT INTO snapshots(check_id, taken_at, reserve_raw, quote_status) VALUES(1, 100.0, '5000000', 'ROUTE_LOSS')")
    raw.execute("INSERT INTO snapshots(check_id, taken_at, reserve_raw, quote_status) VALUES(2, 160.0, '5000000', 'ROUTE_LOSS')")
    raw.execute("INSERT INTO snapshots(check_id, taken_at, reserve_raw, quote_status) VALUES(3, 220.0, '5000000', 'FOUND')")
    raw.commit()
    raw.close()

    c = db.connect(path)
    assert c.execute("PRAGMA user_version").fetchone()[0] == db.SCHEMA_VERSION
    obs_cols = {r['name'] for r in c.execute("PRAGMA table_info(observations)")}
    snap_cols = {r['name'] for r in c.execute("PRAGMA table_info(snapshots)")}
    assert 'route_first_seen_minute' in obs_cols
    assert 'route_first_seen_minute' in snap_cols

    # Verify backfill calculated first FOUND check at due_at=220 (minute 2)
    obs = c.execute("SELECT * FROM observations WHERE id=1").fetchone()
    assert obs['route_first_seen_minute'] == 2

    # Verify snapshots backfill
    snaps = c.execute("SELECT check_id, route_first_seen_minute FROM snapshots ORDER BY check_id").fetchall()
    for s in snaps:
        assert s['route_first_seen_minute'] == 2

    # Record new check 4 (due_at=280) and verify it retains route_first_seen_minute=2
    db.record_snapshot(c, 4, 280.0, 5000000, 'FOUND')
    snap4 = c.execute("SELECT route_first_seen_minute FROM snapshots WHERE check_id=4").fetchone()
    assert snap4['route_first_seen_minute'] == 2
    c.close()


OLD_V9_SCHEMA = """
PRAGMA user_version=9;
CREATE TABLE discoveries(
 id INTEGER PRIMARY KEY, mint TEXT NOT NULL, pool TEXT NOT NULL,
 detected_at REAL NOT NULL, event_time REAL, source TEXT NOT NULL,
 dex TEXT NOT NULL DEFAULT 'raydium_cpmm',
 initial_wsol_raw TEXT, initial_target_raw TEXT, initial_k_raw TEXT,
 UNIQUE(mint,pool));
CREATE TABLE admissions(
 id INTEGER PRIMARY KEY, discovery_id INTEGER UNIQUE REFERENCES discoveries(id),
 decision TEXT, reason TEXT, window_start REAL, sampling_version TEXT);
CREATE TABLE sampling_windows(
 window_start REAL PRIMARY KEY, decided_at REAL NOT NULL,
 candidate_count INTEGER NOT NULL, free_slots INTEGER NOT NULL, sampling_version TEXT NOT NULL);
CREATE TABLE observations(
 id INTEGER PRIMARY KEY, discovery_id INTEGER REFERENCES discoveries(id),
 mint TEXT NOT NULL,pool TEXT NOT NULL,started_at REAL NOT NULL,
 horizon_s INTEGER NOT NULL,interval_s INTEGER NOT NULL,baseline_raw TEXT NOT NULL,pilot INTEGER NOT NULL DEFAULT 1,
 scope_version TEXT NOT NULL DEFAULT 'scope_v1',
 q_amount TEXT, wsol_vault TEXT, source TEXT DEFAULT 'manual', dex TEXT NOT NULL DEFAULT 'raydium_cpmm',
 target_vault TEXT, amm_config TEXT, wsol_is_token_0 INTEGER, trade_fee_rate INTEGER, protocol_fee_rate INTEGER,
 fund_fee_rate INTEGER, creator_fee_rate INTEGER, creator_fee_on INTEGER, enable_creator_fee INTEGER,
 mint_decimals INTEGER, transfer_fee_bps INTEGER, transfer_fee_max TEXT,
 baseline_target_raw TEXT, baseline_k_raw TEXT, baseline_supply_raw TEXT,
 baseline_mint_authority TEXT, baseline_freeze_authority TEXT, extensions_status TEXT, permanent_delegate TEXT,
 initial_wsol_raw TEXT, initial_target_raw TEXT, initial_k_raw TEXT, failed_start INTEGER NOT NULL DEFAULT 0,
 unobserved_delay_s REAL, route_first_seen_minute INTEGER,
 UNIQUE(mint,pool,started_at));
CREATE TABLE scheduled_checks(
 id INTEGER PRIMARY KEY,observation_id INTEGER NOT NULL REFERENCES observations(id),
 due_at REAL NOT NULL,status TEXT NOT NULL DEFAULT 'PENDING', UNIQUE(observation_id,due_at));
CREATE TABLE snapshots(
 check_id INTEGER PRIMARY KEY REFERENCES scheduled_checks(id), taken_at REAL NOT NULL,
 reserve_raw TEXT,quote_status TEXT,raw_ref TEXT,
 target_reserve_raw TEXT, effective_wsol_raw TEXT, effective_target_raw TEXT, k_raw TEXT,
 jup_out_amount TEXT, jup_route_labels TEXT, local_sell_out_raw TEXT, quote_divergence_bps REAL,
 rt_001_bps INTEGER, rt_01_bps INTEGER, rt_1_bps INTEGER, rt_5_bps INTEGER,
 pi_001_bps INTEGER, pi_01_bps INTEGER, pi_1_bps INTEGER, pi_5_bps INTEGER,
 mint_supply_raw TEXT, mint_authority TEXT, freeze_authority TEXT, permanent_delegate TEXT,
 route_first_seen_minute INTEGER);
CREATE TABLE label_results(
 observation_id INTEGER REFERENCES observations(id),label TEXT,version TEXT,
 outcome TEXT,reason TEXT,coverage_ok INTEGER,
 PRIMARY KEY(observation_id,label,version));
CREATE TABLE source_gaps(id INTEGER PRIMARY KEY,source TEXT,start REAL,end REAL,reason TEXT);
CREATE TABLE usage_counters(day TEXT,provider TEXT,requests INTEGER, PRIMARY KEY(day,provider));
"""


def test_old_v09_database_is_migrated_to_v10(tmp_path):
    path = tmp_path / 'old_v9.sqlite3'
    raw = sqlite3.connect(path)
    raw.executescript(OLD_V9_SCHEMA)
    raw.execute("INSERT INTO discoveries(id, mint, pool, detected_at, source) VALUES(1, 'm1', 'p1', 100.0, 'test')")
    raw.execute("INSERT INTO observations(id, mint, pool, started_at, horizon_s, interval_s, baseline_raw) VALUES(1, 'm1', 'p1', 100.0, 3600, 60, '5000000')")
    raw.commit()
    raw.close()

    c = db.connect(path)
    assert c.execute("PRAGMA user_version").fetchone()[0] == db.SCHEMA_VERSION

    # 1. Discoveries migration columns
    disc_cols = {r['name'] for r in c.execute("PRAGMA table_info(discoveries)")}
    for col in ('is_migration', 'pool_creator', 'payer', 'signature', 'instruction_name', 'funnel_stage', 'exclusion_reason'):
        assert col in disc_cols

    # 2. Observations migration columns
    obs_cols = {r['name'] for r in c.execute("PRAGMA table_info(observations)")}
    for col in ('is_migration', 'pool_creator', 'payer'):
        assert col in obs_cols

    # 3. fee_account_events table exists
    tables = {r[0] for r in c.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    assert 'fee_account_events' in tables

    # 4. Record fee account event and test funnel summary
    db.record_fee_account_event(
        c,
        signature="sig_mig_1",
        detected_at=105.0,
        instruction_name="migrate_to_cpswap",
        funnel_stage="MIGRATION",
        is_migration=1,
        exclusion_reason="MIGRATION_LAUNCHPAD",
    )
    db.record_fee_account_event(
        c,
        signature="sig_init_1",
        detected_at=110.0,
        instruction_name="initialize",
        funnel_stage="ADMITTED",
        is_migration=0,
        is_wsol=1,
    )

    summary = db.get_funnel_summary(c)
    assert summary["all_fee_account_events"] == 2
    assert summary["migrations_detected"] == 1
    assert summary["migrate_to_cpswap"] == 1
    assert summary["admitted"] == 1
    assert summary["is_closed"] is True
    c.close()


def test_old_v10_database_is_migrated_to_v11(tmp_path):
    """Verify that an existing v10 database without lp_status_log is cleanly migrated to v11."""
    path = tmp_path / "old_v10.sqlite3"
    raw = sqlite3.connect(path)
    raw.executescript(OLD_V9_SCHEMA)
    raw.execute("PRAGMA user_version = 10")
    raw.execute("INSERT INTO discoveries(id, mint, pool, detected_at, source) VALUES(1, 'm1', 'p1', 100.0, 'test')")
    raw.execute("INSERT INTO observations(id, mint, pool, started_at, horizon_s, interval_s, baseline_raw) VALUES(1, 'm1', 'p1', 100.0, 3600, 60, '5000000')")
    raw.commit()
    raw.close()

    c = db.connect(path)
    try:
        assert c.execute("PRAGMA user_version").fetchone()[0] == db.SCHEMA_VERSION
        tables = {r["name"] for r in c.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert "lp_status_log" in tables

        db.record_lp_status_event(
            c,
            {
                "observation_id": 1,
                "pool": "p1",
                "lp_mint": "lp_mint_1",
                "creator_lp_ata": "ata_1",
                "timestamp": 115.0,
                "slot": 420001,
                "signature": "sig_burn_1",
                "instruction_name": "Burn",
                "event_type": "BURN",
                "creator_lp_balance_before": "1000000",
                "creator_lp_balance_after": "0",
                "creator_lp_delta": "-1000000",
                "lp_supply_before": "1000100",
                "lp_supply_after": "100",
                "burn_amount": "1000000",
                "transfer_to": None,
                "lp_status": "LP_FULLY_BURNED",
                "time_to_lp_protection_s": 15.0,
                "recorded_at": 115.5,
                "raw_ref": "data/raw/lp_events.jsonl",
            },
        )
        events = db.get_lp_status_events(c, observation_id=1)
        assert len(events) == 1
        assert events[0]["event_type"] == "BURN"
        assert events[0]["lp_status"] == "LP_FULLY_BURNED"
        assert events[0]["time_to_lp_protection_s"] == 15.0

        latest = db.get_pool_lp_status(c, 1)
        assert latest is not None
        assert latest["lp_status"] == "LP_FULLY_BURNED"
    finally:
        c.close()


def test_cohort4_drain_verifications_table_created_on_migration(tmp_path):
    path = tmp_path / "old.sqlite3"
    raw = sqlite3.connect(path)
    raw.executescript(OLD_SCHEMA)
    raw.commit()
    raw.close()

    c = db.connect(path)
    tables = {r["name"] for r in c.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    assert "cohort4_drain_verifications" in tables

    db.record_drain_verification(
        c,
        {
            "observation_id": 1,
            "pool": "test_pool",
            "pool_creator": "test_creator",
            "signature": "test_sig",
            "instruction_name": "Withdraw",
            "signer": "test_creator",
            "signer_is_creator": 1,
            "creator_lp_pre": 1000,
            "creator_lp_post": 0,
            "lp_mint": "test_lp_mint",
            "lp_supply_pre": 1000,
            "creator_lp_share_pre": 1.0,
            "lp_burned": 1000,
            "wsol_delta": -100,
            "target_delta": -200,
            "both_vault_deltas_negative": 1,
            "criterion_b_passed": 1,
            "recorded_at": 123456.78,
            "evidence_json_path": "data/tx_audit/test.json",
        },
    )
    rows = db.get_drain_verifications(c)
    assert len(rows) == 1
    assert rows[0]["creator_lp_pre"] == 1000
    assert rows[0]["creator_lp_post"] == 0
    assert rows[0]["criterion_b_passed"] == 1
    c.close()


def test_in_memory_db_connect_behavior_unchanged():
    c = db.connect(":memory:")
    try:
        assert c.execute("PRAGMA user_version").fetchone()[0] == db.SCHEMA_VERSION
        assert c.execute("PRAGMA journal_mode").fetchone()[0].lower() == "memory"
        assert c.execute("PRAGMA foreign_keys").fetchone()[0] == 1
        tables = {r["name"] for r in c.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert "observations" in tables
        assert "cohort4_drain_verifications" in tables
        assert "lp_status_log" in tables
    finally:
        c.close()


def test_migrate_copies_of_all_existing_databases_in_data_dir(tmp_path):
    """Copy data/monitor.sqlite3, data/monitor_cohort6_final_backup.sqlite3, and all older
    backups in data/ to tmp_path, run db.connect on each copy, and verify user_version,
    tables, key table row counts before/after, WAL mode, integrity_check, and zero changes
    to original files in data/.
    """
    import hashlib
    from pathlib import Path
    import shutil

    root_dir = Path(__file__).resolve().parent.parent
    data_dir = root_dir / "data"
    sqlite_files = sorted(data_dir.rglob("*.sqlite3"))
    assert len(sqlite_files) >= 1

    key_tables = (
        "discoveries",
        "admissions",
        "sampling_windows",
        "observations",
        "scheduled_checks",
        "snapshots",
        "label_results",
        "source_gaps",
        "usage_counters",
        "pilot_quotes",
        "simulations",
        "watch_queue",
        "fee_account_events",
        "cohort4_drain_verifications",
        "lp_status_log",
    )

    sha_before = {p: hashlib.sha256(p.read_bytes()).hexdigest() for p in sqlite_files}

    for idx, orig_db in enumerate(sqlite_files):
        rel_name = orig_db.relative_to(data_dir).as_posix().replace("/", "__")
        tmp_copy = tmp_path / f"{idx:02d}_{rel_name}"
        shutil.copy2(orig_db, tmp_copy)

        # Read-only inspection of the copy BEFORE db.connect
        ro_before = sqlite3.connect(f"file:{tmp_copy}?mode=ro", uri=True)
        try:
            uv_before = ro_before.execute("PRAGMA user_version").fetchone()[0]
            tables_before = {
                r[0] for r in ro_before.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
            }
            counts_before = {
                tbl: ro_before.execute(f"SELECT count(*) FROM {tbl}").fetchone()[0]
                for tbl in key_tables
                if tbl in tables_before
            }
        finally:
            ro_before.close()

        # Connect and migrate on the temporary copy
        conn = db.connect(tmp_copy)
        try:
            uv_after = conn.execute("PRAGMA user_version").fetchone()[0]
            jm_after = str(conn.execute("PRAGMA journal_mode").fetchone()[0]).lower()
            integrity = conn.execute("PRAGMA integrity_check").fetchone()[0]
            tables_after = {
                r["name"] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
            }
            counts_after = {
                tbl: conn.execute(f"SELECT count(*) FROM {tbl}").fetchone()[0]
                for tbl in key_tables
            }
        finally:
            conn.close()

        assert uv_before <= db.SCHEMA_VERSION
        assert uv_after == db.SCHEMA_VERSION, f"{orig_db}: expected user_version={db.SCHEMA_VERSION}, got {uv_after}"
        assert jm_after == "wal", f"{orig_db}: expected journal_mode=wal, got {jm_after}"
        assert integrity == "ok", f"{orig_db}: integrity_check={integrity}"

        for req_tbl in key_tables:
            assert req_tbl in tables_after, f"{orig_db}: missing table {req_tbl} after db.connect"

        for tbl, cnt_before in counts_before.items():
            assert counts_after[tbl] == cnt_before, (
                f"{orig_db} table {tbl}: row count changed from {cnt_before} to {counts_after[tbl]}"
            )

    # Verify all original DB files in data/ remain 100% untouched
    for p, digest in sha_before.items():
        assert hashlib.sha256(p.read_bytes()).hexdigest() == digest, f"Original DB modified: {p}"






