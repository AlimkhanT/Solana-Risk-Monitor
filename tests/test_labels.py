import pytest
from risk_monitor import db,labels

def filled(c,statuses,reserves,times=None):
    oid=db.create_observation(c,'m','p',0,1000,horizon=(len(statuses)-1)*60)
    for i,(row,status,reserve) in enumerate(zip(db.series(c,oid),statuses,reserves)):
        if status is not None:
            db.record_snapshot(c,row['planned_id'],times[i] if times else row['due_at'],reserve,status)
    return oid

def outcomes(c,oid,cfg):
    return {n:o for n,o,_,_k in labels.evaluate(c,oid,cfg,10000)}

def test_positive(conn,cfg):
    oid=filled(conn,['FOUND']+['NO_ROUTE']*3,[1000,1000,100,100])
    o=outcomes(conn,oid,cfg)
    assert o['POOL_RESERVE_DROP_80']=='POSITIVE' and o['ROUTE_LOSS_3']=='POSITIVE'

def test_error_breaks_run(conn,cfg):
    oid=filled(conn,['FOUND','NO_ROUTE','SOURCE_ERROR','NO_ROUTE','NO_ROUTE'],[1000]*5)
    assert outcomes(conn,oid,cfg)['ROUTE_LOSS_3']!='POSITIVE'

def test_not_established(conn,cfg):
    oid=filled(conn,['NO_ROUTE']*5,[1000]*5)
    assert outcomes(conn,oid,cfg)['ROUTE_LOSS_3']=='NOT_ESTABLISHED'

def test_missing_unknown(conn,cfg):
    oid=filled(conn,['FOUND',None,None,None],[1000]*4)
    assert outcomes(conn,oid,cfg)['ROUTE_LOSS_3']=='UNKNOWN'

def test_decimal_boundary(conn,cfg):
    oid=filled(conn,['FOUND']*3,[1000,200,200])
    assert outcomes(conn,oid,cfg)['POOL_RESERVE_DROP_80']=='POSITIVE'

def test_early_rejected(conn,cfg):
    oid=db.create_observation(conn,'m','p',0,1000)
    with pytest.raises(ValueError):
        labels.evaluate(conn,oid,cfg,100)

def test_stale_checks_not_counted(conn,cfg):
    oid=filled(conn,['FOUND','NO_ROUTE','NO_ROUTE','NO_ROUTE'],[1000]*4,[0,200,260,320])
    assert outcomes(conn,oid,cfg)['ROUTE_LOSS_3']=='UNKNOWN'


def test_labels_evaluate_returns_coverage_ok_1_for_timely_snapshots(conn, cfg):
    """Explicitly verify that when all snapshots are taken within tolerance (timely),
    coverage_ok == 1 across all evaluated labels, whereas untimely snapshots yield coverage_ok == 0.
    """
    epoch_start = 1_792_600_000.0
    oid_timely = db.create_observation(conn, 'mint_x', 'pool_x', epoch_start, 1000, horizon=180)
    # 4 checks: due at 0, 60, 120, 180. taken_at slightly shifted (+2s jitter)
    for row in db.series(conn, oid_timely):
        taken = row['due_at'] + 2.0  # within 30s tolerance
        db.record_snapshot(conn, row['planned_id'], taken, 1000, 'FOUND')

    res_timely = labels.evaluate(conn, oid_timely, cfg, as_of=epoch_start + 180 + 35)
    assert len(res_timely) > 0
    for label_name, outcome, reason, cov_ok in res_timely:
        assert cov_ok == 1, f"Expected coverage_ok=1 for {label_name}, got {cov_ok} ({reason})"
        assert outcome != 'UNKNOWN'

    # Untimely snapshots (incident condition: taken 100s late or early, exceeding 30s tolerance)
    oid_untimely = db.create_observation(conn, 'mint_y', 'pool_y', epoch_start, 1000, horizon=180)
    for row in db.series(conn, oid_untimely):
        taken = row['due_at'] + 45.0  # exceeds 30s tolerance
        db.record_snapshot(conn, row['planned_id'], taken, 1000, 'FOUND')

    res_untimely = labels.evaluate(conn, oid_untimely, cfg, as_of=epoch_start + 180 + 50)
    for label_name, outcome, reason, cov_ok in res_untimely:
        assert cov_ok == 0, f"Expected coverage_ok=0 for untimely {label_name}, got {cov_ok}"
        assert outcome == 'UNKNOWN'


def test_labels_v2_pool_dead_token_alive(conn):
    cfg_v2 = {
        'version': 'labels_v2',
        'reserve_thresholds': [0.80],
        'route_runs': [3],
        'k_drop_thresholds': [0.75],
        'pool_dead_token_alive': True,
        'coverage': {
            'minimum_valid_fraction': 0.90,
            'maximum_consecutive_missing_checks': 2,
            'final_tolerance_seconds': 30,
        },
    }
    oid = db.create_observation(conn, 'mint_dead', 'pool_dead', 0, 1000, horizon=180, baseline_k_raw=10_000_000)
    rows = db.series(conn, oid)

    # Check 0: local reserve 1000, quote FOUND
    db.record_snapshot(conn, rows[0]['planned_id'], 0, 1000, 'FOUND', effective_wsol_raw=1000, k_raw=10_000_000, jup_out_amount=5000)
    # Check 1: local pool drained (reserve 0), but Jupiter quote FOUND (e.g. route exists via Orca/Whirlpool)
    db.record_snapshot(conn, rows[1]['planned_id'], 60, 0, 'FOUND', effective_wsol_raw=0, k_raw=0, jup_out_amount=4800)
    # Check 2: still drained, quote FOUND
    db.record_snapshot(conn, rows[2]['planned_id'], 120, 0, 'FOUND', effective_wsol_raw=0, k_raw=0, jup_out_amount=4500)
    # Check 3: end of horizon
    db.record_snapshot(conn, rows[3]['planned_id'], 180, 0, 'FOUND', effective_wsol_raw=0, k_raw=0, jup_out_amount=4200)

    res = {n: o for n, o, _, _ in labels.evaluate(conn, oid, cfg_v2, as_of=220)}
    assert res['POOL_DEAD_TOKEN_ALIVE'] == 'POSITIVE'
    assert res['LIQUIDITY_REMOVED_75'] == 'POSITIVE'


def test_labels_v2_pool_healthy_negative(conn):
    cfg_v2 = {
        'version': 'labels_v2',
        'reserve_thresholds': [0.80],
        'route_runs': [3],
        'k_drop_thresholds': [0.75, 0.90],
        'pool_dead_token_alive': True,
        'coverage': {
            'minimum_valid_fraction': 0.90,
            'maximum_consecutive_missing_checks': 2,
            'final_tolerance_seconds': 30,
        },
    }
    oid = db.create_observation(conn, 'mint_alive', 'pool_alive', 0, 1000, horizon=180, baseline_k_raw=10_000_000)
    rows = db.series(conn, oid)

    # All checks have healthy local reserve and k (e.g. only 20% k drop, not 75%)
    for r in rows:
        db.record_snapshot(
            conn,
            r['planned_id'],
            r['due_at'],
            900,
            'FOUND',
            effective_wsol_raw=900,
            k_raw=8_000_000,  # 20% drop
            jup_out_amount=5000,
        )

    res = {n: o for n, o, _, _ in labels.evaluate(conn, oid, cfg_v2, as_of=220)}
    assert res['POOL_DEAD_TOKEN_ALIVE'] == 'NEGATIVE'
    assert res['LIQUIDITY_REMOVED_75'] == 'NEGATIVE'
    assert res['LIQUIDITY_REMOVED_90'] == 'NEGATIVE'


def _make_cfg_v2():
    return {
        'version': 'labels_v2',
        'reserve_thresholds': [0.80],
        'route_runs': [3],
        'k_drop_thresholds': [0.75, 0.90],
        'pool_dead_token_alive': True,
        'price_crash': {
            'wsol_drop_threshold': 0.80,
            'target_growth_threshold': 0.0,
            'k_max_drop': 0.20,
        },
        'mint_dump_suspect': {
            'wsol_drop_threshold': 0.80,
            'target_growth_threshold': 0.0,
            'k_max_drop': 0.20,
        },
        'coverage': {
            'minimum_valid_fraction': 0.90,
            'maximum_consecutive_missing_checks': 2,
            'final_tolerance_seconds': 30,
        },
    }


def test_labels_v2_price_crash_pure_market_sell(conn):
    cfg = _make_cfg_v2()
    # Baseline: 10_000 wsol, 100_000 target, k=1_000_000_000, supply=1_000_000, revoked authorities
    oid = db.create_observation(
        conn, 'mint_pc', 'pool_pc', 0, 10_000, horizon=180,
        baseline_target_raw=100_000, baseline_k_raw=1_000_000_000,
        baseline_supply_raw=1_000_000, baseline_mint_authority=None,
    )
    rows = db.series(conn, oid)

    # Check 0: normal state
    db.record_snapshot(conn, rows[0]['planned_id'], 0, 10_000, 'FOUND',
                       target_reserve_raw=100_000, k_raw=1_000_000_000, mint_supply_raw=1_000_000)
    # Check 1: 85% wsol drop (1,500 left), target tokens flooded (666,666), k is stable (1_000_000_000), supply constant
    db.record_snapshot(conn, rows[1]['planned_id'], 60, 1_500, 'FOUND',
                       target_reserve_raw=666_666, k_raw=1_000_000_000, mint_supply_raw=1_000_000)
    # Check 2 & 3: end of horizon
    db.record_snapshot(conn, rows[2]['planned_id'], 120, 1_500, 'FOUND',
                       target_reserve_raw=666_666, k_raw=1_000_000_000, mint_supply_raw=1_000_000)
    db.record_snapshot(conn, rows[3]['planned_id'], 180, 1_500, 'FOUND',
                       target_reserve_raw=666_666, k_raw=1_000_000_000, mint_supply_raw=1_000_000)

    res = {n: o for n, o, _, _ in labels.evaluate(conn, oid, cfg, as_of=220)}
    # Pure market dump: PRICE_CRASH is POSITIVE, MINT_DUMP_SUSPECT is NEGATIVE (mutually exclusive!)
    assert res['PRICE_CRASH'] == 'POSITIVE'
    assert res['MINT_DUMP_SUSPECT'] == 'NEGATIVE'
    assert res['LIQUIDITY_REMOVED_75'] == 'NEGATIVE'


def test_labels_v2_mint_dump_suspect_supply_inflation(conn):
    cfg = _make_cfg_v2()
    # Same dump signature, but tokens were freshly minted (supply inflated from 1M to 2M)
    oid = db.create_observation(
        conn, 'mint_inf', 'pool_inf', 0, 10_000, horizon=180,
        baseline_target_raw=100_000, baseline_k_raw=1_000_000_000,
        baseline_supply_raw=1_000_000, baseline_mint_authority=None,
    )
    rows = db.series(conn, oid)

    db.record_snapshot(conn, rows[0]['planned_id'], 0, 10_000, 'FOUND',
                       target_reserve_raw=100_000, k_raw=1_000_000_000, mint_supply_raw=1_000_000)
    db.record_snapshot(conn, rows[1]['planned_id'], 60, 1_500, 'FOUND',
                       target_reserve_raw=666_666, k_raw=1_000_000_000, mint_supply_raw=2_000_000)
    db.record_snapshot(conn, rows[2]['planned_id'], 120, 1_500, 'FOUND',
                       target_reserve_raw=666_666, k_raw=1_000_000_000, mint_supply_raw=2_000_000)
    db.record_snapshot(conn, rows[3]['planned_id'], 180, 1_500, 'FOUND',
                       target_reserve_raw=666_666, k_raw=1_000_000_000, mint_supply_raw=2_000_000)

    res = {n: o for n, o, _, _ in labels.evaluate(conn, oid, cfg, as_of=220)}
    # Mint exploit confirmed: MINT_DUMP_SUSPECT is POSITIVE, PRICE_CRASH is NEGATIVE (mutually exclusive!)
    assert res['MINT_DUMP_SUSPECT'] == 'POSITIVE'
    assert res['PRICE_CRASH'] == 'NEGATIVE'
    assert res['LIQUIDITY_REMOVED_75'] == 'NEGATIVE'


def test_labels_v2_mint_dump_suspect_active_mint_authority(conn):
    cfg = _make_cfg_v2()
    # Same dump signature, supply constant, but mint authority is active
    oid = db.create_observation(
        conn, 'mint_auth', 'pool_auth', 0, 10_000, horizon=180,
        baseline_target_raw=100_000, baseline_k_raw=1_000_000_000,
        baseline_supply_raw=1_000_000, baseline_mint_authority='active_authority_key',
    )
    rows = db.series(conn, oid)

    for r in rows:
        wsol = 10_000 if r['due_at'] == 0 else 1_500
        target = 100_000 if r['due_at'] == 0 else 666_666
        db.record_snapshot(conn, r['planned_id'], r['due_at'], wsol, 'FOUND',
                           target_reserve_raw=target, k_raw=1_000_000_000,
                           mint_supply_raw=1_000_000, mint_authority='active_authority_key')

    res = {n: o for n, o, _, _ in labels.evaluate(conn, oid, cfg, as_of=220)}
    assert res['MINT_DUMP_SUSPECT'] == 'POSITIVE'
    assert res['PRICE_CRASH'] == 'NEGATIVE'


def test_labels_v2_mint_dump_suspect_permanent_delegate(conn):
    cfg = _make_cfg_v2()
    # Same dump signature, but token has permanent delegate privilege
    oid = db.create_observation(
        conn, 'mint_del', 'pool_del', 0, 10_000, horizon=180,
        baseline_target_raw=100_000, baseline_k_raw=1_000_000_000,
        baseline_supply_raw=1_000_000, baseline_mint_authority=None,
        permanent_delegate='delegate_authority_key',
    )
    rows = db.series(conn, oid)

    for r in rows:
        wsol = 10_000 if r['due_at'] == 0 else 1_500
        target = 100_000 if r['due_at'] == 0 else 666_666
        db.record_snapshot(conn, r['planned_id'], r['due_at'], wsol, 'FOUND',
                           target_reserve_raw=target, k_raw=1_000_000_000,
                           mint_supply_raw=1_000_000, permanent_delegate='delegate_authority_key')

    res = {n: o for n, o, _, _ in labels.evaluate(conn, oid, cfg, as_of=220)}
    assert res['MINT_DUMP_SUSPECT'] == 'POSITIVE'
    assert res['PRICE_CRASH'] == 'NEGATIVE'


def test_labels_v2_zero_permanent_delegate_is_not_active_and_yields_price_crash(conn):
    cfg = _make_cfg_v2()
    # Permanent delegate is None / inactive
    oid = db.create_observation(
        conn, 'mint_nodel', 'pool_nodel', 0, 10_000, horizon=180,
        baseline_target_raw=100_000, baseline_k_raw=1_000_000_000,
        baseline_supply_raw=1_000_000, baseline_mint_authority=None,
        permanent_delegate=None,
    )
    rows = db.series(conn, oid)

    for r in rows:
        wsol = 10_000 if r['due_at'] == 0 else 1_500
        target = 100_000 if r['due_at'] == 0 else 666_666
        db.record_snapshot(conn, r['planned_id'], r['due_at'], wsol, 'FOUND',
                           target_reserve_raw=target, k_raw=1_000_000_000,
                           mint_supply_raw=1_000_000, permanent_delegate=None)

    res = {n: o for n, o, _, _ in labels.evaluate(conn, oid, cfg, as_of=220)}
    assert res['PRICE_CRASH'] == 'POSITIVE'
    assert res['MINT_DUMP_SUSPECT'] == 'NEGATIVE'


def test_labels_v2_liquidity_removal_does_not_trigger_price_crash(conn):
    cfg = _make_cfg_v2()
    # LP withdrawal: 50% liquidity pulled out (both reserves cut by 50%, k drops by 75%)
    oid = db.create_observation(
        conn, 'mint_rug', 'pool_rug', 0, 10_000, horizon=180,
        baseline_target_raw=100_000, baseline_k_raw=1_000_000_000,
        baseline_supply_raw=1_000_000, baseline_mint_authority=None,
    )
    rows = db.series(conn, oid)

    db.record_snapshot(conn, rows[0]['planned_id'], 0, 10_000, 'FOUND',
                       target_reserve_raw=100_000, k_raw=1_000_000_000, mint_supply_raw=1_000_000)
    for r in rows[1:]:
        db.record_snapshot(conn, r['planned_id'], r['due_at'], 5_000, 'FOUND',
                           target_reserve_raw=50_000, k_raw=250_000_000, mint_supply_raw=1_000_000)

    res = {n: o for n, o, _, _ in labels.evaluate(conn, oid, cfg, as_of=220)}
    # LP removal triggers LIQUIDITY_REMOVED_75, but NOT PRICE_CRASH (target did not grow, k was not stable)
    assert res['LIQUIDITY_REMOVED_75'] == 'POSITIVE'
    assert res['PRICE_CRASH'] == 'NEGATIVE'
    assert res['MINT_DUMP_SUSPECT'] == 'NEGATIVE'


def test_labels_v2_gray_zone_k_drop_between_20_and_75(conn):
    cfg = _make_cfg_v2()
    # k_drop = 40% (between 20% and 75%): neither price crash nor liquidity removal triggers
    oid = db.create_observation(
        conn, 'mint_gray', 'pool_gray', 0, 10_000, horizon=180,
        baseline_target_raw=100_000, baseline_k_raw=1_000_000_000,
        baseline_supply_raw=1_000_000, baseline_mint_authority=None,
    )
    rows = db.series(conn, oid)

    for r in rows:
        wsol = 10_000 if r['due_at'] == 0 else 2_000  # 80% drop
        target = 100_000 if r['due_at'] == 0 else 300_000  # target grew
        k = 1_000_000_000 if r['due_at'] == 0 else 600_000_000  # 40% k drop (gray zone!)
        db.record_snapshot(conn, r['planned_id'], r['due_at'], wsol, 'FOUND',
                           target_reserve_raw=target, k_raw=k, mint_supply_raw=1_000_000)

    res = {n: o for n, o, _, _ in labels.evaluate(conn, oid, cfg, as_of=220)}
    assert res['PRICE_CRASH'] == 'NEGATIVE'
    assert res['MINT_DUMP_SUSPECT'] == 'NEGATIVE'
    assert res['LIQUIDITY_REMOVED_75'] == 'NEGATIVE'


def test_labels_v2_missing_v7_fields_returns_unknown(conn):
    cfg = _make_cfg_v2()
    # Old-era observation without baseline_target_raw and baseline_k_raw
    oid = db.create_observation(conn, 'mint_old', 'pool_old', 0, 10_000, horizon=180)
    rows = db.series(conn, oid)

    # Old snapshots without v7 columns
    db.record_snapshot(conn, rows[0]['planned_id'], 0, 10_000, 'FOUND')
    db.record_snapshot(conn, rows[1]['planned_id'], 60, 1_000, 'FOUND')
    db.record_snapshot(conn, rows[2]['planned_id'], 120, 1_000, 'FOUND')
    db.record_snapshot(conn, rows[3]['planned_id'], 180, 1_000, 'FOUND')

    results = labels.evaluate(conn, oid, cfg, as_of=220)
    res_map = {n: (o, r) for n, o, r, _ in results}

    # Old labels evaluate normally
    assert res_map['POOL_RESERVE_DROP_80'][0] == 'POSITIVE'

    # All new v7 labels return UNKNOWN with reason 'missing_v7_fields'
    assert res_map['LIQUIDITY_REMOVED_75'] == ('UNKNOWN', 'missing_v7_fields')
    assert res_map['LIQUIDITY_REMOVED_90'] == ('UNKNOWN', 'missing_v7_fields')
    assert res_map['PRICE_CRASH'] == ('UNKNOWN', 'missing_v7_fields')
    assert res_map['MINT_DUMP_SUSPECT'] == ('UNKNOWN', 'missing_v7_fields')


