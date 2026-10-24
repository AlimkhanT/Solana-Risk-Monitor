from decimal import Decimal
from .db import series


def adequate(rows,flags,cfg):
    if not rows:
        return False,'no_planned_checks'
    if sum(flags)/len(flags)<cfg['minimum_valid_fraction']:
        return False,'insufficient_valid_fraction'
    run=0
    for flag in flags:
        run=0 if flag else run+1
        if run>cfg['maximum_consecutive_missing_checks']:
            return False,'consecutive_missing'
    last=rows[-1]
    if not flags[-1] or abs(last['taken_at']-last['due_at'])>cfg['final_tolerance_seconds']:
        return False,'final_check_invalid'
    return True,'coverage_ok'


def _positive_reason(base_reason,ok,why):
    return base_reason if ok else f'{base_reason};incomplete_coverage:{why}'


def evaluate(c,oid,cfg,as_of):
    """Returns list of (label, outcome, reason, coverage_ok)."""
    obs=c.execute('SELECT * FROM observations WHERE id=?',(oid,)).fetchone()
    if obs is None:
        raise ValueError('unknown observation')

    is_failed_start = (
        ('failed_start' in obs.keys() and bool(obs['failed_start']))
        or obs['horizon_s'] == 0
    )

    if not is_failed_start and as_of < obs['started_at'] + obs['horizon_s'] + cfg['coverage']['final_tolerance_seconds']:
        raise ValueError('observation horizon not closed')

    # Handle failed_start pools: only EARLY_RUG is POSITIVE; all 60m labels are NOT_APPLICABLE
    if is_failed_start:
        result = []
        for threshold in cfg['reserve_thresholds']:
            result.append((f'POOL_RESERVE_DROP_{round(threshold*100)}', 'NOT_APPLICABLE', 'pool_died_before_horizon_start', 1))
        for count in cfg['route_runs']:
            result.append((f'ROUTE_LOSS_{count}', 'NOT_APPLICABLE', 'pool_died_before_horizon_start', 1))
        if 'k_drop_thresholds' in cfg:
            for threshold in cfg['k_drop_thresholds']:
                result.append((f'LIQUIDITY_REMOVED_{round(threshold*100)}', 'NOT_APPLICABLE', 'pool_died_before_horizon_start', 1))
        if cfg.get('price_crash'):
            result.append(('PRICE_CRASH', 'NOT_APPLICABLE', 'pool_died_before_horizon_start', 1))
        if cfg.get('mint_dump_suspect'):
            result.append(('MINT_DUMP_SUSPECT', 'NOT_APPLICABLE', 'pool_died_before_horizon_start', 1))
        if cfg.get('pool_dead_token_alive'):
            result.append(('POOL_DEAD_TOKEN_ALIVE', 'NOT_APPLICABLE', 'pool_died_before_horizon_start', 1))

        # ONLY EARLY_RUG is POSITIVE
        result.append(('EARLY_RUG', 'POSITIVE', 'died_before_first_quote', 1))

        with c:
            c.executemany('INSERT OR REPLACE INTO label_results VALUES(?,?,?,?,?,?)',
                          [(oid, n, cfg['version'], o, r, k) for n, o, r, k in result])
        return result

    rows=series(c,oid)
    cov=cfg['coverage']
    timely=[r['taken_at'] is not None and abs(r['taken_at']-r['due_at'])<=cov['final_tolerance_seconds'] for r in rows]
    result=[]
    base=Decimal(obs['baseline_raw'])
    rflags=[t and r['reserve_raw'] is not None for r,t in zip(rows,timely)]
    ok,why=adequate(rows,rflags,cov)
    for threshold in cfg['reserve_thresholds']:
        crossed=any(flag and Decimal(r['reserve_raw'])<=base*(1-Decimal(str(threshold))) for r,flag in zip(rows,rflags))
        if crossed:
            result.append((f'POOL_RESERVE_DROP_{round(threshold*100)}','POSITIVE',_positive_reason('threshold_crossed',ok,why),int(ok)))
        else:
            result.append((f'POOL_RESERVE_DROP_{round(threshold*100)}','NEGATIVE' if ok else 'UNKNOWN',why,int(ok)))
    qflags=[t and r['quote_status'] in ('FOUND','ROUTE_LOSS','NO_ROUTE') for r,t in zip(rows,timely)]
    qok,qwhy=adequate(rows,qflags,cov)
    for count in cfg['route_runs']:
        seen=False;run=0;positive=False;recovered_later=False
        for r,valid in zip(rows,qflags):
            s=r['quote_status'] if valid else None
            if s=='FOUND':
                seen=True
                if positive or run >= count:
                    recovered_later = True
                run=0
            elif s in ('ROUTE_LOSS', 'NO_ROUTE') and seen:
                run+=1
                if run>=count:
                    positive=True
            else:
                run=0
        name=f'ROUTE_LOSS_{count}'
        if positive:
            # Check if reserve remained intact: no drop >= 50% relative to baseline
            reserve_intact = True
            if base > 0:
                for r, valid in zip(rows, rflags):
                    if valid and r['reserve_raw'] is not None:
                        if Decimal(r['reserve_raw']) <= base * Decimal("0.50"):
                            reserve_intact = False
                            break
            if recovered_later and reserve_intact:
                reason_str = _positive_reason('route_loss_indexing_lag', qok, qwhy)
            else:
                reason_str = _positive_reason('consecutive_no_route', qok, qwhy)
            result.append((name, 'POSITIVE', reason_str, int(qok)))
        elif not qok:
            result.append((name,'UNKNOWN',qwhy,0))
        else:
            result.append((name,'NEGATIVE' if seen else 'NOT_ESTABLISHED',qwhy,1))

    if 'k_drop_thresholds' in cfg and cfg['k_drop_thresholds']:
        base_k_raw = obs['baseline_k_raw'] if 'baseline_k_raw' in obs.keys() else None
        if base_k_raw is not None and int(base_k_raw) > 0:
            base_k = Decimal(base_k_raw)
            kflags = [t and r['k_raw'] is not None for r, t in zip(rows, timely)]
            kok, kwhy = adequate(rows, kflags, cov)
            for threshold in cfg['k_drop_thresholds']:
                thresh_dec = Decimal(str(threshold))
                crossed = any(
                    flag and (1 - Decimal(r['k_raw']) / base_k) >= thresh_dec
                    for r, flag in zip(rows, kflags)
                )
                label_name = f'LIQUIDITY_REMOVED_{round(threshold * 100)}'
                if crossed:
                    result.append((label_name, 'POSITIVE', _positive_reason('k_drop_crossed', kok, kwhy), int(kok)))
                else:
                    result.append((label_name, 'NEGATIVE' if kok else 'UNKNOWN', kwhy, int(kok)))
        else:
            for threshold in cfg['k_drop_thresholds']:
                label_name = f'LIQUIDITY_REMOVED_{round(threshold * 100)}'
                result.append((label_name, 'UNKNOWN', 'missing_v7_fields', 0))

    pc_cfg = cfg.get('price_crash')
    md_cfg = cfg.get('mint_dump_suspect')
    if pc_cfg or md_cfg:
        base_target_raw = obs['baseline_target_raw'] if 'baseline_target_raw' in obs.keys() else None
        base_k_raw = obs['baseline_k_raw'] if 'baseline_k_raw' in obs.keys() else None
        has_v7_baseline = (
            base_target_raw is not None
            and base_k_raw is not None
            and int(base_k_raw) > 0
        )
        if not has_v7_baseline:
            if pc_cfg:
                result.append(('PRICE_CRASH', 'UNKNOWN', 'missing_v7_fields', 0))
            if md_cfg:
                result.append(('MINT_DUMP_SUSPECT', 'UNKNOWN', 'missing_v7_fields', 0))
        else:
            base_wsol = Decimal(obs['baseline_raw'])
            base_target = Decimal(base_target_raw)
            base_k = Decimal(base_k_raw)
            base_supply = int(obs['baseline_supply_raw']) if ('baseline_supply_raw' in obs.keys() and obs['baseline_supply_raw'] is not None) else None
            base_mint_auth = obs['baseline_mint_authority'] if 'baseline_mint_authority' in obs.keys() else None

            v7_flags = [
                t and r['reserve_raw'] is not None and r['target_reserve_raw'] is not None and r['k_raw'] is not None
                for r, t in zip(rows, timely)
            ]
            v7_ok, v7_why = adequate(rows, v7_flags, cov)

            wsol_drop_thresh = Decimal(str(pc_cfg.get('wsol_drop_threshold', 0.80) if pc_cfg else 0.80))
            target_growth_thresh = Decimal(str(pc_cfg.get('target_growth_threshold', 0.0) if pc_cfg else 0.0))
            k_max_drop_thresh = Decimal(str(pc_cfg.get('k_max_drop', 0.20) if pc_cfg else 0.20))

            price_crash_detected = False
            mint_dump_detected = False

            for r, valid in zip(rows, v7_flags):
                if not valid:
                    continue
                wsol_cur = Decimal(r['effective_wsol_raw'] if r['effective_wsol_raw'] is not None else r['reserve_raw'])
                target_cur = Decimal(r['effective_target_raw'] if r['effective_target_raw'] is not None else r['target_reserve_raw'])
                k_cur = Decimal(r['k_raw'])

                wsol_drop = (1 - wsol_cur / base_wsol) >= wsol_drop_thresh
                target_growth = (target_cur - base_target) > target_growth_thresh
                k_drop = (1 - k_cur / base_k)
                k_stable = k_drop < k_max_drop_thresh

                if wsol_drop and target_growth and k_stable:
                    # Dump signature confirmed: wsol -80%, target up, k stable.
                    # Check mint exploit indicators:
                    cur_supply = int(r['mint_supply_raw']) if ('mint_supply_raw' in r.keys() and r['mint_supply_raw'] is not None) else None
                    supply_inflated = (cur_supply is not None and base_supply is not None and cur_supply > base_supply)

                    cur_mint_auth = r['mint_authority'] if 'mint_authority' in r.keys() else None
                    active_mint_auth = bool(cur_mint_auth) or bool(base_mint_auth)

                    snap_perm = r['permanent_delegate'] if 'permanent_delegate' in r.keys() else None
                    obs_perm = obs['permanent_delegate'] if 'permanent_delegate' in obs.keys() else None
                    has_perm_delegate = bool(snap_perm) or bool(obs_perm)

                    has_mint_privilege = supply_inflated or active_mint_auth or has_perm_delegate

                    if has_mint_privilege:
                        mint_dump_detected = True
                    else:
                        price_crash_detected = True

            # Mutually exclusive: if mint privilege -> only MINT_DUMP_SUSPECT. If pure market -> only PRICE_CRASH.
            if pc_cfg:
                if price_crash_detected and not mint_dump_detected:
                    result.append(('PRICE_CRASH', 'POSITIVE', _positive_reason('price_crash_detected', v7_ok, v7_why), int(v7_ok)))
                elif not v7_ok:
                    result.append(('PRICE_CRASH', 'UNKNOWN', v7_why, 0))
                else:
                    result.append(('PRICE_CRASH', 'NEGATIVE', v7_why, 1))

            if md_cfg:
                if mint_dump_detected:
                    result.append(('MINT_DUMP_SUSPECT', 'POSITIVE', _positive_reason('mint_dump_suspect_detected', v7_ok, v7_why), int(v7_ok)))
                elif not v7_ok:
                    result.append(('MINT_DUMP_SUSPECT', 'UNKNOWN', v7_why, 0))
                else:
                    result.append(('MINT_DUMP_SUSPECT', 'NEGATIVE', v7_why, 1))

    if cfg.get('pool_dead_token_alive'):
        dead_alive_seen = False
        for r, valid in zip(rows, qflags):
            if valid and r['quote_status'] == 'FOUND':
                res_val = int(r['effective_wsol_raw'] if r['effective_wsol_raw'] is not None else (r['reserve_raw'] or 0))
                k_val = int(r['k_raw']) if r['k_raw'] is not None else None
                jup_out = int(r['jup_out_amount']) if r['jup_out_amount'] is not None else 1
                if (res_val <= 0 or (k_val is not None and k_val <= 0)) and jup_out > 0:
                    dead_alive_seen = True
                    break
        if dead_alive_seen:
            result.append(('POOL_DEAD_TOKEN_ALIVE', 'POSITIVE', _positive_reason('pool_dead_quote_alive', qok, qwhy), int(qok)))
        elif not qok:
            result.append(('POOL_DEAD_TOKEN_ALIVE', 'UNKNOWN', qwhy, 0))
        else:
            result.append(('POOL_DEAD_TOKEN_ALIVE', 'NEGATIVE', qwhy, 1))

    er_cfg = cfg.get('early_rug')
    if er_cfg:
        init_wsol_raw = obs['initial_wsol_raw'] if 'initial_wsol_raw' in obs.keys() else None
        if init_wsol_raw is None or int(init_wsol_raw) <= 0:
            result.append(('EARLY_RUG', 'UNKNOWN', 'missing_initial_reserves', 0))
        else:
            thresh = Decimal(str(er_cfg.get('stricter_threshold', 0.90)))
            init_wsol = Decimal(init_wsol_raw)
            base_wsol = Decimal(obs['baseline_raw'])
            wsol_drop = (1 - base_wsol / init_wsol) if init_wsol > 0 else Decimal(0)

            init_k_raw = obs['initial_k_raw'] if 'initial_k_raw' in obs.keys() else None
            base_k_raw = obs['baseline_k_raw'] if 'baseline_k_raw' in obs.keys() else None
            k_drop = Decimal(0)
            if init_k_raw is not None and base_k_raw is not None and int(init_k_raw) > 0:
                k_drop = (1 - Decimal(base_k_raw) / Decimal(init_k_raw))

            if wsol_drop >= thresh:
                result.append(('EARLY_RUG', 'POSITIVE', _positive_reason('reserve_drop_in_unobserved_window', ok, why), int(ok)))
            elif k_drop >= thresh:
                result.append(('EARLY_RUG', 'POSITIVE', _positive_reason('k_drop_in_unobserved_window', ok, why), int(ok)))
            else:
                result.append(('EARLY_RUG', 'NEGATIVE', why if ok else 'incomplete_coverage', int(ok)))

    with c:
        c.executemany('INSERT OR REPLACE INTO label_results VALUES(?,?,?,?,?,?)',
                      [(oid,n,cfg['version'],o,r,k) for n,o,r,k in result])
    return result
