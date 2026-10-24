import hashlib,json,sqlite3

REASONS={'ADMITTED':'ranked_within_limit','NOT_SELECTED':'window_cap','NO_CAPACITY':'no_free_slots'}
LATE_REASON='late_after_window_decided'


def select(candidates,seed,free_slots,max_admissions=2):
    """candidates: unique (mint, pool) tuples. Returns ordered (candidate, decision)."""
    if len(set(candidates))!=len(candidates):
        raise ValueError('deduplicate candidates before sampling')
    def rank(pair):
        canonical=json.dumps([seed,*pair],ensure_ascii=False,separators=(',',':'))
        return hashlib.sha256(canonical.encode()).hexdigest(),pair
    ordered=sorted(candidates,key=rank)
    n=max(0,min(free_slots,max_admissions))
    return [(pair,'ADMITTED' if i<n else ('NO_CAPACITY' if free_slots<=i else 'NOT_SELECTED'))
            for i,pair in enumerate(ordered)]


def admit_window(c,window_start,cfg,free_slots,as_of):
    """Decide and record admissions for ONE closed, aligned window. Decided exactly once.
    Raises ValueError (and writes nothing) if the window is unaligned, not yet closed, or already decided."""
    w=cfg['window_seconds']
    if window_start % w != 0:
        raise ValueError('window_start must be aligned to window_seconds')
    if as_of < window_start + w:
        raise ValueError('window is not closed yet')
    if free_slots < 0:
        raise ValueError('free_slots must be >= 0')
    end=window_start+w
    try:
        with c:
            rows=c.execute('SELECT d.id,d.mint,d.pool FROM discoveries d LEFT JOIN admissions a ON a.discovery_id=d.id '
                           'WHERE a.id IS NULL AND d.detected_at>=? AND d.detected_at<?',(window_start,end)).fetchall()
            c.execute('INSERT INTO sampling_windows(window_start,decided_at,candidate_count,free_slots,sampling_version) '
                      'VALUES(?,?,?,?,?)',(window_start,as_of,len(rows),free_slots,cfg['version']))
            ids={(r['mint'],r['pool']):r['id'] for r in rows}
            decisions=select(list(ids),cfg['seed'],free_slots,cfg['max_admissions_per_window'])
            c.executemany('INSERT INTO admissions(discovery_id,decision,reason,window_start,sampling_version) VALUES(?,?,?,?,?)',
                          [(ids[pair],d,REASONS[d],window_start,cfg['version']) for pair,d in decisions])
    except sqlite3.IntegrityError as e:
        raise ValueError('window already decided') from e
    return decisions


def sweep_late(c,cfg):
    """Record discoveries that arrived after their window was already decided. They are never admitted."""
    w=cfg['window_seconds']
    decided={r[0] for r in c.execute('SELECT window_start FROM sampling_windows')}
    rows=c.execute('SELECT d.id,d.detected_at FROM discoveries d LEFT JOIN admissions a ON a.discovery_id=d.id WHERE a.id IS NULL').fetchall()
    late=[(r['id'],(r['detected_at']//w)*w) for r in rows if (r['detected_at']//w)*w in decided]
    with c:
        c.executemany('INSERT INTO admissions(discovery_id,decision,reason,window_start,sampling_version) VALUES(?,?,?,?,?)',
                      [(i,'NOT_SELECTED',LATE_REASON,ws,cfg['version']) for i,ws in late])
    return len(late)
