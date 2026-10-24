from risk_monitor import db,labels,reporting
from risk_monitor.collector import ingest_saved_check
from risk_monitor.storage import load_raw


def test_positive_with_incomplete_coverage_is_flagged(conn,cfg):
    oid=db.create_observation(conn,'m','p',0,1000,horizon=600)
    for i,row in enumerate(db.series(conn,oid)):
        if i<=3:
            db.record_snapshot(conn,row['planned_id'],row['due_at'],100 if i==3 else 1000,'FOUND')
    res={n:(o,r,k) for n,o,r,k in labels.evaluate(conn,oid,cfg,10000)}
    outcome,reason,cov=res['POOL_RESERVE_DROP_80']
    assert outcome=='POSITIVE' and cov==0 and 'incomplete_coverage' in reason
    assert 'INCOMPLETE_COVERAGE' in reporting.report(conn,cfg['version'])


def test_complete_positive_not_flagged(conn,cfg):
    oid=db.create_observation(conn,'m','p',0,1000,horizon=120)
    for i,row in enumerate(db.series(conn,oid)):
        db.record_snapshot(conn,row['planned_id'],row['due_at'],100 if i==2 else 1000,'FOUND')
    res={n:(o,k) for n,o,_,k in labels.evaluate(conn,oid,cfg,10000)}
    assert res['POOL_RESERVE_DROP_80']==('POSITIVE',1)


def test_rejected_duplicate_leaves_orphan_raw_record(conn,tmp_path):
    oid=db.create_observation(conn,'m','p',0,1000,horizon=60)
    cid=db.series(conn,oid)[0]['planned_id']
    assert ingest_saved_check(conn,tmp_path,cid,0,1000,'FOUND','{"a":1}') is True
    assert ingest_saved_check(conn,tmp_path,cid,0,1000,'FOUND','{"a":1}') is False
    assert conn.execute('SELECT COUNT(*) FROM snapshots').fetchone()[0]==1
    day_file=next(tmp_path.rglob('observation.jsonl'))
    assert len(day_file.read_text().splitlines())==2
    ref=conn.execute('SELECT raw_ref FROM snapshots').fetchone()[0]
    assert load_raw(tmp_path,ref)['payload']=='{"a":1}'
