from risk_monitor import db,labels
from risk_monitor.storage import save_raw,load_raw

def test_replay(conn,cfg):
    oid=db.create_observation(conn,'m','p',0,1000,horizon=120)
    for row in db.series(conn,oid):
        db.record_snapshot(conn,row['planned_id'],row['due_at'],1000,'FOUND')
    a=labels.evaluate(conn,oid,cfg,10000)
    b=labels.evaluate(conn,oid,cfg,20000)
    assert a==b
    assert conn.execute('SELECT COUNT(*) FROM label_results').fetchone()[0]==5

def test_raw(tmp_path):
    ref=save_raw(tmp_path,'rpc','{"synthetic":true}',0)
    assert load_raw(tmp_path,ref)['payload']=='{"synthetic":true}'
