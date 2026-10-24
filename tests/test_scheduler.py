from risk_monitor import db,scheduler

def test_mark_missed(conn):
    db.create_observation(conn,'m','p',0,1000,horizon=120)
    assert scheduler.mark_missed(conn,100,30)==2
    assert len(scheduler.due(conn,120))==1

def test_no_future(conn):
    db.create_observation(conn,'m','p',100,1000)
    assert not scheduler.due(conn,99)
