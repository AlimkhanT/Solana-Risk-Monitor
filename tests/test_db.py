import pytest
from risk_monitor import db

def test_idempotent(conn):
    a=db.create_observation(conn,'m','p',0,100)
    assert a==db.create_observation(conn,'m','p',0,100)
    assert len(db.series(conn,a))==61

def test_large_integer(conn):
    db.create_observation(conn,'m','p',0,10**25)
    assert conn.execute('SELECT baseline_raw FROM observations').fetchone()[0]==str(10**25)

def test_conflict(conn):
    db.create_observation(conn,'m','p',0,100)
    with pytest.raises(ValueError):
        db.create_observation(conn,'m','p',0,200)

def test_invalid_schedule(conn):
    with pytest.raises(ValueError):
        db.create_observation(conn,'m','p',0,100,interval=0)

def test_user_version_set(conn):
    assert conn.execute('PRAGMA user_version').fetchone()[0]==db.SCHEMA_VERSION
