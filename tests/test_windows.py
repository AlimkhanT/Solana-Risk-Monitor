import pytest
from risk_monitor import discovery,reporting
from risk_monitor.sampling import admit_window,sweep_late


def count(conn,sql,*a):
    return conn.execute(sql,a).fetchone()[0]


def test_reported_scenario_cannot_exceed_two_admissions(conn,sampling_cfg):
    for i in range(3):
        discovery.register(conn,f'a{i}','p',10.0+i)
    admit_window(conn,0,sampling_cfg,free_slots=10,as_of=60)
    for i in range(3):
        discovery.register(conn,f'b{i}','p',20.0+i)
    with pytest.raises(ValueError,match='already decided'):
        admit_window(conn,0,sampling_cfg,free_slots=10,as_of=61)
    assert count(conn,"SELECT COUNT(*) FROM admissions WHERE decision='ADMITTED'")==2
    assert sweep_late(conn,sampling_cfg)==3
    assert count(conn,"SELECT COUNT(*) FROM admissions WHERE decision='ADMITTED'")==2
    assert count(conn,"SELECT COUNT(*) FROM admissions WHERE reason='late_after_window_decided'")==3
    assert count(conn,'SELECT COUNT(*) FROM admissions')==6


def test_open_window_rejected_and_writes_nothing(conn,sampling_cfg):
    discovery.register(conn,'m','p',10.0)
    with pytest.raises(ValueError,match='not closed'):
        admit_window(conn,0,sampling_cfg,5,as_of=59.9)
    assert count(conn,'SELECT COUNT(*) FROM admissions')==0
    assert count(conn,'SELECT COUNT(*) FROM sampling_windows')==0
    admit_window(conn,0,sampling_cfg,5,as_of=60)
    assert count(conn,'SELECT COUNT(*) FROM admissions')==1


def test_unaligned_and_negative_rejected(conn,sampling_cfg):
    with pytest.raises(ValueError,match='aligned'):
        admit_window(conn,30,sampling_cfg,5,as_of=1000)
    with pytest.raises(ValueError):
        admit_window(conn,0,sampling_cfg,-1,as_of=1000)
    assert count(conn,'SELECT COUNT(*) FROM sampling_windows')==0


def test_second_call_same_data_also_refused(conn,sampling_cfg):
    discovery.register(conn,'m','p',10.0)
    admit_window(conn,0,sampling_cfg,5,as_of=60)
    with pytest.raises(ValueError,match='already decided'):
        admit_window(conn,0,sampling_cfg,5,as_of=100)
    assert count(conn,'SELECT COUNT(*) FROM admissions')==1


def test_window_record_is_stored(conn,sampling_cfg):
    for i in range(4):
        discovery.register(conn,f'm{i}','p',65.0+i)
    admit_window(conn,60,sampling_cfg,free_slots=1,as_of=120)
    row=conn.execute('SELECT * FROM sampling_windows').fetchone()
    assert (row['window_start'],row['candidate_count'],row['free_slots'],row['sampling_version'])==(60,4,1,'sampling_v1')
    got={(r['decision'],r['reason']):r['n'] for r in conn.execute('SELECT decision,reason,COUNT(*) n FROM admissions GROUP BY decision,reason')}
    assert got=={('ADMITTED','ranked_within_limit'):1,('NO_CAPACITY','no_free_slots'):3}


def test_window_cap_reason_and_report(conn,sampling_cfg):
    for i in range(5):
        discovery.register(conn,f'm{i}','p',10.0+i)
    admit_window(conn,0,sampling_cfg,free_slots=10,as_of=60)
    got={(r['decision'],r['reason']):r['n'] for r in conn.execute('SELECT decision,reason,COUNT(*) n FROM admissions GROUP BY decision,reason')}
    assert got=={('ADMITTED','ranked_within_limit'):2,('NOT_SELECTED','window_cap'):3}
    text=reporting.report(conn,'labels_v1')
    assert 'window_cap' in text and 'sampling_windows: 1' in text


def test_empty_window_is_recorded_and_blocks_late_admission(conn,sampling_cfg):
    admit_window(conn,0,sampling_cfg,5,as_of=60)
    discovery.register(conn,'late','p',30.0)
    assert sweep_late(conn,sampling_cfg)==1
    assert count(conn,"SELECT COUNT(*) FROM admissions WHERE decision='ADMITTED'")==0


def test_sweep_leaves_undecided_windows_alone(conn,sampling_cfg):
    discovery.register(conn,'m','p',130.0)
    assert sweep_late(conn,sampling_cfg)==0
    assert count(conn,'SELECT COUNT(*) FROM admissions')==0
