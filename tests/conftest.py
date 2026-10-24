import pytest
from risk_monitor.db import connect
from risk_monitor.settings import load

@pytest.fixture
def conn():
    c=connect(':memory:')
    yield c
    c.close()

@pytest.fixture
def cfg():
    return load()['labels']

@pytest.fixture
def sampling_cfg():
    return load()['sampling']
