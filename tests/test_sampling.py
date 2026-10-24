from risk_monitor.sampling import select

def test_reproducible():
    c=[('m'+str(i),'p') for i in range(20)]
    assert select(c,'s',10)==select(c[::-1],'s',10)

def test_capacity():
    assert all(d=='NO_CAPACITY' for _,d in select([('m','p')],'s',0))

def test_limit():
    c=[(str(i),'p') for i in range(10)]
    assert sum(d=='ADMITTED' for _,d in select(c,'s',10))==2
