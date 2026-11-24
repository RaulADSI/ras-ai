import json
import pytest
from scripts.review.service import distribute
from scripts.review.worker import process_jobs
from tests.test_client_review import setup_review, payload

def groups():
    return [dict(property_ids=['S'],percentage='50.00'),
            dict(property_ids=['W6','W5','W4','W3','W2','W1'],percentage='50.00')]

@pytest.mark.parametrize('amount',[10893,5774,5832,-10893,-5774,-5832])
def test_equal_group_cents(amount):
    result=distribute(amount,groups())
    parts={r['property_id']:r['amount_cents'] for r in result}
    assert sum(parts.values())==amount
    assert abs(parts['S'])==(abs(amount)+1)//2
    west=[abs(parts['W'+str(i)]) for i in range(1,7)]
    assert sum(west)==abs(amount)//2
    assert max(west)-min(west)<=1
    assert west==sorted(west,reverse=True)
    assert result==distribute(amount,list(reversed(groups())))
    assert all(p*amount>0 for p in parts.values())

@pytest.mark.parametrize('bad',[
    [dict(property_ids=['S'],percentage='50.00'),dict(property_ids=['S'],percentage='50.00')],
    [dict(property_ids=[],percentage='50.00'),dict(property_ids=['W'],percentage='50.00')],
    [dict(property_ids=['S'],percentage='50.00'),dict(property_ids=['W'],percentage='49.99')],
    [dict(property_ids=['S'],percentage=50.0),dict(property_ids=['W'],percentage='50.00')],
])
def test_invalid_groups(bad):
    with pytest.raises(ValueError): distribute(10000,bad)

def test_zero_cent_members():
    with pytest.raises(ValueError): distribute(3,groups())

def test_group_decision_restart_replay(temp_db_conn):
    service,rid=setup_review(temp_db_conn)
    service.import_catalog([dict(property_id=p,company='RAS',name=p,accounting_code=p,active=True)
                            for p in ['S']+['W'+str(i) for i in range(1,7)]])
    p=payload(rid,[dict(transaction_id=1,decision='SPLIT',allocations=groups())])
    first=service.submit(p,declared_name='Test')
    assert first['accepted']==1
    assert process_jobs(temp_db_conn,[])['submission-1']['status']=='SUCCEEDED'
    from scripts.review.service import ReviewService
    assert ReviewService(temp_db_conn).submit(p,declared_name='Test')==first
    assert process_jobs(temp_db_conn,[])=={}
    assert temp_db_conn.execute('select sum(amount_cents),count(*) from review_decision_allocations').fetchone()==(101,7)
