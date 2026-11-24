import json
import sqlite3

import pytest

from scripts.review.vendor_gl import VendorDirectory, resolve_gl, match_authorized_gl
from scripts.review.gl_reprocessing import reprocess_gl
from scripts.review.worker import process_jobs
from test_client_review import setup_review, payload


def directory(vendors=None):
    return VendorDirectory(vendors if vendors is not None else [dict(name='Vendor',company_name='Legal Vendor',default_gl_account='6435 - General Repairs',row=2,sheet='vendor_directory')],
        [dict(code='6435',name='General Repairs',value='6435: General Repairs'),
         dict(code='6461',name='Supplies',value='6461: Supplies')],source_sha256='a'*64,source_name='test.xlsx')


@pytest.mark.parametrize('client,rule,source,value',[
    ('6461: Supplies','6435: General Repairs','CLIENT','6461: Supplies'),
    (None,'6461: Supplies','AUTHORIZED_RULE','6461: Supplies'),
    ('',None,'VENDOR_DIRECTORY','6435: General Repairs'),
    (None,'DEFAULT_GL','VENDOR_DIRECTORY','6435: General Repairs'),
])
def test_priority(client,rule,source,value):
    result=resolve_gl(directory(),vendor_name='Vendor',client_gl=client,rule_gl=rule)
    assert result['gl_source']==source and result['gl_account']==value
    assert result['blockers']==[]
    if client or rule=='6461: Supplies':
        assert result['discrepancies']


def test_invalid_client_never_falls_back():
    result=resolve_gl(directory(),vendor_name='Vendor',client_gl='9999: Made up')
    assert result['gl_account']=='9999: Made up'
    assert result['gl_source']=='CLIENT' and result['blockers']==['REQUIRES_GL']


@pytest.mark.parametrize('vendors,name,expected',[
    ([], 'Vendor', ['REQUIRES_VENDOR','REQUIRES_GL']),
    ([dict(name='Knox Box',company_name=None,default_gl_account='6435 - General Repairs')],
     'KNOX COMPANY PHOENIX AZ',['REQUIRES_VENDOR','REQUIRES_GL']),
    ([dict(name='Vendor',company_name=None,default_gl_account=None)],'Vendor',['REQUIRES_GL']),
    ([dict(name='Vendor',company_name=None,default_gl_account='6435 - General Repairs')]*2,
     'Vendor',['REQUIRES_VENDOR','REQUIRES_GL']),
])
def test_missing_and_ambiguous(vendors,name,expected):
    assert resolve_gl(directory(vendors),vendor_name=name)['blockers']==expected


def test_client_gl_does_not_resolve_missing_vendor():
    result=resolve_gl(directory([]),vendor_name='Unknown',client_gl='6461: Supplies')
    assert result['blockers']==['REQUIRES_VENDOR'] and result['gl_source']=='CLIENT'


def test_explicit_alias_and_chart_validation():
    d=directory([dict(name='Hardware, ACE',company_name='Sykes ACE Hardware - Miami',default_gl_account='6435 - General Repairs')])
    assert resolve_gl(d,vendor_name='',merchant_raw='SYKES ACE HARDWARE 0MIAMI FL')['blockers']==[]
    assert d.account('6435 - Unrelated') is None
    assert resolve_gl(d,vendor_name='ACE')['vendor_evidence'] is None


def applied(conn):
    service,rid=setup_review(conn,blockers={1:['DEFAULT_GL']})
    service.submit(payload(rid),declared_name='Client')
    process_jobs(conn,[])
    return service,rid


def test_reprocessing_audit_and_pending_preserved(temp_db_conn):
    conn=temp_db_conn
    applied(conn)
    unchanged=conn.execute('SELECT * FROM allocations WHERE transaction_id=2').fetchall()
    # Original explicit GL needs its trusted attribution to be preserved.
    conn.execute("UPDATE allocations SET gl_account='DEFAULT_GL' WHERE id=1")
    result=reprocess_gl(conn,directory(),[],[1])
    assert result[1]['eligibility']=='READY_TO_IMPORT'
    assert conn.execute('SELECT gl_account FROM allocations WHERE id=1').fetchone()==('6435: General Repairs',)
    assert conn.execute('SELECT * FROM allocations WHERE transaction_id=2').fetchall()==unchanged
    assert reprocess_gl(conn,directory(),[],[1])[1]['duplicate']
    assert conn.execute('SELECT count(*) FROM review_gl_resolutions').fetchone()[0]==1
    evidence=json.loads(conn.execute('SELECT evidence_json FROM review_gl_resolutions').fetchone()[0])
    assert evidence['gl_source']=='VENDOR_DIRECTORY' and evidence['source_sha256']=='a'*64
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute("UPDATE review_gl_resolutions SET gl_source='CLIENT'")


def test_explicit_client_is_preserved_in_database(temp_db_conn):
    conn=temp_db_conn
    applied(conn)
    result=reprocess_gl(conn,directory(),[],[1],gl_inputs={1:dict(client_gl='6461: Supplies',client_reference='user-submission-id')})
    assert result[1]['eligibility']=='READY_TO_IMPORT'
    assert conn.execute('SELECT gl_account FROM allocations WHERE id=1').fetchone()==('6461: Supplies',)
    evidence=json.loads(conn.execute('SELECT evidence_json FROM review_gl_resolutions').fetchone()[0])
    assert evidence['discrepancies'][0]['other_source']=='VENDOR_DIRECTORY'


def test_existing_unattributed_gl_is_never_overwritten(temp_db_conn):
    conn=temp_db_conn
    applied(conn)
    before=conn.execute('SELECT gl_account FROM allocations WHERE id=1').fetchone()
    result=reprocess_gl(conn,directory(),[],[1])
    assert 'REQUIRES_GL_SOURCE' in result[1]['blockers']
    assert conn.execute('SELECT gl_account FROM allocations WHERE id=1').fetchone()==before
    corrected=reprocess_gl(conn,directory(),[],[1],gl_inputs={1:dict(client_gl='6461: Supplies',client_reference='explicit-confirmation')})
    assert corrected[1]['eligibility']=='READY_TO_IMPORT'


def test_reconciliation_can_still_match_existing(temp_db_conn):
    conn=temp_db_conn
    applied(conn)
    conn.execute("UPDATE allocations SET gl_account='DEFAULT_GL' WHERE id=1")
    invoices=[dict(invoice_id='existing',vendor_name='Vendor',currency='USD',date='2026-08-01',amount_cents=101)]
    # A resolved GL must still pass through existing-invoice reconciliation.
    result=reprocess_gl(conn,directory(),invoices,[1])
    assert result[1]['eligibility']=='MATCHED_EXISTING'
    assert conn.execute('SELECT count(*) FROM export_items').fetchone()[0]==0


def test_unrelated_blocker_and_pending_guard(temp_db_conn):
    conn=temp_db_conn
    applied(conn)
    conn.execute("UPDATE allocations SET gl_account='DEFAULT_GL' WHERE id=1")
    metadata=conn.execute("SELECT metadata_json FROM exceptions WHERE allocation_id=1 AND status='PENDING'").fetchone()[0]
    value=json.loads(metadata)
    value['blockers'].append('NEW_VENDOR_REQUIRED')
    conn.execute('UPDATE exceptions SET metadata_json=? WHERE allocation_id=1',(json.dumps(value),))
    assert 'NEW_VENDOR_REQUIRED' in reprocess_gl(conn,directory(),[],[1])[1]['blockers']
    with pytest.raises(ValueError,match='already applied'):
        reprocess_gl(conn,directory(),[],[2])


def test_explicit_input_requires_reference(temp_db_conn):
    applied(temp_db_conn)
    with pytest.raises(ValueError,match='evidence reference'):
        reprocess_gl(temp_db_conn,directory(),[],[1],gl_inputs={1:dict(client_gl='6461: Supplies')})
    assert temp_db_conn.execute('SELECT count(*) FROM review_gl_resolutions').fetchone()[0]==0


def test_rule_lookup_is_exact_and_rejects_conflicts():
    rules=[dict(merchant='SYKES ACE HARDWARE 0MIAMI FL',vendor='sykes ace hardware',gl='6435: General Repairs',row=31)]
    assert match_authorized_gl(rules,vendor_name='Hardware, ACE',merchant_raw='SYKES ACE HARDWARE 0MIAMI    FL')['rule_gl']=='6435: General Repairs'
    assert match_authorized_gl(rules,vendor_name='Other',merchant_raw='ACE')=={}
    assert match_authorized_gl([dict(rules[0],merchant=None)],vendor_name='Other',merchant_raw='')=={}
    assert match_authorized_gl([dict(rules[0],merchant=None)],vendor_name='sykes ace hardware',merchant_raw='')['rule_gl']=='6435: General Repairs'
    with pytest.raises(ValueError,match='Conflicting'):
        match_authorized_gl(rules+[dict(rules[0],gl='6461: Supplies')],vendor_name='Hardware, ACE',merchant_raw='SYKES ACE HARDWARE 0MIAMI FL')


def test_invalid_gl_type_cannot_trigger_fallback():
    with pytest.raises(ValueError,match='text'):
        resolve_gl(directory(),vendor_name='Vendor',client_gl=6435)
