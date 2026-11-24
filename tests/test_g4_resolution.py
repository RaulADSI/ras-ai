import json
import hashlib
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

from scripts.review.g4_freeze import freeze
from scripts.review.g4_resolution import submit
from scripts.review.g4_candidates import build
from scripts.review.g4_exclusions import register_complete_statement_scope
from scripts.review.g4_financial_gate import evaluate
from scripts.review.service import ReviewService, digest, encoded
from tests.test_g4_freeze import _g3_manifest, _request_of_29_including_62


def _complete_scope(conn, evidence, *, scope_id='statement-scope', statement_ids=(34,)):
    manifest = json.loads((evidence/'g4_manifest.json').read_text(encoding='utf-8'))
    identities = []
    for transaction_id in statement_ids:
        provenance = conn.execute('SELECT provenance_hash FROM transaction_provenance WHERE transaction_id=?', (transaction_id,)).fetchone()[0]
        identities.append(dict(transaction_id=transaction_id, provenance_hash=provenance))
    return register_complete_statement_scope(conn, dict(
        scope_id=scope_id,
        reconciliation_freeze_sha256=manifest['manifest_sha256'],
        statement_id='AMEX-STATEMENT-FIXTURE',
        statement_manifest_sha256=digest('fixture-statement-manifest'),
        completeness_evidence_sha256=digest('fixture-complete-statement-evidence'),
        transactions=identities,
        evidence_reference='fixture://complete-frozen-statement'), registered_by='Melissa Ramos Barragan')


def test_g4_resolution_persists_intent_queues_only_recalculation(temp_db_conn, tmp_path):
    request_id = _request_of_29_including_62(temp_db_conn)
    g3 = tmp_path/'g3.json'; g3.write_text(json.dumps(_g3_manifest(temp_db_conn, request_id)), encoding='utf-8')
    root = tmp_path/'csv'; root.mkdir()
    evidence = tmp_path/'evidence'
    freeze(tmp_path/'ledger.db', g3, evidence, root, frozen_at='2026-10-14T00:00:00+00:00')
    _complete_scope(temp_db_conn, evidence, statement_ids=(34, 36))
    ReviewService(temp_db_conn).import_catalog([dict(property_id='A', company='RAS', name='A', accounting_code='A', active=True),
                                                dict(property_id='FOREIGN', company='OTHER', name='Foreign', accounting_code='F', active=True)])
    payload = dict(submission_id='g4-1', request_id=request_id, request_version=1, responses=[
        dict(transaction_id=34, decision='ASSIGN_PROPERTY', property_id='A'),
        dict(transaction_id=35, decision='EXCLUDED', notes='Outside verified frozen statement', exclusion=dict(
            rule_id='AMEX_OUTSIDE_FROZEN_STATEMENT', rule_version=1, scope_id='statement-scope',
            evidence_reference='fixture://transaction-35-outside-statement')),
        dict(transaction_id=36, decision='PENDING', notes='Need invoice')])
    result = submit(temp_db_conn, evidence/'g4_manifest.json', payload, operator='Analyst')
    assert result == dict(submission_id='g4-1', decisions=3, reprocess_queued=1, exclusions_evidenced=1, financial_gate='NOT_RUN', ready_to_import_written=False)
    assert submit(temp_db_conn, evidence/'g4_manifest.json', payload, operator='Analyst') == result
    assert temp_db_conn.execute('SELECT decision,provenance_hash,freeze_sha256 FROM g4_resolution_decisions ORDER BY transaction_id').fetchall()[0][0] == 'ASSIGN_PROPERTY'
    assert temp_db_conn.execute('SELECT status FROM g4_reprocess_requests').fetchall() == [('QUEUED',)]
    assert temp_db_conn.execute('SELECT rule_id,rule_version,transaction_id FROM g4_exclusion_evidence').fetchall() == [('AMEX_OUTSIDE_FROZEN_STATEMENT', 1, 35)]
    assert temp_db_conn.execute("SELECT DISTINCT eligibility_state FROM allocations WHERE transaction_id IN (34,35,36)").fetchall() == [('REVIEW_REQUIRED',)]
    with pytest.raises(ValueError, match='reused'):
        submit(temp_db_conn, evidence/'g4_manifest.json', dict(payload, responses=[dict(transaction_id=37, decision='PENDING')]), operator='Analyst')


def test_g4_resolution_rejects_protected_and_foreign_property(temp_db_conn, tmp_path):
    request_id = _request_of_29_including_62(temp_db_conn)
    g3 = tmp_path/'g3.json'; g3.write_text(json.dumps(_g3_manifest(temp_db_conn, request_id)), encoding='utf-8')
    root = tmp_path/'csv'; root.mkdir(); evidence = tmp_path/'evidence'
    freeze(tmp_path/'ledger.db', g3, evidence, root)
    ReviewService(temp_db_conn).import_catalog([dict(property_id='FOREIGN', company='OTHER', name='Foreign', accounting_code='F', active=True)])
    payload = dict(submission_id='bad', request_id=request_id, request_version=1,
                   responses=[dict(transaction_id=34, decision='ASSIGN_PROPERTY', property_id='FOREIGN', amount_cents=100)])
    with pytest.raises(ValueError): submit(temp_db_conn, evidence/'g4_manifest.json', payload, operator='Analyst')
    assert temp_db_conn.execute('SELECT count(*) FROM g4_resolution_decisions').fetchone()[0] == 0


def test_g4_resolution_boundary_split_and_stale_inputs_are_atomic(temp_db_conn, tmp_path):
    request_id = _request_of_29_including_62(temp_db_conn)
    g3 = tmp_path/'g3.json'; g3.write_text(json.dumps(_g3_manifest(temp_db_conn, request_id)), encoding='utf-8')
    root = tmp_path/'csv'; root.mkdir(); (root/'historic.csv').write_text('x\n', encoding='utf-8')
    csv_hash = hashlib.sha256((root/'historic.csv').read_bytes()).hexdigest()
    evidence = tmp_path/'evidence'; freeze(tmp_path/'ledger.db', g3, evidence, root)
    ReviewService(temp_db_conn).import_catalog([dict(property_id=x, company='RAS', name=x, accounting_code=x, active=True) for x in ('A','B')])
    before = {table: temp_db_conn.execute(f'SELECT count(*) FROM {table}').fetchone()[0] for table in
              ('allocations','review_incremental_batch_events','export_batches','export_items','g4_resolution_decisions','g4_reprocess_requests')}
    payload = dict(submission_id='split', request_id=request_id, request_version=1, responses=[dict(transaction_id=34, decision='SPLIT', allocations=[dict(property_id='A', percentage='50.00'),dict(property_id='B', percentage='50.00')])])
    submit(temp_db_conn, evidence/'g4_manifest.json', payload, operator='Analyst')
    fractions = json.loads(temp_db_conn.execute('SELECT allocations_json FROM g4_resolution_decisions').fetchone()[0])
    assert sum(row['amount_cents'] for row in fractions) == 100 and {row['amount_cents'] for row in fractions} == {50}
    after = {table: temp_db_conn.execute(f'SELECT count(*) FROM {table}').fetchone()[0] for table in before}
    assert after == dict(before, g4_resolution_decisions=1, g4_reprocess_requests=1)
    assert hashlib.sha256((root/'historic.csv').read_bytes()).hexdigest() == csv_hash
    stale = dict(submission_id='stale', request_id=request_id, request_version=0, responses=[dict(transaction_id=35, decision='PENDING')])
    with pytest.raises(ValueError, match='stale'): submit(temp_db_conn, evidence/'g4_manifest.json', stale, operator='Analyst')
    tampered = json.loads((evidence/'g4_manifest.json').read_text(encoding='utf-8')); tampered['items'][0]['amount_cents'] = 999
    bad_freeze = tmp_path/'bad.json'; bad_freeze.write_text(json.dumps(tampered), encoding='utf-8')
    with pytest.raises(ValueError, match='freeze'): submit(temp_db_conn, bad_freeze, dict(stale, submission_id='bad', request_version=1), operator='Analyst')
    assert temp_db_conn.execute('SELECT count(*) FROM g4_resolution_decisions').fetchone()[0] == 1


def test_g4_candidate_is_deterministic_and_has_no_financial_effect(temp_db_conn, tmp_path):
    request_id = _request_of_29_including_62(temp_db_conn)
    g3 = tmp_path/'g3.json'; g3.write_text(json.dumps(_g3_manifest(temp_db_conn, request_id)), encoding='utf-8')
    root = tmp_path/'csv'; root.mkdir(); evidence = tmp_path/'evidence'; freeze(tmp_path/'ledger.db', g3, evidence, root)
    ReviewService(temp_db_conn).import_catalog([dict(property_id='A', company='RAS', name='A', accounting_code='A', active=True)])
    submit(temp_db_conn, evidence/'g4_manifest.json', dict(submission_id='candidate', request_id=request_id, request_version=1,
           responses=[dict(transaction_id=34, decision='ASSIGN_PROPERTY', property_id='A')]), operator='Analyst')
    decision_id = temp_db_conn.execute('SELECT decision_id FROM g4_resolution_decisions').fetchone()[0]
    before = {t: temp_db_conn.execute(f'SELECT count(*) FROM {t}').fetchone()[0] for t in ('export_batches','export_items','review_incremental_batch_events')}
    first = build(temp_db_conn, evidence/'g4_manifest.json', decision_id)
    assert first['eligibility'] == 'NOT_EVALUATED' and not first['duplicate']
    assert build(temp_db_conn, evidence/'g4_manifest.json', decision_id)['duplicate']
    assert {t: temp_db_conn.execute(f'SELECT count(*) FROM {t}').fetchone()[0] for t in before} == before
    assert temp_db_conn.execute("SELECT eligibility_state FROM allocations WHERE transaction_id=34").fetchone()[0] == 'REVIEW_REQUIRED'
    gate = evaluate(temp_db_conn, first['candidate_id'])
    assert gate['outcome'] in ('READY_TO_IMPORT', 'REVIEW_REQUIRED') and not gate['duplicate']
    assert evaluate(temp_db_conn, first['candidate_id'])['duplicate']
    assert {t: temp_db_conn.execute(f'SELECT count(*) FROM {t}').fetchone()[0] for t in before} == before

@pytest.mark.parametrize(('mutation','code'), [
    ("UPDATE transactions SET amount_cents=101 WHERE id=34", 'AMOUNT_CHANGED_AFTER_FREEZE'),
    ("UPDATE transactions SET currency='COP' WHERE id=34", 'CURRENCY_CHANGED_AFTER_FREEZE'),
    ("UPDATE transactions SET original_date='2026-11-01' WHERE id=34", 'DATE_CHANGED_AFTER_FREEZE'),
    ("UPDATE allocations SET vendor_name='Changed' WHERE transaction_id=34", 'VENDOR_CHANGED_AFTER_FREEZE'),
    ("UPDATE allocations SET gl_account='9999' WHERE transaction_id=34", 'GL_CHANGED_AFTER_FREEZE'),
])
def test_gate_fails_closed_for_individual_protected_changes(temp_db_conn, tmp_path, mutation, code):
    request_id = _request_of_29_including_62(temp_db_conn)
    g3=tmp_path/'g3.json'; g3.write_text(json.dumps(_g3_manifest(temp_db_conn,request_id)),encoding='utf-8')
    root=tmp_path/'csv'; root.mkdir(); evidence=tmp_path/'evidence'; freeze(tmp_path/'ledger.db',g3,evidence,root)
    ReviewService(temp_db_conn).import_catalog([dict(property_id='A',company='RAS',name='A',accounting_code='A',active=True)])
    submit(temp_db_conn,evidence/'g4_manifest.json',dict(submission_id='s',request_id=request_id,request_version=1,responses=[dict(transaction_id=34,decision='ASSIGN_PROPERTY',property_id='A')]),operator='Analyst')
    decision=temp_db_conn.execute('SELECT decision_id FROM g4_resolution_decisions').fetchone()[0]; candidate=build(temp_db_conn,evidence/'g4_manifest.json',decision)
    before=temp_db_conn.execute('SELECT eligibility_state FROM allocations WHERE transaction_id=34').fetchone()[0]
    temp_db_conn.execute(mutation)
    result=evaluate(temp_db_conn,candidate['candidate_id'])
    assert result['outcome']=='REVIEW_REQUIRED' and code in result['reason_codes']
    assert temp_db_conn.execute('SELECT eligibility_state FROM allocations WHERE transaction_id=34').fetchone()[0]==before

@pytest.mark.parametrize(('change','code'), [('property','PROPERTY_OR_COMPANY_INVALID'),('match','EXISTING_INVOICE_MATCH')])
def test_gate_rejects_property_blocker_and_existing_match_without_operational_mutation(temp_db_conn,tmp_path,change,code):
    request_id=_request_of_29_including_62(temp_db_conn); g3=tmp_path/'g3.json'; g3.write_text(json.dumps(_g3_manifest(temp_db_conn,request_id)),encoding='utf-8')
    root=tmp_path/'csv'; root.mkdir(); evidence=tmp_path/'evidence'; freeze(tmp_path/'ledger.db',g3,evidence,root)
    service=ReviewService(temp_db_conn); service.import_catalog([dict(property_id='A',company='RAS',name='A',accounting_code='A',active=True)])
    submit(temp_db_conn,evidence/'g4_manifest.json',dict(submission_id='s',request_id=request_id,request_version=1,responses=[dict(transaction_id=34,decision='ASSIGN_PROPERTY',property_id='A')]),operator='Analyst')
    decision=temp_db_conn.execute('SELECT decision_id FROM g4_resolution_decisions').fetchone()[0]; candidate=build(temp_db_conn,evidence/'g4_manifest.json',decision)
    allocation=temp_db_conn.execute('SELECT id FROM allocations WHERE transaction_id=34').fetchone()[0]
    if change=='property': temp_db_conn.execute("UPDATE review_properties SET active=0 WHERE property_id='A'")
    else: temp_db_conn.execute("INSERT INTO invoice_matches(allocation_id,appfolio_invoice_id,match_details_json) VALUES (?, 'existing', '{}')",(allocation,))
    result=evaluate(temp_db_conn,candidate['candidate_id']); assert result['outcome']=='REVIEW_REQUIRED' and code in result['reason_codes']
    assert temp_db_conn.execute('SELECT eligibility_state FROM allocations WHERE id=?',(allocation,)).fetchone()[0]=='REVIEW_REQUIRED'

def test_gate_rejects_company_changed_after_candidate(temp_db_conn,tmp_path):
    request_id=_request_of_29_including_62(temp_db_conn); g3=tmp_path/'g3.json'; g3.write_text(json.dumps(_g3_manifest(temp_db_conn,request_id)),encoding='utf-8')
    root=tmp_path/'csv'; root.mkdir(); evidence=tmp_path/'evidence'; freeze(tmp_path/'ledger.db',g3,evidence,root)
    ReviewService(temp_db_conn).import_catalog([dict(property_id='A',company='RAS',name='A',accounting_code='A',active=True)])
    submit(temp_db_conn,evidence/'g4_manifest.json',dict(submission_id='s',request_id=request_id,request_version=1,responses=[dict(transaction_id=34,decision='ASSIGN_PROPERTY',property_id='A')]),operator='Analyst')
    decision=temp_db_conn.execute('SELECT decision_id FROM g4_resolution_decisions').fetchone()[0]; candidate=build(temp_db_conn,evidence/'g4_manifest.json',decision)
    temp_db_conn.execute("UPDATE review_requests SET company='OTHER' WHERE request_id=?",(request_id,))
    result=evaluate(temp_db_conn,candidate['candidate_id']); assert result['outcome']=='REVIEW_REQUIRED' and 'COMPANY_CHANGED_AFTER_FREEZE' in result['reason_codes']

def test_gate_rejects_new_historical_exception(temp_db_conn,tmp_path):
    request_id=_request_of_29_including_62(temp_db_conn); g3=tmp_path/'g3.json'; g3.write_text(json.dumps(_g3_manifest(temp_db_conn,request_id)),encoding='utf-8')
    root=tmp_path/'csv'; root.mkdir(); evidence=tmp_path/'evidence'; freeze(tmp_path/'ledger.db',g3,evidence,root)
    ReviewService(temp_db_conn).import_catalog([dict(property_id='A',company='RAS',name='A',accounting_code='A',active=True)])
    submit(temp_db_conn,evidence/'g4_manifest.json',dict(submission_id='s',request_id=request_id,request_version=1,responses=[dict(transaction_id=34,decision='ASSIGN_PROPERTY',property_id='A')]),operator='Analyst')
    decision=temp_db_conn.execute('SELECT decision_id FROM g4_resolution_decisions').fetchone()[0]; candidate=build(temp_db_conn,evidence/'g4_manifest.json',decision)
    aid=temp_db_conn.execute('SELECT id FROM allocations WHERE transaction_id=34').fetchone()[0]
    temp_db_conn.execute("INSERT INTO exceptions(exception_id,allocation_id,status,reason,metadata_json) VALUES ('historic',?,'PENDING','REQUIRES_VENDOR','{}')",(aid,))
    result=evaluate(temp_db_conn,candidate['candidate_id']); assert result['outcome']=='REVIEW_REQUIRED' and 'HISTORICAL_EXCEPTION_OR_BLOCKER' in result['reason_codes']

def test_isolated_gate_fixture_has_ready_and_review_without_export_effects(temp_db_conn,tmp_path):
    request_id=_request_of_29_including_62(temp_db_conn); g3=tmp_path/'g3.json'; g3.write_text(json.dumps(_g3_manifest(temp_db_conn,request_id)),encoding='utf-8')
    root=tmp_path/'csv'; root.mkdir(); evidence=tmp_path/'evidence'; freeze(tmp_path/'ledger.db',g3,evidence,root)
    ReviewService(temp_db_conn).import_catalog([dict(property_id='A',company='RAS',name='A',accounting_code='A',active=True)])
    responses=[dict(transaction_id=34,decision='ASSIGN_PROPERTY',property_id='A'),dict(transaction_id=35,decision='ASSIGN_PROPERTY',property_id='A')]
    submit(temp_db_conn,evidence/'g4_manifest.json',dict(submission_id='mixed',request_id=request_id,request_version=1,responses=responses),operator='Analyst')
    decisions=[r[0] for r in temp_db_conn.execute('SELECT decision_id FROM g4_resolution_decisions ORDER BY transaction_id')]
    candidates=[build(temp_db_conn,evidence/'g4_manifest.json',d)['candidate_id'] for d in decisions]
    # Introduce only a controlled historical exception for the review case.
    aid=temp_db_conn.execute('SELECT id FROM allocations WHERE transaction_id=35').fetchone()[0]
    temp_db_conn.execute("INSERT INTO exceptions(exception_id,allocation_id,status,reason,metadata_json) VALUES ('fixture-exception',?,'PENDING','REQUIRES_VENDOR','{}')",(aid,))
    outcomes=[evaluate(temp_db_conn,c)['outcome'] for c in candidates]
    assert outcomes==['READY_TO_IMPORT','REVIEW_REQUIRED']
    assert temp_db_conn.execute('SELECT count(*) FROM export_batches').fetchone()[0]==0
    assert temp_db_conn.execute('SELECT count(*) FROM export_items').fetchone()[0]==0
    assert not list(root.glob('*.csv'))


def test_mixed_fixture_keeps_excluded_outside_gate_with_immutable_rule_evidence(temp_db_conn, tmp_path):
    request_id=_request_of_29_including_62(temp_db_conn); g3=tmp_path/'g3.json'; g3.write_text(json.dumps(_g3_manifest(temp_db_conn,request_id)),encoding='utf-8')
    root=tmp_path/'csv'; root.mkdir(); evidence=tmp_path/'evidence'; freeze(tmp_path/'ledger.db',g3,evidence,root)
    _complete_scope(temp_db_conn, evidence, statement_ids=(34, 35), scope_id='mixed-statement-scope')
    ReviewService(temp_db_conn).import_catalog([dict(property_id='A',company='RAS',name='A',accounting_code='A',active=True)])
    submit(temp_db_conn,evidence/'g4_manifest.json',dict(submission_id='mixed-three',request_id=request_id,request_version=1,responses=[
        dict(transaction_id=34,decision='ASSIGN_PROPERTY',property_id='A'),
        dict(transaction_id=35,decision='ASSIGN_PROPERTY',property_id='A'),
        dict(transaction_id=36,decision='EXCLUDED',notes='Verified outside statement scope',exclusion=dict(
            rule_id='AMEX_OUTSIDE_FROZEN_STATEMENT',rule_version=1,scope_id='mixed-statement-scope',
            evidence_reference='fixture://transaction-36-outside-statement'))]),operator='Melissa Ramos Barragan')
    allocation_columns=[row[1] for row in temp_db_conn.execute('PRAGMA table_info(allocations)')]
    allocations_before=temp_db_conn.execute('SELECT * FROM allocations ORDER BY id').fetchall()
    decisions=dict(temp_db_conn.execute('SELECT transaction_id,decision_id FROM g4_resolution_decisions'))
    candidates=[build(temp_db_conn,evidence/'g4_manifest.json',decisions[tx])['candidate_id'] for tx in (34,35)]
    aid=temp_db_conn.execute('SELECT id FROM allocations WHERE transaction_id=35').fetchone()[0]
    temp_db_conn.execute("INSERT INTO exceptions(exception_id,allocation_id,status,reason,metadata_json) VALUES ('fixture-mixed-exception',?,'PENDING','REQUIRES_VENDOR','{}')",(aid,))
    assert [evaluate(temp_db_conn,c)['outcome'] for c in candidates] == ['READY_TO_IMPORT','REVIEW_REQUIRED']
    assert temp_db_conn.execute('SELECT count(*) FROM g4_allocation_candidates WHERE transaction_id=36').fetchone()[0] == 0
    assert temp_db_conn.execute('SELECT count(*) FROM g4_financial_gate_results').fetchone()[0] == 2
    row=temp_db_conn.execute('SELECT rule_id,rule_version,transaction_id,evidence_hash FROM g4_exclusion_evidence').fetchone()
    assert row[:3] == ('AMEX_OUTSIDE_FROZEN_STATEMENT',1,36) and len(row[3]) == 64
    assert temp_db_conn.execute('SELECT count(*) FROM export_batches').fetchone()[0] == 0
    assert temp_db_conn.execute('SELECT count(*) FROM export_items').fetchone()[0] == 0
    assert allocation_columns and temp_db_conn.execute('SELECT * FROM allocations ORDER BY id').fetchall() == allocations_before
    assert not list(root.glob('*.csv'))


@pytest.mark.parametrize('exclusion', [
    dict(rule_id='UNAPPROVED',rule_version=1,scope_id='missing',evidence_reference='fixture://bad'),
    dict(rule_id='AMEX_OUTSIDE_FROZEN_STATEMENT',rule_version=1,scope_id='missing',evidence_reference='fixture://bad'),
])
def test_exclusion_fails_closed_without_approved_complete_scope(temp_db_conn,tmp_path,exclusion):
    request_id=_request_of_29_including_62(temp_db_conn); g3=tmp_path/'g3.json'; g3.write_text(json.dumps(_g3_manifest(temp_db_conn,request_id)),encoding='utf-8')
    root=tmp_path/'csv'; root.mkdir(); evidence=tmp_path/'evidence'; freeze(tmp_path/'ledger.db',g3,evidence,root)
    payload=dict(submission_id='bad-exclusion',request_id=request_id,request_version=1,responses=[dict(transaction_id=34,decision='EXCLUDED',notes='Unsupported',exclusion=exclusion)])
    with pytest.raises(ValueError): submit(temp_db_conn,evidence/'g4_manifest.json',payload,operator='Analyst')
    assert temp_db_conn.execute('SELECT count(*) FROM g4_resolution_decisions').fetchone()[0] == 0
    assert temp_db_conn.execute('SELECT count(*) FROM g4_exclusion_evidence').fetchone()[0] == 0


def test_exclusion_rejects_transaction_that_belongs_to_frozen_statement(temp_db_conn,tmp_path):
    request_id=_request_of_29_including_62(temp_db_conn); g3=tmp_path/'g3.json'; g3.write_text(json.dumps(_g3_manifest(temp_db_conn,request_id)),encoding='utf-8')
    root=tmp_path/'csv'; root.mkdir(); evidence=tmp_path/'evidence'; freeze(tmp_path/'ledger.db',g3,evidence,root)
    _complete_scope(temp_db_conn,evidence,statement_ids=(34,),scope_id='contains-34')
    payload=dict(submission_id='inside',request_id=request_id,request_version=1,responses=[dict(transaction_id=34,decision='EXCLUDED',notes='Wrong exclusion',exclusion=dict(rule_id='AMEX_OUTSIDE_FROZEN_STATEMENT',rule_version=1,scope_id='contains-34',evidence_reference='fixture://bad'))])
    with pytest.raises(ValueError,match='belongs'):
        submit(temp_db_conn,evidence/'g4_manifest.json',payload,operator='Analyst')
    assert temp_db_conn.execute('SELECT count(*) FROM g4_resolution_decisions').fetchone()[0] == 0


def test_approved_exclusion_rule_is_immutable_and_matches_its_approval_artifact(temp_db_conn):
    artifact_path=Path(__file__).parents[1]/'audit/amex_e2e_20260923/g4/exclusion_rules/AMEX_OUTSIDE_FROZEN_STATEMENT_v1.approval.json'
    artifact=json.loads(artifact_path.read_text(encoding='utf-8'))
    row=temp_db_conn.execute('''SELECT status,approval_authority,approved_by,approved_at_utc,
                                       approval_evidence_sha256,content_json,content_hash
                                FROM g4_exclusion_rules WHERE rule_id=? AND rule_version=1''',
                             ('AMEX_OUTSIDE_FROZEN_STATEMENT',)).fetchone()
    assert row[:4] == ('ACTIVE','Accounting Rentify','Melissa Ramos Barragan','2026-10-16T21:08:10Z')
    assert row[4] == hashlib.sha256(artifact_path.read_bytes()).hexdigest()
    assert json.loads(row[5]) == artifact['rule_content']
    assert row[6] == digest(encoded(artifact['rule_content']))
    with pytest.raises(Exception):
        temp_db_conn.execute("UPDATE g4_exclusion_rules SET status='RETIRED' WHERE rule_id='AMEX_OUTSIDE_FROZEN_STATEMENT'")

def test_candidate_rejects_wrong_freeze_and_gate_concurrent_replay_is_singleton(tmp_path):
    from scripts.persistence.migrate import migrate
    from scripts.persistence.ledger import connect
    db=tmp_path/'ledger.db'; migrate(db); conn=connect(db)
    try:
        request_id=_request_of_29_including_62(conn); g3=tmp_path/'g3.json'; g3.write_text(json.dumps(_g3_manifest(conn,request_id)),encoding='utf-8')
        root=tmp_path/'csv'; root.mkdir(); evidence=tmp_path/'evidence'; freeze(db,g3,evidence,root)
        ReviewService(conn).import_catalog([dict(property_id='A',company='RAS',name='A',accounting_code='A',active=True)])
        submit(conn,evidence/'g4_manifest.json',dict(submission_id='s',request_id=request_id,request_version=1,responses=[dict(transaction_id=34,decision='ASSIGN_PROPERTY',property_id='A')]),operator='Analyst')
        decision=conn.execute('SELECT decision_id FROM g4_resolution_decisions').fetchone()[0]; candidate=build(conn,evidence/'g4_manifest.json',decision)
        bad=json.loads((evidence/'g4_manifest.json').read_text()); bad['request_id']='wrong'; (tmp_path/'wrong.json').write_text(json.dumps(bad),encoding='utf-8')
        with pytest.raises(ValueError): build(conn,tmp_path/'wrong.json',decision)
    finally: conn.close()
    def run():
        c=connect(db)
        try: return evaluate(c,candidate['candidate_id'])
        finally: c.close()
    with ThreadPoolExecutor(max_workers=2) as pool: results=list(pool.map(lambda _:run(),range(2)))
    c=connect(db)
    try:
        assert c.execute('SELECT count(*) FROM g4_financial_gate_results').fetchone()[0]==1
        assert sorted(r['duplicate'] for r in results)==[False,True]
    finally: c.close()
