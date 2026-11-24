import base64
import io
import json
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.parse import urlencode

import pytest

from scripts.persistence.ledger import Ledger, connect
from scripts.persistence.migrate import migrate
from scripts.review.delivery import deliver
from scripts.review.security import ReviewAccess
from scripts.review.service import ReviewService, distribute
from scripts.review.web import create_app
from scripts.review.worker import process_jobs, publish_incremental


SECRET = 'test-only-' + 'a' * 48
EXPIRY = '2099-01-01T00:00:00+00:00'


def setup_review(conn, count=2, blockers=None):
    ledger = Ledger(conn)
    ledger.register_transactions([dict(bank_id='AMEX', account_ref='AMEX', bank_reference=f'R{i}', amount_str='1.01',
                                       currency='USD', original_date='2026-08-01', file_hash='a'*64, sheet_name='CSV', row_number=i+1)
                                  for i in range(count)])
    service = ReviewService(conn)
    service.import_catalog([dict(property_id=pid, company=company, name=f'Property {pid}', accounting_code=pid, active=True)
                            for pid, company in [('A','RAS'),('B','RAS'),('FOREIGN','OTHER')]])
    items = []
    for tx, in conn.execute('SELECT id FROM transactions ORDER BY id'):
        items.append(dict(transaction_id=tx, review_type='UNRESOLVED_PROPERTY', context=dict(company='RAS', merchant_original='Original merchant',
            classification=dict(property_code='', vendor_name='Vendor', gl_account='6400', cash_account='1100', description='Original merchant', confidence=100),
            blockers=(blockers or {}).get(tx, []))))
    rid = service.create(creation_key='run-1', company='RAS', currency='USD', recipient='client@example.test', expires_at=EXPIRY, items=items)
    return service, rid


def payload(rid, responses=None, version=1, sid='submission-1'):
    return dict(submission_id=sid, review_request_id=rid, request_version=version,
                responses=responses or [dict(transaction_id=1, decision='ASSIGN_PROPERTY', property_id='A')])


def drive_fixture(conn):
    service, rid = setup_review(conn)
    items = [dict(transaction_id=tx, item_id=iid, historical_provenance=ph,
                  source_row=row, amount_cents=101, company='RAS')
             for tx, iid, ph, row in conn.execute('''SELECT i.transaction_id,i.item_id,p.provenance_hash,p.row_number
                 FROM review_items i JOIN transaction_provenance p ON p.transaction_id=i.transaction_id
                 WHERE i.request_id=? ORDER BY i.transaction_id''', (rid,))]
    receipt = dict(schema_version=1, submission_id='drive-receipt-1', received_at='2026-09-24T02:21:57Z',
                   payload=dict(report_type='property_assignment_response', responses=[
                       dict(provenance_hash=i['historical_provenance'], source_row=i['source_row'],
                            amount_cents=101, property='A' if n == 0 else '', notes='')
                       for n, i in enumerate(items)]))
    return service, dict(request_id=rid, items=items), receipt


def incremental_drive_fixture(conn):
    from scripts.review.drive_receipt import INCREMENTAL_REPORT_TYPE, incremental_receipt_hmac
    service, manifest, receipt = drive_fixture(conn)
    manifest = dict(manifest, incremental_manifest_sha256='4be91eb70dbe159d360b3dbf36df99296090f3074b381f8b1d415a4c3aa86407')
    secret = 'incremental-receipt-test-secret-32-bytes'
    responses = receipt['payload']['responses']
    receipt['payload'] = dict(report_type=INCREMENTAL_REPORT_TYPE,
                              authorization=dict(envelope_version=1, request_id=manifest['request_id'],
                                                 manifest_sha256=manifest['incremental_manifest_sha256'], hmac_sha256=''),
                              responses=responses)
    sign_incremental_receipt(receipt, secret)
    return service, manifest, receipt, secret


def sign_incremental_receipt(receipt, secret):
    from scripts.review.drive_receipt import incremental_receipt_hmac
    authorization = receipt['payload']['authorization']
    authorization['hmac_sha256'] = incremental_receipt_hmac(receipt, authorization, secret)


def g3_effect_counts(conn):
    tables = ('review_submissions', 'client_decisions', 'review_jobs',
              'review_decision_allocations', 'review_incremental_batch_events',
              'export_batches', 'review_requests', 'review_items',
              'review_deliveries', 'audit_events', 'allocations', 'export_items')
    return {table: conn.execute(f'SELECT count(*) FROM {table}').fetchone()[0] for table in tables}


def test_drive_receipt_partial_and_replay(temp_db_conn):
    from scripts.review.drive_receipt import prepare_receipt
    service, manifest, receipt = drive_fixture(temp_db_conn)
    result = service.submit(prepare_receipt(service, receipt, manifest), declared_name=None,
                            access_method='apps_script_drive_receipt')
    assert (result['accepted'], result['pending']) == (1, 1)
    assert result['status'] == 'PARTIALLY_SUBMITTED'
    assert service.submit(prepare_receipt(service, receipt, manifest), declared_name=None,
                          access_method='apps_script_drive_receipt') == result
    assert temp_db_conn.execute('SELECT count(*) FROM client_decisions').fetchone()[0] == 2
    identity = json.loads(temp_db_conn.execute('SELECT submitted_by_json FROM client_decisions LIMIT 1').fetchone()[0])
    assert identity['declared_name'] is None
    assert identity['access_method'] == 'apps_script_drive_receipt'
    assert identity['personally_verified'] is False


def test_incremental_receipt_requires_bridge_contract_and_server_signature(temp_db_conn):
    from scripts.review.drive_receipt import prepare_receipt
    service, manifest, receipt, secret = incremental_drive_fixture(temp_db_conn)
    prepared = prepare_receipt(service, receipt, manifest, incremental_hmac_secret=secret)
    assert prepared['review_request_id'] == manifest['request_id']
    assert prepared['responses'][0]['decision'] == 'ASSIGN_PROPERTY'

    receipt['payload']['responses'][0]['notes'] = 'tampered after bridge'
    with pytest.raises(ValueError, match='authorization'):
        prepare_receipt(service, receipt, manifest, incremental_hmac_secret=secret)
    with pytest.raises(ValueError, match='authorization'):
        prepare_receipt(service, receipt, manifest, incremental_hmac_secret=None)
    assert temp_db_conn.execute('SELECT count(*) FROM client_decisions').fetchone()[0] == 0


def test_incremental_manifest_rejects_legacy_or_fabricated_receipt_contract(temp_db_conn):
    from scripts.review.drive_receipt import prepare_receipt
    service, manifest, receipt, secret = incremental_drive_fixture(temp_db_conn)
    receipt['payload']['report_type'] = 'property_assignment_response'
    with pytest.raises(ValueError):
        prepare_receipt(service, receipt, manifest, incremental_hmac_secret=secret)

    service, manifest, receipt, secret = incremental_drive_fixture(temp_db_conn)
    receipt['payload']['authorization']['hmac_sha256'] = '0' * 64
    with pytest.raises(ValueError, match='authorization'):
        prepare_receipt(service, receipt, manifest, incremental_hmac_secret=secret)
    assert temp_db_conn.execute('SELECT count(*) FROM client_decisions').fetchone()[0] == 0


def test_incremental_hmac_vector_uses_the_same_unicode_utf8_bytes_as_apps_script():
    from scripts.review.drive_receipt import incremental_canonical_envelope, incremental_receipt_hmac
    vector = json.loads((Path(__file__).parent / 'fixtures' / 'incremental_receipt_hmac_vector.json').read_text(encoding='utf-8'))
    receipt, authorization = vector['receipt'], vector['receipt']['payload']['authorization']
    envelope = incremental_canonical_envelope(receipt, authorization)
    assert base64.b64encode(envelope.encode('utf-8')).decode('ascii') == vector['canonical_utf8_base64']
    assert incremental_receipt_hmac(receipt, authorization, vector['secret']) == authorization['hmac_sha256']


def test_incremental_receipt_replay_is_idempotent_and_envelope_metadata_is_authenticated(temp_db_conn):
    from scripts.review.drive_receipt import prepare_receipt
    service, manifest, receipt, secret = incremental_drive_fixture(temp_db_conn)
    first = service.submit(prepare_receipt(service, receipt, manifest, incremental_hmac_secret=secret), declared_name=None,
                           access_method='apps_script_drive_receipt')
    second = service.submit(prepare_receipt(service, receipt, manifest, incremental_hmac_secret=secret), declared_name=None,
                            access_method='apps_script_drive_receipt')
    assert second == first
    assert temp_db_conn.execute('SELECT count(*) FROM review_submissions').fetchone()[0] == 1

    cloned = json.loads(json.dumps(receipt))
    cloned['submission_id'] = 'cloned-submission-id'
    with pytest.raises(ValueError, match='authorization'):
        prepare_receipt(service, cloned, manifest, incremental_hmac_secret=secret)
    cloned = json.loads(json.dumps(receipt))
    cloned['received_at'] = '2026-10-09T12:34:56Z'
    with pytest.raises(ValueError, match='authorization'):
        prepare_receipt(service, cloned, manifest, incremental_hmac_secret=secret)
    assert temp_db_conn.execute('SELECT count(*) FROM review_submissions').fetchone()[0] == 1


def test_operational_drive_consumer_requires_secret_only_for_incremental_receipts(temp_db_conn):
    from scripts.review.drive_intake import INCREMENTAL_SECRET_ENV, consume_drive_receipt
    service, manifest, receipt, secret = incremental_drive_fixture(temp_db_conn)
    with pytest.raises(ValueError, match='authorization'):
        consume_drive_receipt(service, receipt, manifest, environ={})
    assert temp_db_conn.execute('SELECT count(*) FROM review_submissions').fetchone()[0] == 0
    receipt['payload']['responses'][0]['property'] = ''
    sign_incremental_receipt(receipt, secret)
    first = consume_drive_receipt(service, receipt, manifest, environ={INCREMENTAL_SECRET_ENV: secret})
    assert consume_drive_receipt(service, receipt, manifest, environ={INCREMENTAL_SECRET_ENV: secret}) == first
    assert temp_db_conn.execute('SELECT count(*) FROM review_submissions').fetchone()[0] == 1
    assert temp_db_conn.execute('SELECT count(*) FROM review_jobs').fetchone()[0] == 0


@pytest.mark.parametrize(('property_value', 'notes'), [('A', ''), ('A', 'assignment comment')])
def test_incremental_g3_guard_rejects_property_hints_without_mutating(temp_db_conn, property_value, notes):
    from scripts.review.drive_intake import INCREMENTAL_SECRET_ENV, consume_drive_receipt
    service, manifest, receipt, secret = incremental_drive_fixture(temp_db_conn)
    receipt['payload']['responses'][0].update(property=property_value, notes=notes)
    sign_incremental_receipt(receipt, secret)
    before = g3_effect_counts(temp_db_conn)
    with pytest.raises(ValueError, match='only Pending'):
        consume_drive_receipt(service, receipt, manifest, environ={INCREMENTAL_SECRET_ENV: secret})
    assert g3_effect_counts(temp_db_conn) == before


def test_incremental_g3_guard_rejects_before_review_service_submit(temp_db_conn):
    from scripts.review.drive_intake import INCREMENTAL_SECRET_ENV, consume_drive_receipt
    service, manifest, receipt, secret = incremental_drive_fixture(temp_db_conn)
    before = g3_effect_counts(temp_db_conn)

    def submit_must_not_run(*args, **kwargs):
        raise AssertionError('ReviewService.submit must not run for a rejected G3 receipt')

    service.submit = submit_must_not_run
    with pytest.raises(ValueError, match='only Pending'):
        consume_drive_receipt(service, receipt, manifest, environ={INCREMENTAL_SECRET_ENV: secret})
    assert g3_effect_counts(temp_db_conn) == before


def test_incremental_g3_guard_rejects_mixed_or_empty_receipts_without_mutating(temp_db_conn):
    from scripts.review.drive_intake import INCREMENTAL_SECRET_ENV, consume_drive_receipt
    service, manifest, receipt, secret = incremental_drive_fixture(temp_db_conn)
    # The fixture deliberately mixes the first actionable assignment with a
    # second Pending response; the complete receipt must fail closed.
    before = g3_effect_counts(temp_db_conn)
    with pytest.raises(ValueError, match='only Pending'):
        consume_drive_receipt(service, receipt, manifest, environ={INCREMENTAL_SECRET_ENV: secret})
    assert g3_effect_counts(temp_db_conn) == before

    receipt['payload']['responses'] = []
    sign_incremental_receipt(receipt, secret)
    with pytest.raises(ValueError, match='all frozen form rows'):
        consume_drive_receipt(service, receipt, manifest, environ={INCREMENTAL_SECRET_ENV: secret})
    assert g3_effect_counts(temp_db_conn) == before


def test_incremental_g3_guard_requires_authenticated_incremental_contract(temp_db_conn):
    from scripts.review.drive_intake import INCREMENTAL_SECRET_ENV, consume_drive_receipt
    service, manifest, receipt, secret = incremental_drive_fixture(temp_db_conn)
    before = g3_effect_counts(temp_db_conn)

    downgraded = dict(manifest)
    downgraded.pop('incremental_manifest_sha256')
    with pytest.raises(ValueError):
        consume_drive_receipt(service, receipt, downgraded, environ={INCREMENTAL_SECRET_ENV: secret})
    assert g3_effect_counts(temp_db_conn) == before

    fabricated = json.loads(json.dumps(receipt))
    fabricated['payload'] = dict(report_type='property_assignment_response',
                                 responses=fabricated['payload']['responses'])
    with pytest.raises(ValueError):
        consume_drive_receipt(service, fabricated, manifest,
                              environ={INCREMENTAL_SECRET_ENV: secret})
    assert g3_effect_counts(temp_db_conn) == before


def test_incremental_g3_guard_accepts_blank_property_and_note_and_replays_without_jobs(temp_db_conn):
    from scripts.review.drive_intake import INCREMENTAL_SECRET_ENV, consume_drive_receipt
    service, manifest, receipt, secret = incremental_drive_fixture(temp_db_conn)
    for response in receipt['payload']['responses']:
        response.update(property='', notes='')
    sign_incremental_receipt(receipt, secret)
    first = consume_drive_receipt(service, receipt, manifest, environ={INCREMENTAL_SECRET_ENV: secret})
    assert (first['accepted'], first['pending']) == (0, 2)
    after_first = g3_effect_counts(temp_db_conn)
    assert after_first['review_submissions'] == 1
    assert after_first['client_decisions'] == 2
    assert after_first['review_jobs'] == 0
    assert after_first['review_decision_allocations'] == 0
    assert after_first['review_incremental_batch_events'] == 0
    assert after_first['export_batches'] == 0
    assert consume_drive_receipt(service, receipt, manifest, environ={INCREMENTAL_SECRET_ENV: secret}) == first
    assert g3_effect_counts(temp_db_conn) == after_first


def test_operational_drive_consumer_preserves_historical_receipts_without_hmac_env(temp_db_conn):
    from scripts.review.drive_intake import consume_drive_receipt
    service, manifest, receipt = drive_fixture(temp_db_conn)
    assert consume_drive_receipt(service, receipt, manifest, environ={})['accepted'] == 1


def test_operational_drive_consumer_uses_windows_credential_reader_by_default(temp_db_conn):
    from scripts.review.drive_intake import consume_drive_receipt
    service, manifest, receipt, secret = incremental_drive_fixture(temp_db_conn)
    receipt['payload']['responses'][0]['property'] = ''
    sign_incremental_receipt(receipt, secret)
    assert consume_drive_receipt(service, receipt, manifest, credential_reader=lambda: secret)['accepted'] == 0


def test_operational_drive_consumer_fails_closed_when_windows_credential_is_unavailable(temp_db_conn):
    from scripts.review.drive_intake import consume_drive_receipt
    from scripts.review.windows_credentials import CredentialUnavailable
    service, manifest, receipt, _ = incremental_drive_fixture(temp_db_conn)
    with pytest.raises(ValueError, match='authorization is unavailable'):
        consume_drive_receipt(service, receipt, manifest,
                              credential_reader=lambda: (_ for _ in ()).throw(CredentialUnavailable()))


def test_windows_credential_status_never_returns_the_secret():
    from scripts.review.windows_credentials import credential_status
    secret = 'incremental-receipt-test-secret-32-bytes'
    status = credential_status(reader=lambda **_: secret)
    assert status == dict(target='Rentify.IncrementalReceiptHmac.v1', available=True,
                          source='windows_credential_manager')
    assert secret not in repr(status)


@pytest.mark.parametrize('note', ['Sharar and WV', 'Corporate RR ', '50% A / 50% B', 'Unsure'])
def test_drive_notes_never_silently_become_full_assignment(temp_db_conn, note):
    from scripts.review.drive_receipt import prepare_receipt
    service, manifest, receipt = drive_fixture(temp_db_conn)
    receipt['payload']['responses'][0]['notes'] = note
    prepared = prepare_receipt(service, receipt, manifest)
    assert prepared['responses'][0] == dict(transaction_id=1, decision='PENDING', notes=note)
    result = service.submit(prepared, declared_name=None, access_method='apps_script_drive_receipt')
    assert result['accepted'] == 0 and result['pending'] == 2
    assert temp_db_conn.execute('SELECT count(*) FROM review_jobs').fetchone()[0] == 0


@pytest.mark.parametrize('change', ['amount', 'row', 'duplicate', 'unknown', 'foreign', 'protected', 'missing', 'manifest'])
def test_drive_receipt_rejects_tampering(temp_db_conn, change):
    from scripts.review.drive_receipt import prepare_receipt
    service, manifest, receipt = drive_fixture(temp_db_conn)
    rows = receipt['payload']['responses']
    if change == 'amount': rows[0]['amount_cents'] = 102
    if change == 'row': rows[0]['source_row'] = 999
    if change == 'duplicate': rows[1] = dict(rows[0])
    if change == 'unknown': rows[0]['provenance_hash'] = 'unknown'
    if change == 'foreign': rows[0]['property'] = 'FOREIGN'
    if change == 'protected': rows[0]['company'] = 'OTHER'
    if change == 'missing': rows.pop()
    if change == 'manifest': manifest['items'][0]['transaction_id'] = 999
    with pytest.raises(ValueError): prepare_receipt(service, receipt, manifest)
    assert temp_db_conn.execute('SELECT count(*) FROM client_decisions').fetchone()[0] == 0


def test_partial_restart_immutable_and_idempotent(tmp_path):
    database = tmp_path/'review.db'
    migrate(database)
    conn = connect(database)
    service, rid = setup_review(conn)
    data = payload(rid, [dict(transaction_id=1, decision='ASSIGN_PROPERTY', property_id='A'),
                         dict(transaction_id=2, decision='PENDING', notes='Need receipt')])
    result = service.submit(data, declared_name='Client')
    assert result == dict(submission_id='submission-1', accepted=1, pending=1, status='PARTIALLY_SUBMITTED', version=2)
    assert conn.execute('SELECT DISTINCT eligibility_state FROM allocations').fetchall() == [('REVIEW_REQUIRED',)]
    conn.close()
    conn = connect(database)
    try:
        service = ReviewService(conn)
        assert service.submit(data, declared_name='Client') == result
        assert conn.execute('SELECT count(*) FROM client_decisions').fetchone()[0] == 2
        identity = json.loads(conn.execute('SELECT submitted_by_json FROM client_decisions LIMIT 1').fetchone()[0])
        assert identity == dict(intended_recipient='client@example.test', declared_name='Client', access_method='review_link_session', personally_verified=False)
        for sql in ('UPDATE client_decisions SET notes=\'changed\'', 'DELETE FROM client_decisions', 'DELETE FROM review_submissions'):
            with pytest.raises(sqlite3.IntegrityError): conn.execute(sql)
        with pytest.raises(ValueError, match='reused'):
            service.submit(data, declared_name='Another name')
        assert conn.execute('SELECT count(*) FROM review_jobs').fetchone()[0] == 1
    finally:
        conn.close()


@pytest.mark.parametrize('response', [
    dict(transaction_id=999, decision='ASSIGN_PROPERTY', property_id='A'),
    dict(transaction_id=2, decision='ASSIGN_PROPERTY', property_id='FOREIGN'),
    dict(transaction_id=2, decision='ASSIGN_PROPERTY', property_id='MISSING'),
    dict(transaction_id=2, decision='ASSIGN_PROPERTY', property_id='A', amount=101),
    dict(transaction_id=2, decision='ASSIGN_PROPERTY', property_id='A', vendor='Changed'),
    dict(transaction_id=2, decision='ASSIGN_PROPERTY', property_id='A', date='2026-01-01'),
    dict(transaction_id=2, decision='ASSIGN_PROPERTY', property_id='A', gl_account='99'),
    dict(transaction_id=2, decision='ASSIGN_PROPERTY', property_id='A', company='OTHER'),
    dict(transaction_id=1, decision='PENDING'),
    dict(transaction_id=True, decision='PENDING'),
    dict(transaction_id=2, decision='PENDING', property_id='A'),
])
def test_reject_whole_submission(temp_db_conn, response):
    service, rid = setup_review(temp_db_conn)
    with pytest.raises(ValueError):
        service.submit(payload(rid, [dict(transaction_id=1, decision='ASSIGN_PROPERTY', property_id='A'), response]), declared_name='Client')
    assert temp_db_conn.execute('SELECT count(*) FROM client_decisions').fetchone()[0] == 0
    assert service.request(rid)['version'] == 1


@pytest.mark.parametrize('amount', [101, -101, 999999999, -999999999])
def test_largest_remainder_credit_and_tie(amount):
    result = distribute(amount, [dict(property_id='B', percentage='50.00'), dict(property_id='A', percentage='50.00')])
    assert sum(f['amount_cents'] for f in result) == amount
    assert result[0] == dict(property_id='A', amount_cents=(abs(amount)//2+1)*(1 if amount>0 else -1))
    assert all(f['amount_cents'] * amount > 0 for f in result)


@pytest.mark.parametrize('allocations', [
    [dict(property_id='A', percentage='50.00'), dict(property_id='A', percentage='50.00')],
    [dict(property_id='A', percentage=50.0), dict(property_id='B', percentage='50.00')],
    [dict(property_id='A', percentage='50.001'), dict(property_id='B', percentage='49.999')],
    [dict(property_id='A', percentage='40.00'), dict(property_id='B', percentage='50.00')],
    [dict(property_id='A', percentage='0.00'), dict(property_id='B', percentage='100.00')],
    [dict(property_id='A', percentage='-1.00'), dict(property_id='B', percentage='101.00')],
])
def test_invalid_splits(allocations):
    with pytest.raises(ValueError): distribute(101, allocations)


def test_zero_cent_split_rejected():
    with pytest.raises(ValueError, match='zero-cent'):
        distribute(1, [dict(property_id='A', percentage='50.00'), dict(property_id='B', percentage='50.00')])


def test_stale_and_reserved_rejected(temp_db_conn):
    service, rid = setup_review(temp_db_conn)
    temp_db_conn.execute("UPDATE allocations SET vendor_name='Changed' WHERE id=1")
    with pytest.raises(ValueError, match='changed'):
        service.submit(payload(rid), declared_name='Client')
    temp_db_conn.execute("UPDATE allocations SET vendor_name='' WHERE id=1")
    service.ledger.classify_allocation(1, 'A', 'Vendor', '6400', '1100', 'Description')
    service.ledger.reserve_batch()
    with pytest.raises(ValueError, match='pendiente'):
        service.submit(payload(rid), declared_name='Client')


def test_concurrent_submissions_one_wins(tmp_path):
    database = tmp_path/'review.db'; migrate(database)
    conn = connect(database); service, rid = setup_review(conn); conn.close()
    def submit(sid):
        conn = connect(database)
        try:
            return ReviewService(conn).submit(payload(rid, sid=sid), declared_name='Client')['status']
        except ValueError:
            return 'REJECTED'
        finally: conn.close()
    with ThreadPoolExecutor(max_workers=2) as executor:
        assert sorted(executor.map(submit, ['one', 'two'])) == ['PARTIALLY_SUBMITTED', 'REJECTED']


def test_reprocess_33_29_4_incremental_and_recovery(tmp_path, monkeypatch):
    database = tmp_path/'review.db'; migrate(database)
    conn = connect(database)
    service, rid = setup_review(conn, 33, blockers={29: ['DEFAULT_GL']})
    responses = [dict(transaction_id=i, decision='ASSIGN_PROPERTY', property_id='A') for i in range(1,30)]
    responses += [dict(transaction_id=i, decision='PENDING') for i in range(30,34)]
    assert service.submit(payload(rid, responses), declared_name='Client')['accepted'] == 29
    conn.close(); conn = connect(database)
    try:
        from scripts.reconciliation.engine import ReconciliationEngine
        original = ReconciliationEngine.run
        def interrupt(*args, **kwargs): raise RuntimeError('Simulated restart before reconciliation')
        monkeypatch.setattr(ReconciliationEngine, 'run', interrupt)
        assert process_jobs(conn, [])['submission-1']['status'] == 'FAILED'
        assert conn.execute('SELECT count(*) FROM review_decision_allocations').fetchone()[0] == 0
        assert conn.execute('SELECT count(*) FROM client_decisions').fetchone()[0] == 33
        monkeypatch.setattr(ReconciliationEngine, 'run', original)
        first_processing = process_jobs(conn, [])['submission-1']
        assert first_processing['status'] == 'SUCCEEDED'
        first_gate = first_processing['incremental_batch_gate']
        assert first_gate
        assert process_jobs(conn, []) == {}
        assert dict(conn.execute('SELECT eligibility_state,count(*) FROM allocations GROUP BY eligibility_state')) == {'READY_TO_IMPORT':28, 'REVIEW_REQUIRED':5}
        assert list((tmp_path/'exports').glob('*.csv')) == []
        assert conn.execute('SELECT count(*) FROM export_items').fetchone()[0] == 0
        with pytest.raises(ValueError, match='unavailable'):
            publish_incremental(conn, tmp_path/'exports', gate_id='unknown', responsible='Analyst', reason='Authorized')
        first = publish_incremental(conn, tmp_path/'exports', gate_id=first_gate, responsible='Analyst', reason='Approved incremental batch')
        first_id = first['batch_id']
        assert first['items'] == 28
        original_bytes = (tmp_path/'exports'/f'appfolio_{first_id}.csv').read_bytes()
        assert publish_incremental(conn, tmp_path/'exports', gate_id=first_gate, responsible='Other analyst', reason='Retry') == first
        service = ReviewService(conn)
        service.submit(payload(rid, [dict(transaction_id=30, decision='ASSIGN_PROPERTY', property_id='B')], version=2, sid='second'), declared_name='Client')
        second_processing = process_jobs(conn, [])['second']
        assert second_processing['incremental_batch_gate']
        assert len(list((tmp_path/'exports').glob('*.csv'))) == 1
        second = publish_incremental(conn, tmp_path/'exports', gate_id=second_processing['incremental_batch_gate'], responsible='Analyst', reason='Approved second incremental batch')
        assert second['items'] == 1
        assert (tmp_path/'exports'/f'appfolio_{first_id}.csv').read_bytes() == original_bytes
        assert conn.execute('SELECT count(DISTINCT allocation_id),count(*) FROM export_items').fetchone() == (29,29)
        assert conn.execute('SELECT count(*) FROM review_decision_allocations').fetchone()[0] == 30
        assert conn.execute("SELECT count(*) FROM review_items WHERE status='PENDING'").fetchone()[0] == 3
        assert conn.execute('PRAGMA foreign_key_check').fetchall() == []
    finally: conn.close()


def test_reprocessing_needs_explicit_batch_authorization(temp_db_conn, tmp_path):
    service, rid = setup_review(temp_db_conn, 1)
    clean = tmp_path/'data'/'clean'; clean.mkdir(parents=True)
    service.submit(payload(rid), declared_name='Client')
    outcome = process_jobs(temp_db_conn, [])['submission-1']
    gate_id = outcome['incremental_batch_gate']
    assert gate_id
    assert list(tmp_path.glob('*.csv')) == []
    assert list(clean.glob('*.csv')) == []
    assert temp_db_conn.execute('SELECT status FROM review_incremental_batch_events').fetchall() == [('INCREMENTAL_BATCH_PENDING_AUTHORIZATION',)]
    assert temp_db_conn.execute('SELECT count(*) FROM export_items').fetchone()[0] == 0
    result = publish_incremental(temp_db_conn, tmp_path, gate_id=gate_id, responsible='Authorized analyst', reason='Financial approval')
    assert result['items'] == 1
    assert (tmp_path/f"appfolio_{result['batch_id']}.csv").is_file()
    assert list(clean.glob('*.csv')) == []
    assert [row[0] for row in temp_db_conn.execute('SELECT status FROM review_incremental_batch_events ORDER BY event_id')] == [
        'INCREMENTAL_BATCH_PENDING_AUTHORIZATION', 'AUTHORIZED', 'PUBLISHED_INTERNAL']
    assert publish_incremental(temp_db_conn, tmp_path, gate_id=gate_id, responsible='Retry', reason='Retry') == result
    assert temp_db_conn.execute('SELECT count(*) FROM export_batches').fetchone()[0] == 1
    assert temp_db_conn.execute('SELECT count(*) FROM export_items').fetchone()[0] == 1
    with pytest.raises(sqlite3.IntegrityError):
        temp_db_conn.execute("UPDATE review_incremental_batch_events SET reason='changed'")
    with pytest.raises(sqlite3.IntegrityError):
        temp_db_conn.execute('DELETE FROM review_incremental_batch_events')


def test_split_and_closed_is_not_eligible(temp_db_conn):
    service, rid = setup_review(temp_db_conn, 1, blockers={1:['DEFAULT_GL']})
    service.submit(payload(rid, [dict(transaction_id=1, decision='SPLIT', allocations=[dict(property_id='B',percentage='50.00'),dict(property_id='A',percentage='50.00')])]), declared_name='Client')
    assert service.request(rid)['status'] == 'SUBMITTED'
    process_jobs(temp_db_conn, [])
    assert service.request(rid)['status'] == 'CLOSED'
    assert temp_db_conn.execute('SELECT amount_cents,property_code,eligibility_state FROM allocations ORDER BY id').fetchall() == [(51,'A','REVIEW_REQUIRED'),(50,'B','REVIEW_REQUIRED')]
    assert Ledger(temp_db_conn).reserve_batch() == (None, ())


def test_reconciliation_match_excluded_from_bulk(temp_db_conn):
    service, rid = setup_review(temp_db_conn, 1)
    service.submit(payload(rid), declared_name='Client')
    process_jobs(temp_db_conn, [dict(invoice_id='invoice-1', amount_cents=101,currency='USD',date='2026-08-01',vendor_name='Vendor')])
    assert temp_db_conn.execute('SELECT eligibility_state FROM allocations').fetchone()[0] == 'MATCHED_EXISTING'
    assert Ledger(temp_db_conn).reserve_batch() == (None, ())


def test_split_original_invoice_cannot_be_imported_twice(temp_db_conn):
    service, rid = setup_review(temp_db_conn, 1)
    service.submit(payload(rid, [dict(transaction_id=1, decision='SPLIT', allocations=[dict(property_id='A', percentage='50.00'),dict(property_id='B', percentage='50.00')])]), declared_name='Client')
    process_jobs(temp_db_conn, [dict(invoice_id='original-invoice', amount_cents=101,currency='USD',date='2026-08-01',vendor_name='Vendor')])
    assert temp_db_conn.execute('SELECT DISTINCT eligibility_state FROM allocations').fetchall() == [('REVIEW_REQUIRED',)]
    assert 'POSSIBLE_UNSPLIT_INVOICE_MATCH' in temp_db_conn.execute('SELECT metadata_json FROM exceptions LIMIT 1').fetchone()[0]
    assert Ledger(temp_db_conn).reserve_batch() == (None, ())


def test_targeted_reconciliation_preserves_global_invoice_ambiguity(temp_db_conn):
    service, rid = setup_review(temp_db_conn)
    service.ledger.create_exception(2, 'reconciliation_2', 'UNRESOLVED_PROPERTY', dict(classification=dict(vendor_name='Vendor', confidence=100)))
    # Item 1 snapshot remains valid; item 2 stays unresolved and must participate
    # in invoice claims even though this submission doesn't process it.
    service.submit(payload(rid), declared_name='Client')
    process_jobs(temp_db_conn, [dict(invoice_id='ambiguous', amount_cents=101,currency='USD',date='2026-08-01',vendor_name='Vendor')])
    assert temp_db_conn.execute('SELECT count(*) FROM invoice_matches').fetchone()[0] == 0
    assert temp_db_conn.execute("SELECT reason FROM exceptions WHERE allocation_id=1").fetchone()[0] == 'MULTIPLE_ALLOCATION_CANDIDATES'
    assert temp_db_conn.execute("SELECT version FROM exceptions WHERE allocation_id=2").fetchone()[0] == 1


def test_property_disabled_after_acceptance_blocks_worker(temp_db_conn):
    service, rid = setup_review(temp_db_conn, 1)
    service.submit(payload(rid), declared_name='Client')
    temp_db_conn.execute("UPDATE review_properties SET active=0 WHERE property_id='A'")
    assert process_jobs(temp_db_conn, [])['submission-1']['status'] == 'FAILED'
    assert temp_db_conn.execute('SELECT count(*) FROM review_decision_allocations').fetchone()[0] == 0


def test_transaction_reference_reingestion_keeps_review_identity(temp_db_conn):
    service, rid = setup_review(temp_db_conn, 1)
    service.ledger.register_transactions([dict(bank_id='AMEX',account_ref='AMEX',bank_reference='R0',amount_str='1.01',currency='USD',original_date='2026-08-01',file_hash='b'*64,sheet_name='NEW',row_number=99)])
    assert temp_db_conn.execute('SELECT count(*) FROM transactions').fetchone()[0] == 1
    assert temp_db_conn.execute('SELECT count(*) FROM transaction_provenance').fetchone()[0] == 2
    assert service.submit(payload(rid), declared_name='Client')['accepted'] == 1


def test_security_revocation_expiry_and_scope(temp_db_conn):
    service, rid = setup_review(temp_db_conn)
    access = ReviewAccess(service, SECRET)
    token = access.token(rid)
    session = access.exchange(rid, token)
    csrf = access.sign('csrf:' + session)
    assert access.authorize(rid, session, csrf)['request_id'] == rid
    with pytest.raises(ValueError): access.exchange(rid, 'wrong')
    with pytest.raises(ValueError): access.authorize(rid, session, 'wrong')
    service.now = lambda: '2100-01-01T00:00:00+00:00'
    with pytest.raises(ValueError): access.authorize(rid, session, csrf)
    service.now = lambda: '2026-09-23T00:00:00+00:00'
    service.revoke(rid)
    with pytest.raises(ValueError): access.authorize(rid, session, csrf)
    with pytest.raises(ValueError): access.exchange(rid, token)


def wsgi_call(app, path, *, query='', method='GET', cookie='', body=None, csrf='', origin='https://review.example.test', scheme='https'):
    raw = json.dumps(body).encode() if body is not None else b''
    environ = dict(PATH_INFO=path, QUERY_STRING=query, REQUEST_METHOD=method, HTTP_COOKIE=cookie,
                   HTTP_ORIGIN=origin, HTTP_X_CSRF_TOKEN=csrf, CONTENT_TYPE='application/json', CONTENT_LENGTH=str(len(raw)), REMOTE_ADDR='127.0.0.1')
    environ['wsgi.url_scheme'], environ['wsgi.input'] = scheme, io.BytesIO(raw)
    captured = {}
    def start(status, headers): captured.update(status=status, headers=dict(headers))
    captured['body'] = b''.join(app(environ, start)).decode()
    return captured


def test_web_secure_exchange_and_submit(tmp_path):
    database = tmp_path/'review.db'; migrate(database)
    conn = connect(database); service, rid = setup_review(conn)
    access = ReviewAccess(service, SECRET); token = access.token(rid)
    app = create_app(database, secret=SECRET, origin='https://review.example.test')
    path = f'/review/{rid}'
    response = wsgi_call(app, path, query=urlencode({'token':token}))
    assert response['status'] == '303 See Other'
    assert token not in response['body'] and token not in response['headers']['Location']
    cookie = response['headers']['Set-Cookie'].split(';')[0]
    assert all(flag in response['headers']['Set-Cookie'] for flag in ('Secure','HttpOnly','SameSite=Strict'))
    session = cookie.split('=',1)[1]; csrf = access.sign('csrf:' + session)
    page = wsgi_call(app, path, cookie=cookie)
    assert page['status'] == '200 OK' and 'Submit responses' in page['body']
    assert page['headers']['Referrer-Policy'] == 'no-referrer'
    assert page['headers']['Cache-Control'] == 'no-store'
    assert 'FOREIGN' not in page['body']
    data = dict(payload=payload(rid), declared_name='Client')
    assert wsgi_call(app, path+'/submit', method='POST',cookie=cookie,body=data)['status'] == '400 Bad Request'
    assert wsgi_call(app, path+'/submit', method='POST',cookie=cookie,body=data,csrf=csrf,origin='https://attacker.test')['status'] == '400 Bad Request'
    first = wsgi_call(app, path+'/submit', method='POST', cookie=cookie, body=data, csrf=csrf)
    assert first['status'] == '200 OK'
    assert wsgi_call(app, path+'/submit', method='POST', cookie=cookie, body=data, csrf=csrf)['body'] == first['body']
    assert conn.execute('SELECT count(*) FROM client_decisions').fetchone()[0] == 1
    assert wsgi_call(app, path, cookie=cookie, scheme='http')['status'] == '400 Bad Request'
    conn.close()


def test_email_delivery_and_uncertain_retry(temp_db_conn):
    service, rid = setup_review(temp_db_conn)
    access = ReviewAccess(service, SECRET)
    sent = []
    kwargs = dict(origin='https://review.example.test', sender='review@example.test')
    def fail(message):
        sent.append(message)
        raise TimeoutError('provider may have accepted')
    with pytest.raises(RuntimeError): deliver(service, access, rid, send=fail, **kwargs)
    with pytest.raises(ValueError, match='uncertain'): deliver(service, access, rid, send=sent.append, **kwargs)
    assert deliver(service, access, rid, send=sent.append, retry_uncertain=True, **kwargs) == 'SENT'
    assert deliver(service, access, rid, send=sent.append, **kwargs) == 'SENT'
    assert len(sent) == 2
    assert sent[0]['Message-ID'] == sent[1]['Message-ID']
    assert f'/review/{rid}?token=' in sent[1].get_content()
    assert access.token(rid) not in str(temp_db_conn.execute('SELECT payload_json FROM audit_events').fetchall())
    assert service.request(rid)['status'] == 'SENT'


def test_gmail_adapter_uses_send_only_api_and_no_automatic_retry():
    import base64
    from email.message import EmailMessage
    from scripts.review.gmail import gmail_api_sender
    calls = []
    class Gmail:
        def users(self): return self
        def messages(self): return self
        def send(self, **kwargs): calls.append(kwargs); return self
        def execute(self, **kwargs): calls.append(kwargs); return {'id': 'gmail-message-id'}
    message = EmailMessage(); message['To'] = 'client@example.test'; message.set_content('Review link')
    assert gmail_api_sender(Gmail())(message) == 'gmail-message-id'
    assert calls[0]['userId'] == 'me'
    assert base64.urlsafe_b64decode(calls[0]['body']['raw']) == message.as_bytes()
    assert calls[1] == {'num_retries': 0}


def test_end_to_end_email_link_submission_worker(tmp_path):
    from scripts.review.runner import run_once
    database = tmp_path/'review.db'; migrate(database)
    conn = connect(database); service, rid = setup_review(conn, 33, blockers={29:['DEFAULT_GL']})
    access = ReviewAccess(service, SECRET)
    sent = []
    try:
        args = dict(origin='https://review.example.test', sender='review@example.test', send=sent.append, invoices=[], output_dir=tmp_path/'exports')
        first = run_once(service, access, **args)
        assert first['deliveries'][rid] == 'SENT' and len(sent) == 1
        app = create_app(database, secret=SECRET, origin=args['origin'])
        import re
        from urllib.parse import urlsplit
        link = re.search(r'https://\S+', sent[0].get_content())[0]
        parsed = urlsplit(link)
        exchange = wsgi_call(app, parsed.path, query=parsed.query)
        cookie = exchange['headers']['Set-Cookie'].split(';')[0]
        csrf = access.sign('csrf:' + cookie.split('=',1)[1])
        responses = [dict(transaction_id=i,decision='ASSIGN_PROPERTY',property_id='A') for i in range(1,30)]
        responses += [dict(transaction_id=i,decision='PENDING') for i in range(30,34)]
        response = wsgi_call(app, parsed.path+'/submit', method='POST', cookie=cookie, csrf=csrf,
                             body=dict(payload=payload(rid, responses), declared_name='Client'))
        assert response['status'] == '200 OK'
        assert json.loads(response['body'])['pending'] == 4
        conn.close(); conn = connect(database); service = ReviewService(conn); access = ReviewAccess(service, SECRET)
        second = run_once(service, access, **args)
        assert second['jobs']['submission-1']['incremental_batch_gate']
        assert not (tmp_path/'exports').exists() or list((tmp_path/'exports').glob('*.csv')) == []
        assert conn.execute('SELECT count(*) FROM export_items').fetchone()[0] == 0
        assert len(sent) == 1
        assert conn.execute("SELECT count(*) FROM review_items WHERE status='PENDING'").fetchone()[0] == 4
        assert run_once(service, access, **args)['jobs'] == {}
    finally: conn.close()


def test_pipeline_bridge_canonical_id_and_reuse(temp_db_conn):
    from scripts.review.pipeline import create_from_plan
    service, old_rid = setup_review(temp_db_conn, 1)
    service.revoke(old_rid)
    provenance = temp_db_conn.execute('SELECT provenance_hash FROM transaction_provenance').fetchone()[0]
    plan = dict(details=[dict(provenance_hash=provenance, flags=['UNRESOLVED_PROPERTY','DEFAULT_GL'], property_resolved='REVISAR PROP:', vendor_name='Vendor',
                             gl_account='6400',cash_account='1100',merchant_original='Original',vendor_score=100)])
    kwargs = dict(creation_key='bridge',company='RAS',recipient='client@example.test',expires_at=EXPIRY)
    rid = create_from_plan(service, plan, **kwargs)
    assert temp_db_conn.execute('SELECT transaction_id FROM review_items WHERE request_id=?', (rid,)).fetchone()[0] == 1
    assert create_from_plan(service, plan, **kwargs) == rid
    assert create_from_plan(service, plan, **dict(kwargs, expires_at='2099-01-01T00:00:00Z')) == rid
    context = json.loads(temp_db_conn.execute('SELECT context_json FROM review_items WHERE request_id=?', (rid,)).fetchone()[0])
    assert context['classification']['gl_account'] == 'DEFAULT_GL'
    assert context['blockers'] == ['DEFAULT_GL']
