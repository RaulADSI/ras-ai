import csv
import copy
import hashlib
import hmac
import json
import uuid

import pytest

from scripts.ingestion.amex_ledger_adapter import read_amex_activity_csv
from scripts.persistence.ledger import Ledger
from scripts.review.g4_exception_apps_script import (publication, publish, receipt_envelope,
                                                      verify_and_persist, workflow_manifest)
from scripts.review.g4_exception_workflow import create_workflow, detect


SECRET = 'g4-exception-receipt-secret-at-least-32-bytes'
PUBLISH_SECRET = 'g4-exception-publish-secret-at-least-32-bytes'


def _sources(tmp_path):
    statement = tmp_path / 'activity.csv'
    statement.write_text('09/14/2026,NO RULE VENDOR,ARMANDO ARMAS,-21062,12.34,,,,,\n', encoding='utf-8', newline='')
    appfolio = tmp_path / 'appfolio.csv'
    with appfolio.open('w', newline='', encoding='utf-8') as stream:
        writer = csv.writer(stream)
        writer.writerow(['Reference', 'Bill Date', 'Payee Name', 'Paid', 'Unpaid', 'Cash Account', 'Property'])
        writer.writerow(['B-1', '09/14/2026', 'OTHER VENDOR', '1.00', '0.00', 'Amex', 'P1'])
    return statement, appfolio


def _protected(conn):
    tables = ('allocations', 'export_batches', 'export_items', 'g4_allocation_candidates',
              'g4_financial_gate_results', 'g4_internal_export_batches', 'g4_internal_export_items')
    return {table: conn.execute(f'SELECT * FROM {table}').fetchall() for table in tables}


def _workflow(conn, tmp_path):
    statement, appfolio = _sources(tmp_path)
    Ledger(conn).register_transactions(read_amex_activity_csv(statement)['records'])
    detection = detect(conn, statement, appfolio, detected_at_utc='2026-10-26T10:00:00Z')
    workflow_id = create_workflow(conn, detection, recipient='accounting@example.test',
                                  form_url='https://script.google.com/macros/s/test/exec',
                                  created_at_utc='2026-10-26T10:00:00Z')
    return workflow_id


def _receipt(conn, workflow_id, notes='Receipt evidence'):
    manifest = workflow_manifest(conn, workflow_id)
    responses = [dict(**case, notes=notes) for case in manifest['workflow']['cases']]
    receipt = dict(schema_version=1, submission_id=str(uuid.uuid4()), received_at='2026-10-26T10:01:00Z',
                   payload=dict(report_type='g4_exception_response', authorization=dict(
                       envelope_version=1, workflow_id=workflow_id, run_id=manifest['workflow']['run_id'],
                       workflow_manifest_sha256=manifest['workflow_manifest_sha256'],
                       sender_source=manifest['workflow']['sender_source'], idempotency_key='a' * 64,
                       hmac_sha256=''), responses=responses))
    receipt['payload']['authorization']['hmac_sha256'] = hmac.new(
        SECRET.encode('utf-8'), receipt_envelope(receipt, receipt['payload']['authorization'], responses).encode('utf-8'),
        hashlib.sha256).hexdigest()
    return receipt


def test_publish_manifest_is_signed_and_requires_an_https_acknowledgement(temp_db_conn, tmp_path):
    workflow_id = _workflow(temp_db_conn, tmp_path)
    seen = {}
    def post(url, raw, headers):
        seen.update(url=url, body=json.loads(raw.decode('utf-8')), headers=headers)
        return dict(success=True, workflow_id=workflow_id,
                    workflow_manifest_sha256=seen['body']['workflow_manifest_sha256'], duplicate=False)
    result = publish(temp_db_conn, workflow_id, endpoint_url='https://script.google.com/macros/s/test/exec',
                     secret=PUBLISH_SECRET, post=post, published_at_utc='2026-10-26T10:00:00Z', nonce='a' * 32)
    assert seen['headers'] == {'Content-Type': 'application/json'}
    assert result['acknowledgement']['success'] is True
    assert publication(temp_db_conn, workflow_id, secret=PUBLISH_SECRET,
                       published_at_utc='2026-10-26T10:00:00Z', nonce='a' * 32)['workflow_manifest_sha256'] == seen['body']['workflow_manifest_sha256']
    assert publication(temp_db_conn, workflow_id, secret=PUBLISH_SECRET,
                       published_at_utc='2026-10-26T10:00:00Z', nonce='a' * 32) == seen['body']


def test_signed_receipt_is_idempotent_and_cannot_change_financial_state(temp_db_conn, tmp_path):
    workflow_id = _workflow(temp_db_conn, tmp_path)
    before = _protected(temp_db_conn)
    receipt = _receipt(temp_db_conn, workflow_id)
    first = verify_and_persist(temp_db_conn, receipt, secret=SECRET, recorded_at_utc='2026-10-26T10:02:00Z')
    second = verify_and_persist(temp_db_conn, receipt, secret=SECRET, recorded_at_utc='2026-10-26T10:03:00Z')
    assert first['duplicate'] is False and second['duplicate'] is True
    assert temp_db_conn.execute('SELECT count(*) FROM g4_exception_receipts').fetchone()[0] == 1
    assert _protected(temp_db_conn) == before


def test_tampered_or_conflicting_exception_receipts_fail_closed(temp_db_conn, tmp_path):
    workflow_id = _workflow(temp_db_conn, tmp_path)
    receipt = _receipt(temp_db_conn, workflow_id)
    tampered = copy.deepcopy(receipt)
    tampered['payload']['responses'][0]['transaction_id'] += 1
    with pytest.raises(ValueError, match='identities|signature'):
        verify_and_persist(temp_db_conn, tampered, secret=SECRET)
    verify_and_persist(temp_db_conn, receipt, secret=SECRET)
    conflict = copy.deepcopy(receipt)
    conflict['submission_id'] = str(uuid.uuid4())
    conflict['payload']['responses'][0]['notes'] = 'Changed evidence'
    conflict['payload']['authorization']['hmac_sha256'] = hmac.new(
        SECRET.encode('utf-8'), receipt_envelope(conflict, conflict['payload']['authorization'],
                                                  conflict['payload']['responses']).encode('utf-8'), hashlib.sha256).hexdigest()
    with pytest.raises(ValueError, match='idempotency'):
        verify_and_persist(temp_db_conn, conflict, secret=SECRET)
    assert temp_db_conn.execute('SELECT count(*) FROM g4_exception_receipts').fetchone()[0] == 1
