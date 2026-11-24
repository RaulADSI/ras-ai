import csv

from scripts.ingestion.amex_ledger_adapter import read_amex_activity_csv
from scripts.persistence.ledger import Ledger
from scripts.review.g4_accounting_assignment_catalog import register_rule, rule_content_hash
from scripts.review.g4_exception_workflow import run
from scripts.review.service import ReviewService


def _statement(path):
    path.write_text('09/14/2026,NO RULE VENDOR,ARMANDO ARMAS,-21062,12.34,,,,,\n', encoding='utf-8', newline='')
    return path


def _appfolio(path):
    with path.open('w', newline='', encoding='utf-8') as stream:
        writer = csv.writer(stream)
        writer.writerow(['Reference', 'Bill Date', 'Payee Name', 'Paid', 'Unpaid', 'Cash Account', 'Property'])
        writer.writerow(['B-1', '09/14/2026', 'OTHER VENDOR', '1.00', '0.00', 'Amex', 'P1'])
    return path


def _protected(conn):
    return {table: conn.execute(f'SELECT * FROM {table}').fetchall()
            for table in ('allocations', 'export_batches', 'export_items', 'g4_allocation_candidates',
                          'g4_financial_gate_results', 'g4_internal_export_batches', 'g4_internal_export_items')}


def test_same_cycle_detects_cases_sends_once_and_preserves_financial_state(temp_db_conn, tmp_path):
    statement, appfolio = _statement(tmp_path / 'activity.csv'), _appfolio(tmp_path / 'appfolio.csv')
    Ledger(temp_db_conn).register_transactions(read_amex_activity_csv(statement)['records'])
    before, sent = _protected(temp_db_conn), []
    first = run(temp_db_conn, statement, appfolio, recipient='accounting@example.test',
                form_url='https://script.google.com/macros/s/test/exec', sender='bot@example.test',
                send=lambda message: sent.append(message) or 'mail-1', now='2026-10-20T10:00:00Z')
    assert first['notification']['status'] == 'SENT'
    assert {case['category'] for case in first['detection']['cases']} == {
        'MISSING_COMPANY_ASSIGNMENT', 'MISSING_APPFOLIO_INVOICE_MATCH'}
    assert len(sent) == 1 and 'flow=exceptions' in sent[0].get_content()
    assert _protected(temp_db_conn) == before
    second = run(temp_db_conn, statement, appfolio, recipient='accounting@example.test',
                 form_url='https://script.google.com/macros/s/test/exec', sender='bot@example.test',
                 send=lambda message: sent.append(message) or 'mail-2', now='2026-10-20T10:01:00Z')
    assert second['notification'] == dict(workflow_id=first['notification']['workflow_id'], status='SENT', duplicate=True)
    assert len(sent) == 1
    assert temp_db_conn.execute('SELECT count(*) FROM g4_exception_cases').fetchone()[0] == 2


def test_notification_failure_is_recorded_without_reingestion_and_can_retry_explicitly(temp_db_conn, tmp_path):
    statement, appfolio = _statement(tmp_path / 'activity.csv'), _appfolio(tmp_path / 'appfolio.csv')
    Ledger(temp_db_conn).register_transactions(read_amex_activity_csv(statement)['records'])
    failed = run(temp_db_conn, statement, appfolio, recipient='accounting@example.test',
                 form_url='https://script.google.com/macros/s/test/exec', sender='bot@example.test',
                 send=lambda _: (_ for _ in ()).throw(OSError('offline')), now='2026-10-20T10:00:00Z')
    assert failed['notification']['status'] == 'UNCERTAIN'
    cases = temp_db_conn.execute('SELECT count(*) FROM g4_exception_cases').fetchone()[0]
    blocked = run(temp_db_conn, statement, appfolio, recipient='accounting@example.test',
                  form_url='https://script.google.com/macros/s/test/exec', sender='bot@example.test',
                  send=lambda _: 'unexpected', now='2026-10-20T10:01:00Z')
    assert blocked['notification']['retry_required'] is True
    retried = run(temp_db_conn, statement, appfolio, recipient='accounting@example.test',
                  form_url='https://script.google.com/macros/s/test/exec', sender='bot@example.test',
                  send=lambda _: 'mail-2', retry_uncertain=True, now='2026-10-20T10:02:00Z')
    assert retried['notification']['status'] == 'SENT'
    assert temp_db_conn.execute('SELECT count(*) FROM g4_exception_cases').fetchone()[0] == cases


def test_no_exceptions_creates_no_workflow_or_email(temp_db_conn, tmp_path):
    statement = tmp_path / 'activity.csv'
    statement.write_text('09/14/2026,THE HOME DEPOT,ARMANDO ARMAS,-21062,12.34,RAS,6000,,,\n', encoding='utf-8', newline='')
    appfolio = tmp_path / 'appfolio.csv'
    with appfolio.open('w', newline='', encoding='utf-8') as stream:
        writer = csv.writer(stream)
        writer.writerow(['Reference', 'Bill Date', 'Payee Name', 'Paid', 'Unpaid', 'Cash Account', 'Property'])
        writer.writerow(['B-1', '09/14/2026', 'THE HOME DEPOT', '12.34', '0.00', 'Amex', 'P1'])
    Ledger(temp_db_conn).register_transactions(read_amex_activity_csv(statement)['records'])
    ReviewService(temp_db_conn).import_catalog([dict(property_id='RAS-P1', company='RAS', name='RAS Property', accounting_code='P1', active=True)])
    rule = dict(rule_id='HOME_DEPOT', rule_version=1, status='ACTIVE', effective_from_utc='2026-10-20T00:00:00Z', effective_to_utc=None,
                match=dict(merchant='THE HOME DEPOT', cardholder='ARMANDO ARMAS', account_ref='-21062', source_company='RAS'),
                assignment=dict(company='RAS', property_id='RAS-P1', gl_account='6000', vendor_name='THE HOME DEPOT', cash_account='AMEX', description='Approved'),
                evidence_requirements=['source fields'],
                approval=dict(authority='Accounting Rentify', approved_by='Accountant A', approved_at_utc='2026-10-20T00:00:00Z',
                              approval_reference='audit/approval.json', approval_evidence_sha256='a' * 64, approved_content_hash=''))
    rule['approval']['approved_content_hash'] = rule_content_hash(rule)
    register_rule(temp_db_conn, rule)
    result = run(temp_db_conn, statement, appfolio, recipient='accounting@example.test',
                 form_url='https://script.google.com/macros/s/test/exec', sender='bot@example.test',
                 send=lambda _: 'mail', now='2026-10-20T10:00:00Z')
    assert result['notification']['status'] == 'NOT_REQUIRED'
    assert temp_db_conn.execute('SELECT count(*) FROM g4_exception_workflows').fetchone()[0] == 0
