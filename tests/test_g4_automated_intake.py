import csv
import json

import pytest

from scripts.review.g4_automated_intake import run


def _statement(path):
    path.write_text(
        '09/14/2026,THE HOME DEPOT,ARMANDO ARMAS,-21062,12.34,RAS,6000,,,\n'
        ',,,,12.34,,,,,\n', encoding='utf-8', newline='')
    return path


def _appfolio(path):
    with path.open('w', newline='', encoding='utf-8') as stream:
        writer = csv.writer(stream)
        writer.writerow(['Reference', 'Bill Date', 'Payee Name', 'Paid', 'Unpaid', 'Cash Account', 'Property'])
        writer.writerow(['B-1', '09/14/2026', 'Vendor', '12.34', '0.00', 'Amex', 'P1'])
    return path


def test_automated_intake_validates_without_creating_a_database(tmp_path):
    statement, appfolio = _statement(tmp_path / 'activity.csv'), _appfolio(tmp_path / 'appfolio.csv')
    original = statement.read_bytes()
    evidence = tmp_path / 'validation.json'
    result = run(tmp_path / 'absent.db', statement, appfolio, evidence, now='2026-10-20T20:00:00Z')
    assert result['next_state'] == 'VALIDATED_NO_LEDGER_WRITE'
    assert not (tmp_path / 'absent.db').exists()
    assert statement.read_bytes() == original
    stored = json.loads(evidence.read_text(encoding='utf-8'))
    assert stored['statement_audit']['currency'] == 'USD'
    assert stored['statement_annotations'][0]['reason'] == 'NON_TRANSACTION_SUMMARY_ROW'


def test_automated_intake_apply_registers_only_transactions_and_no_g4_effects(tmp_path):
    statement, appfolio = _statement(tmp_path / 'activity.csv'), _appfolio(tmp_path / 'appfolio.csv')
    database, evidence = tmp_path / 'new-isolated-run' / 'ledger.db', tmp_path / 'apply.json'
    first = run(database, statement, appfolio, evidence, apply=True, now='2026-10-20T20:00:00Z')
    assert first['ledger']['registration']['transactions_created'] == 1
    assert first['ledger']['protected_tables_before'] == first['ledger']['protected_tables_after']
    assert first['next_state'] == 'AWAITING_APPROVED_PROPERTY_COMPANY_GL_AUTOMATION_CATALOG'
    first_report = json.loads((tmp_path / 'apply_company_reconciliation.json').read_text(encoding='utf-8'))
    assert first_report['controls']['detail_transaction_ids_resolved'] is True
    assert first_report['detail_rows'][0]['transaction_id'] is not None
    second = run(database, statement, appfolio, tmp_path / 'apply-retry.json', apply=True, now='2026-10-20T20:01:00Z')
    assert second['ledger']['registration']['skipped_reingestion'] == 1
    second_report = json.loads((tmp_path / 'apply-retry_company_reconciliation.json').read_text(encoding='utf-8'))
    assert second_report['company_groups'] == first_report['company_groups']
    assert second_report['detail_rows'] == first_report['detail_rows']


def test_automated_intake_can_notify_exceptions_in_the_same_isolated_apply(tmp_path, monkeypatch):
    statement, appfolio = _statement(tmp_path / 'activity.csv'), _appfolio(tmp_path / 'appfolio.csv')
    monkeypatch.setenv('RENTIFY_G4_EXCEPTION_RECIPIENT', 'accounting@example.test')
    monkeypatch.setenv('RENTIFY_G4_EXCEPTION_FORM_URL', 'https://script.google.com/macros/s/test/exec')
    monkeypatch.setenv('RENTIFY_REVIEW_SENDER', 'bot@example.test')
    sent = []
    result = run(tmp_path / 'run' / 'ledger.db', statement, appfolio, tmp_path / 'notified.json', apply=True,
                 notify_exceptions=True, exception_sender=lambda message: sent.append(message) or 'message-1',
                 exception_publisher=lambda conn, workflow_id: {'workflow_id': workflow_id, 'success': True},
                 now='2026-10-20T20:00:00Z')
    assert result['exception_workflow']['status'] == 'SENT'
    assert len(sent) == 1
    assert result['ledger']['protected_tables_before'] == result['ledger']['protected_tables_after']


def test_automated_intake_retries_identical_evidence_without_sending_twice(tmp_path, monkeypatch):
    statement, appfolio = _statement(tmp_path / 'activity.csv'), _appfolio(tmp_path / 'appfolio.csv')
    monkeypatch.setenv('RENTIFY_G4_EXCEPTION_RECIPIENT', 'accounting@example.test')
    monkeypatch.setenv('RENTIFY_G4_EXCEPTION_FORM_URL', 'https://script.google.com/macros/s/test/exec')
    monkeypatch.setenv('RENTIFY_REVIEW_SENDER', 'bot@example.test')
    sent, published = [], []

    def publisher(conn, workflow_id):
        published.append(workflow_id)
        return {'workflow_id': workflow_id, 'success': True}

    database, evidence = tmp_path / 'run' / 'ledger.db', tmp_path / 'notified.json'
    first = run(database, statement, appfolio, evidence, apply=True, notify_exceptions=True,
                exception_sender=lambda message: sent.append(message) or 'message-1',
                exception_publisher=publisher, now='2026-10-20T20:00:00Z')
    second = run(database, statement, appfolio, evidence, apply=True, notify_exceptions=True,
                 exception_sender=lambda message: sent.append(message) or 'message-2',
                 exception_publisher=publisher, now='2026-10-20T20:00:00Z')

    assert first['exception_workflow']['status'] == 'SENT'
    assert second['exception_workflow']['status'] == 'SENT'
    assert second['exception_workflow']['duplicate'] is True
    assert second['evidence_reused'] is True
    assert second['exception_report']['reused'] is True
    assert first['evidence_sha256'] == second['evidence_sha256']
    assert len(sent) == 1
    assert len(published) == 2
    assert second['ledger']['registration']['skipped_reingestion'] == 1
    assert second['ledger']['protected_tables_before'] == second['ledger']['protected_tables_after']


def test_automated_intake_does_not_email_when_signed_manifest_is_not_confirmed(tmp_path, monkeypatch):
    statement, appfolio = _statement(tmp_path / 'activity.csv'), _appfolio(tmp_path / 'appfolio.csv')
    monkeypatch.setenv('RENTIFY_G4_EXCEPTION_RECIPIENT', 'accounting@example.test')
    monkeypatch.setenv('RENTIFY_G4_EXCEPTION_FORM_URL', 'https://script.google.com/macros/s/test/exec')
    monkeypatch.setenv('RENTIFY_REVIEW_SENDER', 'bot@example.test')
    sent = []
    with pytest.raises(RuntimeError, match='receiver unavailable'):
        run(tmp_path / 'run' / 'ledger.db', statement, appfolio, tmp_path / 'notified.json', apply=True,
            notify_exceptions=True, exception_sender=lambda message: sent.append(message) or 'message-1',
            exception_publisher=lambda conn, workflow_id: (_ for _ in ()).throw(RuntimeError('receiver unavailable')),
            now='2026-10-20T20:00:00Z')
    assert sent == []
