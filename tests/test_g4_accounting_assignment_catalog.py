import json

import pytest

from scripts.ingestion.amex_ledger_adapter import read_amex_activity_csv
from scripts.persistence.ledger import Ledger
from scripts.review.g4_accounting_assignment_catalog import evaluate_statement, register_rule, rule_content_hash, withdraw_rule
from scripts.review.service import ReviewService


SHA = 'a' * 64


def _statement(path):
    path.write_text(
        '09/14/2026,THE HOME DEPOT,ARMANDO ARMAS,-21062,12.34,,,,,\n'
        '09/15/2026,NO RULE VENDOR,ARMANDO ARMAS,-21062,5.00,,,,,\n',
        encoding='utf-8', newline='')
    return path


def _rule():
    rule = dict(
        rule_id='AMEX_HOME_DEPOT_RAS', rule_version=1, status='ACTIVE',
        effective_from_utc='2026-10-20T00:00:00Z', effective_to_utc=None,
        match=dict(merchant='THE HOME DEPOT', cardholder='ARMANDO ARMAS', account_ref='-21062'),
        assignment=dict(company='RAS', property_id='RAS-P1', gl_account='6000', vendor_name='HOME DEPOT',
                        cash_account='AMEX', description='Approved Home Depot AMEX charge'),
        evidence_requirements=['exact merchant', 'exact cardholder', 'exact account reference'],
        approval=dict(authority='Accounting Rentify', approved_by='Accountant A',
                      approved_at_utc='2026-10-20T00:00:00Z', approval_reference='audit/rule-approval.json',
                      approval_evidence_sha256=SHA, approved_content_hash=''))
    rule['approval']['approved_content_hash'] = rule_content_hash(rule)
    return rule


def _prepare(conn, statement):
    parsed = read_amex_activity_csv(statement)
    Ledger(conn).register_transactions(parsed['records'])
    ReviewService(conn).import_catalog([dict(property_id='RAS-P1', company='RAS', name='RAS Property 1',
                                             accounting_code='P1', active=True)])


def _protected(conn):
    tables = ('allocations', 'export_batches', 'export_items', 'g4_allocation_candidates', 'g4_financial_gate_results')
    return {table: conn.execute(f'SELECT * FROM {table}').fetchall() for table in tables}


def test_approved_catalog_auto_classifies_exact_evidence_and_fail_closes_other_rows(temp_db_conn, tmp_path):
    statement = _statement(tmp_path / 'activity.csv')
    _prepare(temp_db_conn, statement)
    before = _protected(temp_db_conn)
    registered = register_rule(temp_db_conn, _rule())
    assert registered['duplicate'] is False
    result = evaluate_statement(temp_db_conn, statement, evaluated_at_utc='2026-10-20T01:00:00Z')
    assert result['automatic'] == 1 and result['review_required'] == 1
    automatic, review = result['results']
    assert automatic['outcome'] == 'AUTO_CLASSIFIED'
    assert automatic['assignment']['company'] == 'RAS'
    assert review['outcome'] == 'REVIEW_REQUIRED'
    assert review['reason_codes'] == ['NO_APPROVED_ASSIGNMENT_RULE']
    assert _protected(temp_db_conn) == before
    assert temp_db_conn.execute('SELECT count(*) FROM g4_accounting_rule_evaluations').fetchone()[0] == 2


def test_catalog_repeats_idempotently_and_rejects_tampered_or_ambiguous_rules(temp_db_conn, tmp_path):
    statement = _statement(tmp_path / 'activity.csv')
    _prepare(temp_db_conn, statement)
    rule = _rule()
    assert register_rule(temp_db_conn, rule)['duplicate'] is False
    assert register_rule(temp_db_conn, rule)['duplicate'] is True
    first = evaluate_statement(temp_db_conn, statement, evaluated_at_utc='2026-10-20T01:00:00Z')
    event_count = temp_db_conn.execute("SELECT count(*) FROM audit_events WHERE event_type='G4_ACCOUNTING_ASSIGNMENT_RULES_EVALUATED'").fetchone()[0]
    second = evaluate_statement(temp_db_conn, statement, evaluated_at_utc='2026-10-20T01:01:00Z')
    assert all(row['duplicate'] for row in second['results'])
    assert [row['evidence_hash'] for row in first['results']] == [row['evidence_hash'] for row in second['results']]
    assert temp_db_conn.execute("SELECT count(*) FROM audit_events WHERE event_type='G4_ACCOUNTING_ASSIGNMENT_RULES_EVALUATED'").fetchone()[0] == event_count
    tampered = json.loads(json.dumps(rule)); tampered['assignment']['gl_account'] = '9999'
    with pytest.raises(ValueError, match='Approval does not cover'):
        register_rule(temp_db_conn, tampered)
    duplicate = json.loads(json.dumps(rule)); duplicate['rule_id'] = 'AMEX_HOME_DEPOT_RAS_2'; duplicate['approval']['approved_content_hash'] = rule_content_hash(duplicate)
    register_rule(temp_db_conn, duplicate)
    third = evaluate_statement(temp_db_conn, statement, evaluated_at_utc='2026-10-20T01:02:00Z')
    assert third['automatic'] == 0
    assert third['results'][0]['reason_codes'] == ['AMBIGUOUS_APPROVED_ASSIGNMENT_RULE']


def test_withdrawal_preserves_history_and_prevents_future_rule_use(temp_db_conn, tmp_path):
    statement = _statement(tmp_path / 'activity.csv')
    _prepare(temp_db_conn, statement)
    rule = _rule(); register_rule(temp_db_conn, rule)
    first = evaluate_statement(temp_db_conn, statement, evaluated_at_utc='2026-10-20T01:00:00Z')
    withdrawal = dict(withdrawal_id='withdraw-1', rule_id=rule['rule_id'], rule_version=1,
                      withdrawn_by='Accountant A', withdrawn_at_utc='2026-10-20T02:00:00Z', reason='Superseded',
                      approval_reference='audit/withdrawal.json', evidence_sha256='b' * 64)
    assert withdraw_rule(temp_db_conn, withdrawal)['duplicate'] is False
    second = evaluate_statement(temp_db_conn, statement, evaluated_at_utc='2026-10-20T03:00:00Z')
    assert second['automatic'] == 0
    assert second['results'][0]['reason_codes'] == ['NO_APPROVED_ASSIGNMENT_RULE']
    assert temp_db_conn.execute('SELECT count(*) FROM g4_accounting_rule_evaluations').fetchone()[0] == 4
    assert first['results'][0]['outcome'] == 'AUTO_CLASSIFIED'
