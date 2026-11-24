import csv

import pytest

from scripts.review.g4_company_reconciliation_report import _appfolio_scope, build, create


def _statement(path):
    path.write_text(
        '09/14/2026,RAS VENDOR,A,-21062,10.00,RAS,,,,\n'
        '09/14/2026,UNASSIGNED VENDOR,B,-22045,20.00,,,,,\n'
        '09/14/2026,HTR VENDOR,C,-23000,30.00,HTR,,,,\n'
        '09/14/2026,RR VENDOR,D,-24000,40.00,RR,,,,\n'
        ',,,,100.00,,,,,\n', encoding='utf-8', newline='')
    return path


def _appfolio(path):
    with path.open('w', newline='', encoding='utf-8') as stream:
        writer = csv.writer(stream)
        writer.writerow(['Reference', 'Bill Date', 'Payee Name', 'Paid', 'Unpaid', 'Cash Account', 'Property'])
        writer.writerow(['R-1', '09/14/2026', 'UNASSIGNED VENDOR', '20.00', '0', 'Amex', 'P1'])
    return path


def test_company_report_reconciles_totals_without_assigning_unassigned_rows(tmp_path):
    report = build(_statement(tmp_path / 'statement.csv'), _appfolio(tmp_path / 'appfolio.csv'),
                   execution_id='run-1', now='2026-10-20T20:00:00Z')
    assert report['period'] == '2026-09'
    assert report['company_groups'] == [
        {'company': 'HTR', 'transaction_count': 1, 'amount_cents': 3000, 'classification_state': 'SOURCE_IDENTIFIED'},
        {'company': 'RAS', 'transaction_count': 1, 'amount_cents': 1000, 'classification_state': 'SOURCE_IDENTIFIED'},
        {'company': 'RR', 'transaction_count': 1, 'amount_cents': 4000, 'classification_state': 'SOURCE_IDENTIFIED'},
        {'company': 'UNASSIGNED', 'transaction_count': 1, 'amount_cents': 2000, 'classification_state': 'UNASSIGNED'},
    ]
    assert report['ras_reconciliation_control']['expected_total_cents'] == 1000
    assert report['ras_reconciliation_control']['classification_approved'] is False
    assert report['controls']['company_totals_reconciled'] is True
    unassigned = next(row for row in report['detail_rows'] if row['company'] == 'UNASSIGNED')
    assert unassigned['review_reason'] == 'MISSING_COMPANY_ASSIGNMENT'
    assert unassigned['appfolio_match_status'] == 'REVIEW_REQUIRED_SCOPE'
    assert unassigned['appfolio_scope'] == 'REVIEW_REQUIRED_SCOPE'
    ras = next(row for row in report['detail_rows'] if row['company'] == 'RAS')
    assert ras['appfolio_scope'] == 'IN_SCOPE_APPFOLIO'
    assert ras['stable_transaction_id'].startswith('amex:')
    assert unassigned['transaction_id'] is None
    assert report['controls']['detail_transaction_ids_resolved'] is False
    assert sum(row['amount_cents'] for row in report['detail_rows']) == report['controls']['company_group_total_cents']
    assert all(row['applied_rule_versions'] == [] for row in report['detail_rows'])
    assert report['controls']['financial_gate_invoked'] is False


def test_ras_scope_uses_explicit_armando_richard_and_exclusion_rules():
    assert _appfolio_scope({'account_holder':'ARMANDO ARMAS','company':'HTR','gl_hint':''}, 'HTR') == ('IN_SCOPE_APPFOLIO','ARMANDO_RAS_SCOPE_RULE')
    assert _appfolio_scope({'account_holder':'RICHARD LIBUTTI','company':'','gl_hint':''}, 'UNASSIGNED') == ('IN_SCOPE_APPFOLIO','RICHARD_RAS_SCOPE_RULE')
    assert _appfolio_scope({'account_holder':'RICHARD LIBUTTI','company':'HAPPY TRAILERS','gl_hint':''}, 'HTR') == ('OUT_OF_SCOPE_APPFOLIO','RICHARD_HAPPY_TRAILERS_EXCLUSION')
    assert _appfolio_scope({'account_holder':'UNKNOWN','company':'','gl_hint':''}, 'UNASSIGNED') == ('REVIEW_REQUIRED_SCOPE','UNRESOLVED_SCOPE')


def test_company_report_refuses_to_overwrite_evidence(tmp_path):
    statement, appfolio = _statement(tmp_path / 'statement.csv'), _appfolio(tmp_path / 'appfolio.csv')
    output = tmp_path / 'report.json'
    create(statement, appfolio, output, execution_id='run-1', now='2026-10-20T20:00:00Z')
    with pytest.raises(FileExistsError):
        create(statement, appfolio, output, execution_id='run-1', now='2026-10-20T20:00:00Z')
