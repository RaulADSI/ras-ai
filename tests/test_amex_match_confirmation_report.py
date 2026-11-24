import csv
from copy import deepcopy

import pytest

from scripts.reconciliation.appfolio_adapter import read_appfolio_ledger
from scripts.review.amex_match_confirmation_report import _digest, build
from scripts.review.g4_company_reconciliation_report import build as build_match_report


def _inputs(tmp_path, statement_rows, appfolio_rows):
    statement = tmp_path / 'statement.csv'
    statement.write_text('\n'.join(','.join(row) for row in statement_rows) + '\n', encoding='utf-8', newline='')
    appfolio = tmp_path / 'appfolio.csv'
    with appfolio.open('w', newline='', encoding='utf-8') as stream:
        writer = csv.writer(stream)
        writer.writerow(['Reference', 'Bill Date', 'Due Date', 'GL Account', 'Payee Name', 'Paid', 'Unpaid',
                         'Cash Account', 'Property', 'Paid Date', 'Check #', 'Description'])
        writer.writerows(appfolio_rows)
    return statement, appfolio


def _match(tmp_path, statement_rows, appfolio_rows):
    statement, appfolio = _inputs(tmp_path, statement_rows, appfolio_rows)
    return (build_match_report(statement, appfolio, now='2026-11-17T00:00:00Z'),
            read_appfolio_ledger(appfolio))


def _rehash(report):
    report['report_sha256'] = _digest({key: value for key, value in report.items() if key != 'report_sha256'})
    return report


def test_confirms_unique_candidate_only_after_all_independent_checks_pass(tmp_path):
    report, appfolio = _match(
        tmp_path,
        [['09/11/2026', 'THE HOME DEPOT HIALEAH', 'ARMANDO ARMAS', '-21062', '10.00', '', '', '', '', '']],
        [['INV-1', '09/11/2026', '11/01/2026', '6435 - Repairs', 'The Home Depot', '10.00', '0',
          'Amex', 'P1', '10/13/2026', 'AMEX', '']],
    )
    confirmation = build(report, appfolio, now='2026-11-17T01:00:00Z')
    item = confirmation['candidate_confirmations'][0]
    assert confirmation['technical_outcome_totals']['MATCHED_CANDIDATE'] == {
        'transaction_count': 1, 'amount_cents': 1000,
    }
    assert item['candidate_found'] is True
    assert item['confirmation_status'] == 'MATCHED_EXISTING'
    assert all(item['checks'][name]['valid'] for name in (
        'amex_account', 'currency', 'vendor', 'amount', 'sign', 'invoice_or_distribution', 'source_hash',
        'global_exclusivity'))
    assert item['checks']['date_evidence']['affects_eligibility'] is False
    assert item['checks']['date_evidence']['review_required_to_confirm'] is False
    assert confirmation['controls'] == {
        'financial_gate_invoked': False, 'export_invoked': False, 'csv_created': False,
        'dispatch_invoked': False, 'appfolio_called': False, 'ledger_modified': False,
    }


def test_shared_invoice_prevents_both_candidates_from_being_confirmed(tmp_path):
    report, appfolio = _match(
        tmp_path,
        [
            ['09/11/2026', 'THE HOME DEPOT HIALEAH', 'ARMANDO ARMAS', '-21062', '10.00', '', '', '', '', ''],
            ['09/12/2026', 'THE HOME DEPOT HIALEAH', 'ARMANDO ARMAS', '-21062', '10.00', '', '', '', '', ''],
        ],
        [['INV-1', '09/11/2026', '11/01/2026', '6435 - Repairs', 'The Home Depot', '10.00', '0',
          'Amex', 'P1', '10/13/2026', 'AMEX', '']],
    )
    confirmation = build(report, appfolio, now='2026-11-17T01:00:00Z')
    assert [item['confirmation_status'] for item in confirmation['candidate_confirmations']] == [
        'CANDIDATE_REVIEW_REQUIRED', 'CANDIDATE_REVIEW_REQUIRED',
    ]
    assert all('GLOBAL_EXCLUSIVITY_FAILED' in item['reason_codes'] for item in confirmation['candidate_confirmations'])


def test_distribution_source_line_reuse_prevents_confirmation(tmp_path):
    report, appfolio = _match(
        tmp_path,
        [
            ['09/11/2026', 'THE HOME DEPOT HIALEAH', 'ARMANDO ARMAS', '-21062', '9.01', '', '', '', '', ''],
            ['09/12/2026', 'THE HOME DEPOT HIALEAH', 'RICHARD LIBUTTI', '-22045', '9.01', '', '', '', '', ''],
        ],
        [
            ['', '09/11/2026', '11/01/2026', '6435 - Repairs', 'The Home Depot', '3.00', '0', 'Amex', 'P1', '10/13/2026', 'AMEX', ''],
            ['', '09/11/2026', '11/01/2026', '6435 - Repairs', 'The Home Depot', '3.00', '0', 'Amex', 'P2', '10/13/2026', 'AMEX', ''],
            ['', '09/11/2026', '11/01/2026', '6435 - Repairs', 'The Home Depot', '3.01', '0', 'Amex', 'P3', '10/13/2026', 'AMEX', ''],
        ],
    )
    altered = deepcopy(report)
    for row in altered['detail_rows']:
        row['appfolio_match_status'] = 'MATCHED_CANDIDATE'
    _rehash(altered)
    confirmation = build(altered, appfolio, now='2026-11-17T01:00:00Z')
    assert all(item['confirmation_status'] == 'CANDIDATE_REVIEW_REQUIRED'
               for item in confirmation['candidate_confirmations'])
    assert all(not item['checks']['global_exclusivity']['valid'] for item in confirmation['candidate_confirmations'])


def test_keeps_ambiguous_and_no_match_separate_and_reconciles_signed_totals(tmp_path):
    report, appfolio = _match(
        tmp_path,
        [
            ['09/11/2026', 'THE HOME DEPOT HIALEAH', 'ARMANDO ARMAS', '-21062', '10.00', '', '', '', '', ''],
            ['09/11/2026', 'ACE HARDWARE', 'ARMANDO ARMAS', '-21062', '20.00', '', '', '', '', ''],
            ['09/11/2026', 'NO MATCH', 'ARMANDO ARMAS', '-21062', '-5.00', '', '', '', '', ''],
        ],
        [
            ['INV-1', '09/11/2026', '11/01/2026', '6435 - Repairs', 'The Home Depot', '10.00', '0', 'Amex', 'P1', '10/13/2026', 'AMEX', ''],
            ['INV-2', '09/11/2026', '11/01/2026', '6435 - Repairs', 'Ace Hardware', '20.00', '0', 'Amex', 'P2', '10/13/2026', 'AMEX', ''],
            ['INV-3', '09/11/2026', '11/01/2026', '6435 - Repairs', 'Ace Hardware', '20.00', '0', 'Amex', 'P3', '10/13/2026', 'AMEX', ''],
        ],
    )
    confirmation = build(report, appfolio, now='2026-11-17T01:00:00Z')
    assert confirmation['technical_outcome_totals'] == {
        'MATCHED_CANDIDATE': {'transaction_count': 1, 'amount_cents': 1000},
        'AMBIGUOUS': {'transaction_count': 1, 'amount_cents': 2000},
        'NO_MATCH': {'transaction_count': 1, 'amount_cents': -500},
    }
    assert confirmation['technical_outcome_total_cents'] == 2500
    assert confirmation['ambiguous_review_required'][0]['disposition'] == 'REVIEW_REQUIRED'
    assert confirmation['ambiguous_review_required'][0]['reason'] == 'MULTIPLE_APPFOLIO_CANDIDATES'
    assert len(confirmation['ambiguous_review_required'][0]['candidates']) == 2
    assert confirmation['no_match_not_missing_confirmed'][0]['disposition'] == 'NOT_MISSING_CONFIRMED'


def test_rejects_tampered_match_report_before_any_confirmation(tmp_path):
    report, appfolio = _match(
        tmp_path,
        [['09/11/2026', 'THE HOME DEPOT HIALEAH', 'ARMANDO ARMAS', '-21062', '10.00', '', '', '', '', '']],
        [['INV-1', '09/11/2026', '11/01/2026', '6435 - Repairs', 'The Home Depot', '10.00', '0', 'Amex', 'P1', '10/13/2026', 'AMEX', '']],
    )
    report['detail_rows'][0]['amount_cents'] = 9999
    with pytest.raises(ValueError, match='integrity hash'):
        build(report, appfolio, now='2026-11-17T01:00:00Z')
