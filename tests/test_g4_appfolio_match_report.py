import csv
import json

import pytest

from scripts.review.g4_appfolio_match_report import build, create


def _statement(path):
    path.write_text(
        '09/14/2026,ACE HDWE OF OPA LOCK,ARMANDO,-21062,10.00,,,,,\n'
        '09/01/2026,ACE HDWE OF OPA LOCK,ARMANDO,-21062,20.00,,,,,\n'
        '09/14/2026,NO MATCH,ARMANDO,-21062,30.00,,,,,\n', encoding='utf-8', newline='')
    return path


def _appfolio(path):
    with path.open('w', newline='', encoding='utf-8') as stream:
        writer = csv.writer(stream)
        writer.writerow(['Reference', 'Bill Date', 'Payee Name', 'Paid', 'Unpaid', 'Cash Account', 'Property'])
        writer.writerow(['A-1', '09/14/2026', 'ACE HDWE OF OPA LOCK', '10.00', '0', 'Amex', 'P1'])
        writer.writerow(['A-2', '09/10/2026', 'ACE HDWE OF OPA LOCK', '20.00', '0', 'Amex', 'P1'])
    return path


def test_match_report_is_read_only_complete_and_non_overwriting(tmp_path):
    statement, appfolio = _statement(tmp_path / 'statement.csv'), _appfolio(tmp_path / 'appfolio.csv')
    original = statement.read_bytes()
    report = build(statement, appfolio, now='2026-10-20T20:00:00Z')
    assert report['selected_population'] == dict(criteria='AMEX records with an empty source company field',
                                                   transaction_count=3, amount_cents=6000)
    assert report['totals_by_status'] == {
        'MATCHED_CANDIDATE': {'transaction_count': 2, 'amount_cents': 3000},
        'AMBIGUOUS': {'transaction_count': 0, 'amount_cents': 0},
        'NO_MATCH': {'transaction_count': 1, 'amount_cents': 3000},
    }
    delayed = next(row for row in report['rows'] if row['amount_cents'] == 2000)
    assert delayed['status'] == 'MATCHED_CANDIDATE'
    assert delayed['candidates'][0]['days_difference'] == 9
    assert delayed['candidates'][0]['days_difference_requires_review'] is True
    assert statement.read_bytes() == original
    output = tmp_path / 'report.json'
    created = create(statement, appfolio, output, now='2026-10-20T20:00:00Z')
    assert json.loads(output.read_text(encoding='utf-8'))['report_sha256'] == created['report_sha256']
    with pytest.raises(FileExistsError):
        create(statement, appfolio, output, now='2026-10-20T20:00:00Z')


def test_unreferenced_distributed_invoice_matches_one_exact_unique_subset(tmp_path):
    statement = (tmp_path / 'statement.csv')
    statement.write_text('09/11/2026,THE HOME DEPOT HIALEAH,RICHARD,-22045,9.01,,,,,\n',
                         encoding='utf-8', newline='')
    appfolio = tmp_path / 'appfolio.csv'
    with appfolio.open('w', newline='', encoding='utf-8') as stream:
        writer = csv.writer(stream)
        writer.writerow(['Reference', 'Bill Date', 'Due Date', 'GL Account', 'Payee Name', 'Paid', 'Unpaid',
                         'Cash Account', 'Property', 'Paid Date', 'Check #', 'Description'])
        writer.writerows([
            ['', '09/11/2026', '11/01/2026', '6435 - Repairs', 'The Home Depot', '3.00', '0', 'Amex', 'P1', '10/13/2026', 'Amex | Payment', ''],
            ['', '09/11/2026', '11/01/2026', '6435 - Repairs', 'The Home Depot', '3.00', '0', 'Amex', 'P2', '10/13/2026', 'Amex | Payment', ''],
            ['', '09/11/2026', '11/01/2026', '6435 - Repairs', 'The Home Depot', '3.01', '0', 'Amex', 'P3', '10/13/2026', 'Amex | Payment', ''],
        ])
    row = build(statement, appfolio, now='2026-10-20T20:00:00Z')['rows'][0]
    assert row['status'] == 'MATCHED_CANDIDATE'
    assert row['candidates'][0]['identity_type'] == 'unreferenced_distribution_subset'
    assert row['candidates'][0]['amount_cents'] == 901
    assert len(row['candidates'][0]['source_lines']) == 3
    assert row['candidates'][0]['date'] == '2026-10-13'
    assert row['candidates'][0]['bill_date'] == '2026-09-11'


def test_ambiguous_unreferenced_distribution_stays_review_required(tmp_path):
    statement = tmp_path / 'statement.csv'
    statement.write_text('09/11/2026,THE HOME DEPOT HIALEAH,RICHARD,-22045,5.00,,,,,\n',
                         encoding='utf-8', newline='')
    appfolio = tmp_path / 'appfolio.csv'
    with appfolio.open('w', newline='', encoding='utf-8') as stream:
        writer = csv.writer(stream)
        writer.writerow(['Reference', 'Bill Date', 'Due Date', 'GL Account', 'Payee Name', 'Paid', 'Unpaid',
                         'Cash Account', 'Property', 'Paid Date', 'Check #', 'Description'])
        writer.writerows([
            ['', '09/11/2026', '11/01/2026', '6435 - Repairs', 'The Home Depot', '5.00', '0', 'Amex', 'P1', '10/13/2026', 'Amex | Payment', ''],
            ['', '09/11/2026', '11/01/2026', '6435 - Repairs', 'The Home Depot', '5.00', '0', 'Amex', 'P2', '10/13/2026', 'Amex | Payment', ''],
        ])
    row = build(statement, appfolio, now='2026-10-20T20:00:00Z')['rows'][0]
    assert row['status'] == 'AMBIGUOUS'
    assert len(row['candidates']) == 2


def test_split_distribution_candidates_are_disjoint_across_same_vendor_and_date(tmp_path):
    statement = tmp_path / 'statement.csv'
    statement.write_text(
        '09/11/2026,THE HOME DEPOT HIALEAH,ARMANDO,-21062,18.70,,,,,\n'
        '09/11/2026,THE HOME DEPOT HIALEAH,RICHARD,-22045,929.51,,,,,\n'
        '09/11/2026,THE HOME DEPOT 251,RICHARD,-22045,211.54,,,,,\n', encoding='utf-8', newline='')
    appfolio = tmp_path / 'appfolio.csv'
    with appfolio.open('w', newline='', encoding='utf-8') as stream:
        writer = csv.writer(stream)
        writer.writerow(['Reference', 'Bill Date', 'Due Date', 'GL Account', 'Payee Name', 'Paid', 'Unpaid',
                         'Cash Account', 'Property', 'Paid Date', 'Check #', 'Description'])
        for index, amount in enumerate(['3.74'] * 5 + ['46.47'] * 9 + ['46.48'] * 11 + ['70.51'] * 2 + ['70.52']):
            writer.writerow(['', '09/11/2026', '11/01/2026', '6435 - Repairs', 'The Home Depot', amount, '0',
                             'Amex', f'P{index}', '10/13/2026', 'Amex | Payment', ''])
    rows = build(statement, appfolio, now='2026-10-20T20:00:00Z')['rows']
    assert [row['status'] for row in rows] == ['MATCHED_CANDIDATE'] * 3
    subsets = [set(row['candidates'][0]['source_lines']) for row in rows]
    assert all(left.isdisjoint(right) for index, left in enumerate(subsets) for right in subsets[index + 1:])
    assert sum(len(subset) for subset in subsets) == 28


def test_overlapping_distribution_subsets_are_ambiguous_for_every_claimant(tmp_path):
    statement = tmp_path / 'statement.csv'
    statement.write_text(
        '09/11/2026,THE HOME DEPOT HIALEAH,ARMANDO,-21062,3.00,,,,,\n'
        '09/11/2026,THE HOME DEPOT HIALEAH,RICHARD,-22045,5.00,,,,,\n', encoding='utf-8', newline='')
    appfolio = tmp_path / 'appfolio.csv'
    with appfolio.open('w', newline='', encoding='utf-8') as stream:
        writer = csv.writer(stream)
        writer.writerow(['Reference', 'Bill Date', 'Due Date', 'GL Account', 'Payee Name', 'Paid', 'Unpaid',
                         'Cash Account', 'Property', 'Paid Date', 'Check #', 'Description'])
        for index, amount in enumerate(['1.00', '2.00', '4.00']):
            writer.writerow(['', '09/11/2026', '11/01/2026', '6435 - Repairs', 'The Home Depot', amount, '0',
                             'Amex', f'P{index}', '10/13/2026', 'Amex | Payment', ''])
    rows = build(statement, appfolio, now='2026-10-20T20:00:00Z')['rows']
    assert [row['status'] for row in rows] == ['AMBIGUOUS', 'AMBIGUOUS']
    assert all(row['distribution_source_line_conflict'] for row in rows)


def test_cmm_printing_distribution_matches_the_explicit_miami_merchant_variant(tmp_path):
    statement = tmp_path / 'statement.csv'
    statement.write_text('09/11/2026,CMM PRINTING        MIAMI               FL,RICHARD,-22045,235.39,,,,,\n',
                         encoding='utf-8', newline='')
    appfolio = tmp_path / 'appfolio.csv'
    with appfolio.open('w', newline='', encoding='utf-8') as stream:
        writer = csv.writer(stream)
        writer.writerow(['Reference', 'Bill Date', 'Due Date', 'GL Account', 'Payee Name', 'Paid', 'Unpaid',
                         'Cash Account', 'Property', 'Paid Date', 'Check #', 'Description'])
        for index, amount in enumerate(['11.77'] * 19 + ['11.76']):
            writer.writerow(['', '09/11/2026', '11/01/2026', '6645 - Advertising', 'CMM Printing', amount, '0',
                             'Amex', f'P{index}', '10/13/2026', 'Amex | Payment', ''])
    row = build(statement, appfolio, now='2026-10-20T20:00:00Z')['rows'][0]
    assert row['status'] == 'MATCHED_CANDIDATE'
    assert row['candidates'][0]['amount_cents'] == 23539
    assert len(row['candidates'][0]['source_lines']) == 20
    assert row['candidates'][0]['gl_account'] == '6645 - Advertising'
