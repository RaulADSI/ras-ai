import json
import sqlite3

import pytest
from openpyxl import load_workbook

from scripts import approved_pipeline as pipeline
from scripts.output.reconciliation_report import build_reconciliation_report, statement_status_column
from scripts.reconciliation.statement_matcher import near_matches


def test_several_csvs_without_selection_lists_them(tmp_path, monkeypatch):
    for name in ('a.csv', 'b.csv'):
        (tmp_path/name).write_text('x')
    monkeypatch.setattr(pipeline, 'AMEX_RAW_DIR', tmp_path)
    monkeypatch.delenv('RENTIFY_STATEMENT', raising=False)
    with pytest.raises(ValueError, match=r'Hay 2 CSV.*a\.csv; b\.csv.*--statement'):
        pipeline.select_statement()


def test_explicit_statement_and_env_variable(tmp_path, monkeypatch):
    for name in ('a.csv', 'b.csv'):
        (tmp_path/name).write_text('x')
    monkeypatch.setattr(pipeline, 'AMEX_RAW_DIR', tmp_path)
    assert pipeline.select_statement(tmp_path/'b.csv') == (tmp_path/'b.csv').resolve()
    monkeypatch.setenv('RENTIFY_STATEMENT', str(tmp_path/'a.csv'))
    assert pipeline.select_statement() == (tmp_path/'a.csv').resolve()
    with pytest.raises(ValueError, match='no encontrado'):
        pipeline.select_statement(tmp_path/'missing.csv')


def _detail(prov, amount, vendor='Hardware, ACE', merchant='ACE HDWE OF OPA LOCKA FL', date='2026-10-12'):
    return dict(provenance_hash=prov, row_number=2, date=date, amount_cents=amount, merchant_original=merchant,
                vendor_name=vendor, fractions=[])


def _appfolio(*invoices):
    return dict(invoices=[dict(invoice_id=f'i{n}', vendor_name=v, reference=r, bill_date=d, date=d, amount_cents=a,
                               source_lines=[n], properties=['P']) for n, (v, r, d, a) in enumerate(invoices, 1)],
                unreferenced_distribution_pools=[])


def test_near_matches_report_findings_only():
    details = [_detail('p1', 1723), _detail('p2', 5000, vendor='Unknown', merchant='SOMETHING ELSE')]
    app = _appfolio(('Hardware, ACE', '83069', '2026-10-13', 1878), ('Plumbing Co', 'X1', '2026-10-12', 5000))
    results = {'p1': dict(status='NO_MATCH'), 'p2': dict(status='NO_MATCH')}
    found = near_matches(details, app, results)
    assert [f['kind'] for f in found['p1']] == ['SAME_VENDOR_DATE_AMOUNT_DIFFERS']
    assert found['p1'][0]['difference_cents'] == 155
    assert [f['kind'] for f in found['p2']] == ['SAME_AMOUNT_DATE_OTHER_VENDOR']
    assert results == {'p1': dict(status='NO_MATCH'), 'p2': dict(status='NO_MATCH')}


def test_near_matches_ignore_matched_and_flag_invoice_used_elsewhere():
    from scripts.reconciliation.statement_matcher import document_key
    details = [_detail('p1', 1878), _detail('p2', 1878, date='2026-10-13')]
    app = _appfolio(('Hardware, ACE', '83069', '2026-10-13', 1878))
    key = document_key('Hardware, ACE', '83069', '2026-10-13', 1878)
    found = near_matches(details, app, {'p1': dict(status='MATCHED'), 'p2': dict(status='NO_MATCH')}, exclude_documents={key})
    assert 'p1' not in found
    assert [f['kind'] for f in found['p2']] == ['INVOICE_USED_BY_OTHER_BATCH']


def test_report_totals_holders_and_status_contrast(tmp_path):
    statement = tmp_path/'s.csv'
    statement.write_text('Date,Merchant,Account,Amount,GL Account,Company,Status\n'
                         '9/9/2026,A,ANA,10.00,,RAS,PAID INTO APPFOLIO\n9/10/2026,B,LUIS,5.00,,RAS,\n')
    assert statement_status_column(statement) == {2: 'PAID INTO APPFOLIO', 3: ''}
    db = tmp_path/'ledger.db'
    conn = sqlite3.connect(db)
    conn.executescript("CREATE TABLE transactions(id INTEGER, provenance_hash TEXT);"
                       "CREATE TABLE allocations(id INTEGER, transaction_id INTEGER);"
                       "CREATE TABLE invoice_matches(allocation_id INTEGER, match_details_json TEXT);"
                       "CREATE TABLE exceptions(allocation_id INTEGER, status TEXT, reason TEXT);"
                       "INSERT INTO transactions VALUES (1,'h1'),(2,'h2');"
                       "INSERT INTO allocations VALUES (1,1),(2,2),(3,2);"
                       "INSERT INTO exceptions VALUES (3,'PENDING','NO_APPFOLIO_MATCH');")
    conn.execute('INSERT INTO invoice_matches VALUES (1,?)', (json.dumps(dict(method='individual', vendor_original='A', bill_date='2026-09-09', document_amount_cents=1000)),))
    conn.commit(); conn.close()
    plan = dict(details=[dict(provenance_hash='h1', row_number=2, date='2026-09-09', amount_cents=1000, merchant_original='A', eligibility_state='MATCHED_EXISTING'),
                         dict(provenance_hash='h2', row_number=3, date='2026-09-10', amount_cents=500, merchant_original='B', eligibility_state='REVIEW_REQUIRED')])
    contexts = [dict(provenance_hash='h1', account_holder='ANA'), dict(provenance_hash='h2', account_holder='LUIS')]
    out = build_reconciliation_report(plan, contexts, {}, db, statement, tmp_path/'r.xlsx', period=('2026-09-09', '2026-09-10'))
    assert out['has_status'] and out['transactions'] == 2
    wb = load_workbook(tmp_path/'r.xlsx')
    rows = list(wb['Detalle'].iter_rows(min_row=2, values_only=True))
    assert rows[0][9] == 'Registrado en AppFolio' and rows[0][18] == 'Coincide'
    assert rows[1][17] == 'NO_APPFOLIO_MATCH' and rows[1][18] == 'Coincide'
    assert [r[0] for r in wb['Por titular'].iter_rows(min_row=2, values_only=True)] == ['ANA', 'LUIS', 'Total']


def test_report_flags_linked_but_unpaid_appfolio_bill(tmp_path):
    statement = tmp_path / 's.csv'
    statement.write_text('Date,Merchant,Account,Amount,GL Account,Company,Status\n9/29/2026,AFFORDABLEHOUSING,ANA,119.00,,RAS,\n')
    db = tmp_path / 'ledger.db'
    conn = sqlite3.connect(db)
    conn.executescript("CREATE TABLE transactions(id INTEGER, provenance_hash TEXT); CREATE TABLE allocations(id INTEGER, transaction_id INTEGER);"
                       "CREATE TABLE invoice_matches(allocation_id INTEGER, match_details_json TEXT);"
                       "CREATE TABLE exceptions(allocation_id INTEGER, status TEXT, reason TEXT);"
                       "INSERT INTO transactions VALUES (1,'h1'); INSERT INTO allocations VALUES (1,1);")
    conn.execute('INSERT INTO invoice_matches VALUES (1,?)', (json.dumps(dict(method='individual', appfolio_paid_cents=0, appfolio_unpaid_cents=11900)),))
    conn.commit(); conn.close()
    plan = dict(details=[dict(provenance_hash='h1', row_number=2, date='2026-09-29', amount_cents=11900, merchant_original='AFFORDABLEHOUSING',
                              eligibility_state='MATCHED_EXISTING')])
    build_reconciliation_report(plan, [dict(provenance_hash='h1', account_holder='ANA')], {}, db, statement, tmp_path / 'r.xlsx')
    row = list(load_workbook(tmp_path / 'r.xlsx')['Detalle'].iter_rows(min_row=2, values_only=True))[0]
    assert row[9] == 'Registrado en AppFolio, sin pago Amex'


def test_report_separates_compensated_pairs_from_pending(tmp_path):
    statement = tmp_path / 's.csv'
    statement.write_text('Date,Merchant,Account,Amount,GL Account,Company\n10/21/2026,LRC,ANA,200.00,,RAS\n'
                         '10/21/2026,LRC,ANA,-200.00,,RAS\n10/29/2026,AFFORDABLEHOUSING,ANA,119.00,,RAS\n')
    db = tmp_path / 'ledger.db'
    conn = sqlite3.connect(db)
    conn.executescript("CREATE TABLE transactions(id INTEGER, provenance_hash TEXT); CREATE TABLE allocations(id INTEGER, transaction_id INTEGER);"
                       "CREATE TABLE invoice_matches(allocation_id INTEGER, match_details_json TEXT);"
                       "CREATE TABLE exceptions(allocation_id INTEGER, status TEXT, reason TEXT);"
                       "INSERT INTO transactions VALUES (1,'h1'),(2,'h2'),(3,'h3'); INSERT INTO allocations VALUES (1,1),(2,2),(3,3);"
                       "INSERT INTO exceptions VALUES (1,'PENDING','COMPENSATED_PURCHASE_CREDIT'),(2,'PENDING','COMPENSATED_PURCHASE_CREDIT'),"
                       "(3,'PENDING','AMBIGUOUS_APPFOLIO_MATCH');")
    conn.commit(); conn.close()
    plan = dict(details=[dict(provenance_hash=h, row_number=n, date='2026-10-21', amount_cents=a, merchant_original='X', eligibility_state='REVIEW_REQUIRED')
                         for h, n, a in [('h1', 2, 20000), ('h2', 3, -20000), ('h3', 4, 11900)]])
    build_reconciliation_report(plan, [dict(provenance_hash=h, account_holder='ANA') for h in ('h1', 'h2', 'h3')], {}, db, statement, tmp_path / 'r.xlsx')
    wb = load_workbook(tmp_path / 'r.xlsx')
    labels = [r[9] for r in wb['Detalle'].iter_rows(min_row=2, values_only=True)]
    assert labels == ['Compensado: cargo y devolución (sin registro)'] * 2 + ['Pendiente de registro / revisión']
    assert 'Compensado: cargo y devolución (sin registro)' in [r[0] for r in wb['Resumen'].iter_rows(values_only=True)]
