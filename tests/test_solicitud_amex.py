import json

import pytest
from openpyxl import Workbook, load_workbook

from scripts.amex_cardholder_responses import parse_response
from scripts.review import solicitud_amex as sol


def _directory(tmp_path):
    wb = Workbook(); ws = wb.active; ws.title = 'property_directory'; ws.append(['property', 'Owner'])
    for n in ('301 Sharar Ave - 301 Sharar Ave Opa Locka, FL 33054', '321 Sharar Ave - 321 Sharar Ave Opa Locka, FL 33054'):
        ws.append([n, 'Cast'])
    path = tmp_path / 'dict.xlsx'; wb.save(path)
    return path


def _run(tmp_path):
    statement = tmp_path / 'amex.csv'
    statement.write_text('Date,Merchant,Account,Amount,GL Account,Company,Status\n'
                         '10/20/2026,THE HOME DEPOT MIAMI FL,RICHARD LIBUTTI,100.00,,RAS,\n'
                         '10/21/2026,SHELL OIL,ARMANDO ARMAS,30.00,,RAS,\n'
                         '10/22/2026,LOWES,RICHARD LIBUTTI,50.00,,RAS,PAID INTO APPFOLIO\n', encoding='utf-8')
    from scripts.ingestion.amex_ledger_adapter import read_annotated_amex_csv
    import hashlib
    ctx = read_annotated_amex_csv(statement, account_ref='AMEX')['contexts']
    states = ['REVIEW_REQUIRED', 'REVIEW_REQUIRED', 'MATCHED_EXISTING']
    details = [dict(provenance_hash=c['provenance_hash'], row_number=c['row_number'], date=d, merchant_original=c['merchant'],
                    amount_cents=a, vendor_name='V', gl_account='6435: General Repairs', flags=f, eligibility_state=s)
               for c, d, a, f, s in zip(ctx, ['2026-10-20', '2026-10-21', '2026-10-22'], [10000, 3000, 5000],
                                         [['UNRESOLVED_PROPERTY'], ['DEFAULT_GL', 'UNRESOLVED_PROPERTY'], []], states)]
    root = tmp_path / 'run'; root.mkdir(exist_ok=True)
    (root / 'business_plan.json').write_text(json.dumps(dict(details=details)), encoding='utf-8')
    report = dict(run_root=str(root), statement_period=['2026-10-17', '2026-11-16'], input_fingerprint='f' * 64,
                  input_files=[dict(path=str(statement), sha256=hashlib.sha256(statement.read_bytes()).hexdigest())])
    path = tmp_path / 'report.json'; path.write_text(json.dumps(report), encoding='utf-8')
    return path


def test_generates_request_with_only_pending_items_and_menu(tmp_path, monkeypatch):
    monkeypatch.setattr(sol, 'SOLICITUDES', tmp_path / 'solicitudes'); monkeypatch.setattr(sol, 'SENT_LOG', tmp_path / 'envios.json')
    menu = tmp_path / 'menu.json'
    menu.write_text(json.dumps(dict(options=[
        dict(label='Cast Capital – 301 SHARAR AVENUE', group='Cast Capital', address='301', destination='301 Sharar Ave - 301 Sharar Ave Opa Locka, FL 33054'),
        dict(label='Cast Capital – ALL BUILDINGS', group='Cast Capital', address='ALL', destination=None,
             split_group=['301 Sharar Ave - 301 Sharar Ave Opa Locka, FL 33054', '321 Sharar Ave - 321 Sharar Ave Opa Locka, FL 33054'])])))
    out = sol.generate(_run(tmp_path), menu=menu, directory=_directory(tmp_path))
    assert out['groups'] == {'RICHARD LIBUTTI': dict(count=1, total_cents=10000), 'ARMANDO ARMAS': dict(count=1, total_cents=3000)}
    folder = tmp_path / 'solicitudes' / '20261017_20261116'
    wb = load_workbook(folder / out['file'])
    assert wb['Charges'].max_row == 3 and wb['Charges'].data_validations.dataValidation[0].formula1 == '=Properties!$A$2:$A$3'
    manifest = folder / 'listado_solicitudes.json'
    ws = wb['Charges']; ws['G2'] = 'Cast Capital – ALL BUILDINGS'; filled = tmp_path / 'resp.xlsx'; wb.save(filled)
    parsed = parse_response(filled.read_bytes(), manifest, _directory(tmp_path))
    assert [p['amount_cents'] for p in parsed['accepted'][0]['assignment']['allocations']] == [5000, 5000]
    (tmp_path / 'envios.json').write_text(json.dumps([dict(request_id='amex-20261017_20261116', status='SENT')]))
    with pytest.raises(SystemExit, match='(?i)ya se envió'):
        sol.generate(_run(tmp_path), menu=menu, directory=_directory(tmp_path))


def test_menu_destination_outside_directory_blocks(tmp_path):
    menu = tmp_path / 'menu.json'
    menu.write_text(json.dumps(dict(options=[dict(label='X', group='X', address='x', destination='Nowhere')])))
    with pytest.raises(SystemExit, match='fuera del directorio'):
        sol.load_menu(menu, _directory(tmp_path))


def test_statement_already_requested_under_other_id_blocks_regeneration(tmp_path, monkeypatch):
    monkeypatch.setattr(sol, 'SOLICITUDES', tmp_path / 'solicitudes'); monkeypatch.setattr(sol, 'SENT_LOG', tmp_path / 'envios.json')
    (tmp_path / 'envios.json').write_text(json.dumps([dict(kind='solicitud:amex-old-v4', request_id='amex-old-v4', status='SENT',
                                                            statement_period=['2026-10-17', '2026-11-16'])]))
    with pytest.raises(SystemExit, match='Ya se envió'):
        sol.generate(_run(tmp_path), menu=tmp_path / 'unused.json', directory=_directory(tmp_path))


def test_request_leaves_out_items_the_cardholder_cannot_resolve(tmp_path, monkeypatch):
    import sqlite3
    monkeypatch.setattr(sol, 'SOLICITUDES', tmp_path / 'solicitudes'); monkeypatch.setattr(sol, 'SENT_LOG', tmp_path / 'envios.json')
    report = json.loads(_run(tmp_path).read_text(encoding='utf-8'))
    plan = json.loads((tmp_path / 'run' / 'business_plan.json').read_text(encoding='utf-8'))
    db = sqlite3.connect(tmp_path / 'run' / 'ledger.db')
    db.executescript("CREATE TABLE transactions(id INTEGER, provenance_hash TEXT); CREATE TABLE allocations(id INTEGER, transaction_id INTEGER);"
                     "CREATE TABLE exceptions(allocation_id INTEGER, status TEXT, reason TEXT);")
    for n, (d, reason) in enumerate(zip(plan['details'][:2], ['INCOMPLETE_CLASSIFICATION', 'COMPENSATED_PURCHASE_CREDIT']), 1):
        db.execute('INSERT INTO transactions VALUES (?,?)', (n, d['provenance_hash'])); db.execute('INSERT INTO allocations VALUES (?,?)', (n, n))
        db.execute("INSERT INTO exceptions VALUES (?, 'PENDING', ?)", (n, reason))
    db.commit(); db.close()
    groups = sol.pending_items(report)
    assert {h: g['count'] for h, g in groups.items()} == {'RICHARD LIBUTTI': 1}
