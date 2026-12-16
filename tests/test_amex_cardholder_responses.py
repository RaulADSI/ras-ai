import csv
import io
import json
import sqlite3

import pytest

from scripts import amex_cardholder_responses as cr
from scripts import batch_registry
from scripts.amex_decisions import DecisionError, apply_decisions, load_decisions, property_assignments

PROV = 'a' * 64
PROV2 = 'b' * 64


def _manifest(tmp_path):
    items = [dict(id='R2-aaaaaa', row=2, date='2026-09-17', merchant='THE HOME DEPOT 209 HIALEAH FL', amount=61123, need=['Property'],
                  prov=PROV, merchant_original='THE HOME DEPOT 209  HIALEAH FL', vendor_name='The Home Depot', gl_account='6435: General Repairs', needs_gl=False),
             dict(id='R3-bbbbbb', row=3, date='2026-09-18', merchant='NESPRESSO USA', amount=5500, need=['Property', 'Purpose'],
                  prov=PROV2, merchant_original='NESPRESSO USA', vendor_name='NESPRESSO USA', gl_account='6435: General Repairs', needs_gl=True)]
    m = {'ARMANDO ARMAS': dict(count=2, total_cents=66623, items=items), '_properties': {'P01': 'Prop One', 'P02': 'Prop Two'},
         '_request_id': 'req-v1'}
    path = tmp_path / 'listado.json'
    path.write_text(json.dumps(m), encoding='utf-8')
    return path


def _response(tmp_path, rows, name='resp.csv'):
    buf = io.StringIO(); w = csv.writer(buf); w.writerow(cr.HEADER)
    for r in rows:
        w.writerow(r)
    path = tmp_path / name
    path.write_text(buf.getvalue(), encoding='utf-8-sig')
    return path


def _row(id_, date, merchant, amount, code='', purpose='', split='', notes=''):
    return [id_, 'Armando Armas', date, merchant, amount, 'Property', code, purpose, split, notes]


def _directory(tmp_path, names=('Prop One', 'Prop Two 33167', 'Prop Three')):
    from openpyxl import Workbook
    wb = Workbook(); ws = wb.active; ws.title = 'property_directory'; ws.append(['property', 'Owner(s) - Phone Numbers'])
    for n in names:
        ws.append([n, 'Owner'])
    path = tmp_path / 'dictionary.xlsx'; wb.save(path)
    return path


def _decisions(tmp_path):
    path = tmp_path / 'decisions.json'
    path.write_text(json.dumps(dict(schema_version=2, decisions=[])), encoding='utf-8')
    return path


def test_validation_rejects_bad_rows_and_keeps_blank_pending(tmp_path):
    m = _manifest(tmp_path)
    resp = _response(tmp_path, [_row('R2-aaaaaa', '2026-09-17', 'THE HOME DEPOT 209 HIALEAH FL', '611.24', code='P01'),
                                _row('R3-bbbbbb', '2026-09-18', 'NESPRESSO USA', '55.00', code='P02'),
                                _row('R9-zzzzzz', '2026-09-18', 'X', '1.00', code='P01')])
    out = cr.parse_response(resp.read_bytes(), m)
    assert out['accepted'] == []
    errors = {r['id']: r['errors'] for r in out['rejected']}
    assert errors['R2-aaaaaa'] == ['Importe modificado']
    assert errors['R3-bbbbbb'] == ['Falta el propósito de la compra']
    assert errors['R9-zzzzzz'] == ['ID no pertenece a la solicitud']
    resp = _response(tmp_path, [_row('R2-aaaaaa', '2026-09-17', 'THE HOME DEPOT 209 HIALEAH FL', '611.23', split='P01=600; P02=11.24')])
    assert cr.parse_response(resp.read_bytes(), m)['rejected'][0]['errors'] == ['El reparto debe tener al menos dos propiedades distintas y sumar el importe']


def test_intake_is_proposed_idempotent_and_approval_requires_gl(tmp_path):
    m, dec = _manifest(tmp_path), _decisions(tmp_path)
    resp = _response(tmp_path, [_row('R2-aaaaaa', '2026-09-17', 'THE HOME DEPOT 209 HIALEAH FL', '611.23', split='P01=600.00; P02=11.23'),
                                _row('R3-bbbbbb', '2026-09-18', 'NESPRESSO USA', '55.00', code='P02', purpose='coffee for office')])
    first = cr.intake(resp, m, responder='Richard', decisions_path=dec)
    assert sorted(first['accepted']) == ['R2-aaaaaa', 'R3-bbbbbb']
    again = cr.intake(resp, m, responder='Richard', decisions_path=dec)
    assert again['accepted'] == [] and sorted(again['unchanged']) == ['R2-aaaaaa', 'R3-bbbbbb']
    data = load_decisions(dec)
    assert {d['approval']['status'] for d in data['decisions']} == {'PROPOSED'}
    nes = [d for d in data['decisions'] if d['provenance_hash'] == PROV2][0]
    assert nes['correction']['gl_account'] == '' and nes['evidence']['purpose'] == 'coffee for office'
    dirx = _directory(tmp_path)
    with pytest.raises(DecisionError, match='GL'):
        cr.approve(['R3-bbbbbb'], by='Contabilidad', decisions_path=dec, directory=dirx)
    assert cr.approve(['R3-bbbbbb'], by='Contabilidad', gl='6460: Office Supplies', decisions_path=dec, directory=dirx) == ['R3-bbbbbb']
    approved = [d for d in load_decisions(dec)['decisions'] if d['provenance_hash'] == PROV2][0]
    # P02 'Prop Two' se registra contra su destino canónico; la evidencia conserva el código respondido.
    assert approved['correction']['property_code'] == 'Prop Two 33167'
    assert approved['destination_resolution']['parts'] == [dict(answered='Prop Two', destination='Prop Two 33167', method='zip_variant_alias')]
    assert approved['evidence']['property_code_answered'] == 'P02'
    assert cr.intake(resp, m, responder='Richard', decisions_path=dec)['unchanged'] == ['R2-aaaaaa', 'R3-bbbbbb']
    changed = _response(tmp_path, [_row('R3-bbbbbb', '2026-09-18', 'NESPRESSO USA', '55.00', code='P01', purpose='coffee')], 'resp2.csv')
    assert cr.intake(changed, m, responder='Richard', decisions_path=dec)['conflicts'][0]['id'] == 'R3-bbbbbb'


def test_only_approved_decisions_apply_and_assign_property_or_split(tmp_path):
    m, dec = _manifest(tmp_path), _decisions(tmp_path)
    resp = _response(tmp_path, [_row('R2-aaaaaa', '2026-09-17', 'THE HOME DEPOT 209 HIALEAH FL', '611.23', split='P01=600.00; P02=11.23'),
                                _row('R3-bbbbbb', '2026-09-18', 'NESPRESSO USA', '55.00', code='P02', purpose='coffee')])
    cr.intake(resp, m, responder='Richard', decisions_path=dec)
    plan = dict(details=[dict(provenance_hash=PROV, amount_cents=61123, date='2026-09-17', merchant_original='THE HOME DEPOT 209  HIALEAH FL',
                              vendor_name='The Home Depot', property_hint='RAS', property_resolved='REVISAR PROP: RAS', cash_account='1170: Amex',
                              gl_account='6435: General Repairs', flags=['UNRESOLVED_PROPERTY'], fractions=[dict(property_code='REVISAR PROP: RAS', amount_cents=61123)]),
                         dict(provenance_hash=PROV2, amount_cents=5500, date='2026-09-18', merchant_original='NESPRESSO USA',
                              vendor_name='NESPRESSO USA', property_hint='RAS', property_resolved='REVISAR PROP: RAS', cash_account='1170: Amex',
                              gl_account='6435: General Repairs', flags=['UNRESOLVED_PROPERTY'], fractions=[dict(property_code='REVISAR PROP: RAS', amount_cents=5500)])])
    (tmp_path / 'inbox').mkdir()
    applied, skipped = apply_decisions(load_decisions(dec), plan, [], tmp_path, lambda m: None, period=('2026-09-09', '2026-10-16'))
    assert applied == [] and {s['reason'] for s in skipped} == {'AWAITING_ACCOUNTING_REVIEW'}
    cr.approve(['R2-aaaaaa'], by='Contabilidad', decisions_path=dec, directory=_directory(tmp_path))
    data = load_decisions(dec)
    applied, skipped = apply_decisions(data, plan, [], tmp_path, lambda m: None, period=('2026-09-09', '2026-10-16'))
    assert applied == ['cardholder-req-v1-R2-aaaaaa'] and not list((tmp_path / 'inbox').iterdir())
    plans = property_assignments(data, applied, plan)
    assert plans[0]['fractions'] == [dict(property_code='Prop One', amount_cents=60000), dict(property_code='Prop Two 33167', amount_cents=1123)]
    assert plans[0]['flags'] == []
    invoice = dict(amount_cents=61123, date='2026-09-17', bill_date='2026-09-17', properties=['Prop Two 33167'], vendor_name='X', reference='1', source_lines=[5])
    applied, skipped = apply_decisions(data, plan, [invoice], tmp_path, lambda m: None, period=('2026-09-09', '2026-10-16'))
    assert applied == [] and 'CONFLICTS_WITH_APPFOLIO' in {s['reason'] for s in skipped}


def test_same_statement_reprocess_replaces_only_batches_without_exports(tmp_path):
    conn = sqlite3.connect(':memory:'); batch_registry.initialize(conn)
    root = tmp_path / 'old'; root.mkdir()
    conn.execute("INSERT INTO statement_batches(fingerprint,statement_sha256,statement_name,root,status,created_at) VALUES ('old','s','x',?, 'PENDING','t')", (str(root),))
    assert batch_registry.check_new_statement(conn, fingerprint='new', statement_sha256='s', period=('a', 'b')) == ['old']
    db = sqlite3.connect(root / 'ledger.db'); db.execute('CREATE TABLE export_items(id INTEGER)'); db.execute('INSERT INTO export_items VALUES (1)'); db.commit(); db.close()
    with pytest.raises(batch_registry.BatchBlocked):
        batch_registry.check_new_statement(conn, fingerprint='new', statement_sha256='s', period=('a', 'b'))


def test_approval_blocks_invalid_destination_and_records_accounting_correction(tmp_path):
    m, dec = _manifest(tmp_path), _decisions(tmp_path)
    resp = _response(tmp_path, [_row('R2-aaaaaa', '2026-09-17', 'THE HOME DEPOT 209 HIALEAH FL', '611.23', code='P01')])
    cr.intake(resp, m, responder='Richard', decisions_path=dec)
    dirx = _directory(tmp_path, names=('Prop Two 33167', 'Prop Three'))
    assert cr.pending_review(dec, directory=dirx)[0]['destination_check'] == ['INVÁLIDO: requiere --property']
    with pytest.raises(DecisionError, match='no es un destino AppFolio válido'):
        cr.approve(['R2-aaaaaa'], by='Contabilidad', decisions_path=dec, directory=dirx)
    with pytest.raises(DecisionError, match='no está en el directorio'):
        cr.approve(['R2-aaaaaa'], by='Contabilidad', property_name='Prop Nine', decisions_path=dec, directory=dirx)
    cr.approve(['R2-aaaaaa'], by='Contabilidad', property_name='Prop Three', decisions_path=dec, directory=dirx)
    d = load_decisions(dec)['decisions'][0]
    assert d['correction']['property_code'] == 'Prop Three'
    assert d['destination_resolution']['parts'][0] == dict(answered='Prop One', destination='Prop Three', method='accounting_correction', by='Contabilidad')


def _text_manifest(tmp_path):
    path = _manifest(tmp_path)
    m = json.loads(path.read_text(encoding='utf-8'))
    m.pop('_properties'); m['_answer_format'] = 'natural_language'; m['_request_id'] = 'req-v3'
    path.write_text(json.dumps(m), encoding='utf-8')
    return path


def _text_response(tmp_path, rows):
    buf = io.StringIO(); w = csv.writer(buf); w.writerow(cr.HEADER_TEXT)
    for r in rows:
        w.writerow(r)
    path = tmp_path / 'resp_text.csv'; path.write_text(buf.getvalue(), encoding='utf-8-sig')
    return path


def test_natural_language_answers_resolve_only_unambiguous_destinations(tmp_path):
    m, dec = _text_manifest(tmp_path), _decisions(tmp_path)
    dirx = _directory(tmp_path, names=('361 Sharar Ave - 361 Sharar Ave Opa Locka, FL 33054', '381 Sharar Ave - 381 Sharar Ave Opa Locka, FL 33054'))
    resp = _text_response(tmp_path, [
        ['R2-aaaaaa', 'Armando Armas', '2026-09-17', 'THE HOME DEPOT 209 HIALEAH FL', '611.23', 'Property / address', '361 sharar', 'Unit 4', '', '', ''],
        ['R3-bbbbbb', 'Armando Armas', '2026-09-18', 'NESPRESSO USA', '55.00', 'Property / address', 'Sharar', '', 'coffee', '', '']])
    out = cr.intake(resp, m, responder='Richard', decisions_path=dec, directory=dirx)
    assert sorted(out['accepted']) == ['R2-aaaaaa', 'R3-bbbbbb']
    by = {d['provenance_hash']: d for d in load_decisions(dec)['decisions']}
    assert by[PROV]['correction']['property_code'] == '361 Sharar Ave - 361 Sharar Ave Opa Locka, FL 33054'
    assert by[PROV]['evidence']['property_code_answered'] == '361 sharar' and by[PROV]['evidence']['unit'] == 'Unit 4'
    assert by[PROV2]['evidence']['property_match'][0]['match'] == 'ambiguous'
    with pytest.raises(DecisionError, match='no es un destino AppFolio válido'):
        cr.approve(['R3-bbbbbb'], by='Contabilidad', gl='6460: Office', decisions_path=dec, directory=dirx)
    cr.approve(['R3-bbbbbb'], by='Contabilidad', gl='6460: Office', property_name='381 Sharar Ave - 381 Sharar Ave Opa Locka, FL 33054',
               decisions_path=dec, directory=dirx)
    split = _text_response(tmp_path, [['R2-aaaaaa', 'Armando Armas', '2026-09-17', 'THE HOME DEPOT 209 HIALEAH FL', '611.23', 'Property / address',
                                       '', '', '', '361 Sharar = 600.00; 381 Sharar = 11.23', '']])
    parsed = cr.parse_response(split.read_bytes(), m, dirx)
    assert [p['amount_cents'] for p in parsed['accepted'][0]['assignment']['allocations']] == [60000, 1123]


def test_dropdown_workbook_answers_map_options_to_destinations(tmp_path):
    from openpyxl import Workbook
    path = _manifest(tmp_path)
    m = json.loads(path.read_text(encoding='utf-8'))
    m.pop('_properties'); m.update(_answer_format='dropdown', _request_id='req-v4', _options={
        'Cast Capital – 361 SHARAR AVENUE': dict(group='Cast Capital', address='361 SHARAR AVENUE', destination='361 Sharar Ave - 361 Sharar Ave Opa Locka, FL 33054', unit=''),
        'Miami Shores Villas – 1270 NE 105 STREET': dict(group='Miami Shores Villas', address='1270 NE 105 STREET', destination=None, unit='')})
    path.write_text(json.dumps(m), encoding='utf-8')
    wb = Workbook(); ws = wb.active; ws.title = 'Charges'; ws.append(cr.HEADER_DROPDOWN)
    ws.append(['R2-aaaaaa', 'Armando Armas', '2026-09-17', 'THE HOME DEPOT 209 HIALEAH FL', 611.23, 'Property', 'Cast Capital – 361 SHARAR AVENUE', '4', '', '', ''])
    ws.append(['R3-bbbbbb', 'Armando Armas', '2026-09-18', 'NESPRESSO USA', 55.0, 'Property', 'Miami Shores Villas – 1270 NE 105 STREET', '', 'coffee', '', ''])
    resp = tmp_path / 'resp.xlsx'; wb.save(resp)
    dirx = _directory(tmp_path, names=('361 Sharar Ave - 361 Sharar Ave Opa Locka, FL 33054',))
    parsed = cr.parse_response(resp.read_bytes(), path, dirx)
    by = {e['id']: e for e in parsed['accepted']}
    assert by['R2-aaaaaa']['assignment']['property_code'] == '361 Sharar Ave - 361 Sharar Ave Opa Locka, FL 33054' and by['R2-aaaaaa']['unit'] == '4'
    assert by['R3-bbbbbb']['assignment']['match'] == 'not_found'


def test_equal_split_keeps_total_and_sign():
    parts = cr.equal_split(61123, ['A', 'B', 'C', 'D', 'E'])
    assert [p['amount_cents'] for p in parts] == [12225, 12225, 12225, 12224, 12224]
    assert sum(p['amount_cents'] for p in cr.equal_split(-1001, ['A', 'B', 'C'])) == -1001


def test_same_workbook_returned_in_waves_adds_new_rows_only(tmp_path):
    m, dec = _manifest(tmp_path), _decisions(tmp_path)
    first = _response(tmp_path, [_row('R2-aaaaaa', '2026-09-17', 'THE HOME DEPOT 209 HIALEAH FL', '611.23', code='P01'),
                                 _row('R3-bbbbbb', '2026-09-18', 'NESPRESSO USA', '55.00')], 'ola1.csv')
    assert cr.intake(first, m, responder='Richard', decisions_path=dec)['accepted'] == ['R2-aaaaaa']
    second = _response(tmp_path, [_row('R2-aaaaaa', '2026-09-17', 'THE HOME DEPOT 209 HIALEAH FL', '611.23', code='P01'),
                                  _row('R3-bbbbbb', '2026-09-18', 'NESPRESSO USA', '55.00', code='P02', purpose='coffee')], 'ola2.csv')
    out = cr.intake(second, m, responder='Richard', decisions_path=dec)
    assert out['accepted'] == ['R3-bbbbbb'] and out['unchanged'] == ['R2-aaaaaa']
    assert len(load_decisions(dec)['decisions']) == 2
