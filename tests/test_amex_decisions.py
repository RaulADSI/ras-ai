import csv
import json
import pytest
from scripts.amex_decisions import (DecisionError, apply_decisions, legacy_confirmations,
                                    load_decisions)

H1, H2 = 'a' * 64, 'b' * 64


def _doc(decisions, hints=None):
    return {'schema_version': 2, 'approved_business_plan_hints': hints or [], 'decisions': decisions}


def _link(**over):
    d = {'decision_id': 'd-link', 'provenance_hash': H1, 'action': 'LINK_INVOICE',
         'match': {'amount_cents': 17684, 'date': '2026-08-11'},
         'invoice': {'reference': '81716', 'amount_cents': 17684, 'vendor_name': 'Hardware, ACE'},
         'reason': 'ok', 'reviewed_by': 'user', 'inbox_file': 'link.csv'}
    d.update(over)
    return d


def _classify(**over):
    d = {'decision_id': 'd-cls', 'provenance_hash': H2, 'action': 'CLASSIFY',
         'match': {'amount_cents': 18000, 'date': '2026-08-03', 'merchant_contains': 'MIAMI INF',
                   'property_hint': 'LRMM Supplies'},
         'correction': {'vendor_name': 'AplPay IN MIAMI INF', 'gl_account': '6461: Supplies'},
         'new_vendor_required': True, 'reason': 'ok', 'reviewed_by': 'user', 'inbox_file': 'cls.csv'}
    d.update(over)
    return d


def _detail(h, cents, date, merchant='X', vendor='V', hint='', prop='P1'):
    return dict(provenance_hash=h, amount_cents=cents, date=date, merchant_original=merchant,
                vendor_name=vendor, property_hint=hint, property_resolved=prop, cash_account='CASH')


def _write(tmp_path, doc):
    p = tmp_path / 'decisions.json'
    p.write_text(json.dumps(doc), encoding='utf-8')
    return p


@pytest.fixture
def root(tmp_path):
    (tmp_path / 'inbox').mkdir()
    return tmp_path


def _plan():
    return {'details': [_detail('z' * 64, 500, '2026-08-01'),
                        _detail(H1, 17684, '2026-08-11', merchant='ACE HDWE'),
                        _detail(H2, 18000, '2026-08-03', merchant='AplPay IN *MIAMI INFPINECREST', hint='LRMM Supplies')]}


INVOICES = [{'reference': '81716', 'amount_cents': 17684, 'vendor_name': 'Hardware, ACE', 'date': '2026-08-04', 'invoice_id': 'INV-1'}]


def test_rejects_v1_format(tmp_path):
    with pytest.raises(DecisionError, match='schema_version'):
        load_decisions(_write(tmp_path, {'17684': H1}))


@pytest.mark.parametrize('bad', [
    _link(action='EXCLUDE'), _link(provenance_hash='short'), _link(match={'amount_cents': '17684', 'date': 'x'}),
    _link(invoice={'reference': '81716', 'amount_cents': 1}), _link(inbox_file='../evil.csv'),
    _classify(correction={'vendor_name': 'x'}), _link(reason='')])
def test_rejects_invalid_decisions(tmp_path, bad):
    with pytest.raises(DecisionError):
        load_decisions(_write(tmp_path, _doc([bad])))


def test_rejects_duplicates(tmp_path):
    with pytest.raises(DecisionError, match='duplicado'):
        load_decisions(_write(tmp_path, _doc([_link(), _link(decision_id='other', inbox_file='o.csv')])))


def test_legacy_view_and_same_amount_guard(tmp_path):
    data = load_decisions(_write(tmp_path, _doc([_link(), _classify()])))
    assert legacy_confirmations(data) == {'17684': H1, '18000': H2}
    clash = _classify(match={'amount_cents': 17684, 'date': '2026-08-03'})
    with pytest.raises(DecisionError, match='mismo importe'):
        legacy_confirmations(load_decisions(_write(tmp_path, _doc([_link(), clash]))))


def test_apply_writes_inbox_and_new_vendor(root):
    data = load_decisions(_write(root, _doc([_link(), _classify()])))
    applied, skipped = apply_decisions(data, _plan(), INVOICES, root, lambda m: None)
    assert applied == ['d-link', 'd-cls'] and skipped == []
    link = list(csv.DictReader((root / 'inbox/link.csv').open(encoding='utf-8')))
    assert link[0]['allocation_id'] == '2' and json.loads(link[0]['corrected_fields_json']) == {'appfolio_invoice_id': 'INV-1'}
    cls = list(csv.DictReader((root / 'inbox/cls.csv').open(encoding='utf-8')))
    fields = json.loads(cls[0]['corrected_fields_json'])
    assert cls[0]['allocation_id'] == '3' and fields['gl_account'] == '6461: Supplies' and fields['property_code'] == 'P1'
    vendors = list(csv.DictReader((root / 'new_vendors_required.csv').open(encoding='utf-8-sig')))
    assert vendors == [dict(status='NEW_VENDOR_REQUIRED', vendor_name='AplPay IN MIAMI INF',
                            merchant_raw='AplPay IN *MIAMI INFPINECREST', property='P1', gl_account='6461: Supplies',
                            amount='180.00', date='2026-08-03', provenance_hash=H2)]


def test_no_decisions_writes_header_only(root):
    apply_decisions(load_decisions(_write(root, _doc([]))), _plan(), INVOICES, root, lambda m: None)
    assert (root / 'new_vendors_required.csv').read_text(encoding='utf-8-sig').strip().startswith('status,vendor_name')
    assert len((root / 'new_vendors_required.csv').read_text(encoding='utf-8-sig').strip().splitlines()) == 1


def test_missing_provenance_blocks(root):
    data = load_decisions(_write(root, _doc([_link(provenance_hash='c' * 64)])))
    with pytest.raises(DecisionError, match='no está en el archivo actual'):
        apply_decisions(data, _plan(), INVOICES, root, lambda m: None)
    assert not list((root / 'inbox').iterdir())


@pytest.mark.parametrize('decision', [
    _link(match={'amount_cents': 17684, 'date': '2026-08-12'}),
    _link(match={'amount_cents': 17684, 'date': '2026-08-11', 'requires_vendor_alias': True}),
    _classify(match={'amount_cents': 18000, 'date': '2026-08-03', 'property_hint': 'OTHER'})])
def test_hash_match_with_different_data_blocks(root, decision):
    with pytest.raises(DecisionError):
        apply_decisions(load_decisions(_write(root, _doc([decision]))), _plan(), INVOICES, root, lambda m: None)


@pytest.mark.parametrize('invoices', [[], INVOICES * 2,
                                      [dict(INVOICES[0], vendor_name='Other')]])
def test_invoice_must_exist_exactly_once(root, invoices):
    with pytest.raises(DecisionError, match='exactamente una vez'):
        apply_decisions(load_decisions(_write(root, _doc([_link()]))), _plan(), invoices, root, lambda m: None)


def test_cents_format():
    from scripts.amex_decisions import _cents
    assert [_cents(v) for v in (18000, 5, -1, -43142)] == ['180.00', '0.05', '-0.01', '-431.42']


def test_decision_outside_statement_period_is_skipped_not_blocking(root):
    data = load_decisions(_write(root, _doc([_link(provenance_hash='c' * 64,
                                                   match={'amount_cents': 17684, 'date': '2026-07-20'})])))
    applied, skipped = apply_decisions(data, _plan(), INVOICES, root, lambda m: None, period=('2026-08-01', '2026-08-31'))
    assert applied == [] and skipped == [{'decision_id': 'd-link', 'date': '2026-07-20', 'reason': 'NOT_IN_STATEMENT'}]


def test_decision_inside_period_with_missing_transaction_still_blocks(root):
    data = load_decisions(_write(root, _doc([_link(provenance_hash='c' * 64)])))
    with pytest.raises(DecisionError, match='no está en el archivo actual'):
        apply_decisions(data, _plan(), INVOICES, root, lambda m: None, period=('2026-08-01', '2026-08-31'))


def test_cardholder_decision_from_overlapping_statement_is_skipped(root):
    # Statements traslapados: la fecha cae en este período, pero la respuesta es de la solicitud de otro statement.
    other = _link(provenance_hash='c' * 64, evidence={'request_id': 'amex-20260809_20260915'})
    data = load_decisions(_write(root, _doc([other])))
    applied, skipped = apply_decisions(data, _plan(), INVOICES, root, lambda m: None, period=('2026-08-01', '2026-08-31'))
    assert applied == [] and skipped[0]['reason'] == 'NOT_IN_STATEMENT'
    same = _link(provenance_hash='c' * 64, evidence={'request_id': 'amex-20260801_20260831'})
    with pytest.raises(DecisionError, match='no está en el archivo actual'):
        apply_decisions(load_decisions(_write(root, _doc([same]))), _plan(), INVOICES, root, lambda m: None,
                        period=('2026-08-01', '2026-08-31'))
