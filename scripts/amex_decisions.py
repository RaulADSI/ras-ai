"""Decisiones AMEX confirmadas por el usuario, cargadas desde archivo.

Reemplaza las decisiones que antes estaban escritas en approved_pipeline.py.
Cada decisión se vincula por provenance_hash exacto y, además, se verifica
contra los campos descriptivos registrados (importe, fecha, comercio). Nada se
infiere: si una decisión no encuentra exactamente una transacción, o su factura
no existe exactamente una vez en el Vendor Ledger, el pipeline se detiene.
"""
import csv
import json
from pathlib import Path

SCHEMA_VERSION = 2
ACTIONS = ('LINK_INVOICE', 'CLASSIFY')
INBOX_FIELDS = ['decision_id', 'exception_id', 'allocation_id', 'action',
                'corrected_fields_json', 'reason', 'reviewed_by', 'exception_version']
NEW_VENDOR_FIELDS = ['status', 'vendor_name', 'merchant_raw', 'property', 'gl_account',
                     'amount', 'date', 'provenance_hash']


class DecisionError(ValueError):
    pass


def load_decisions(path):
    data = json.loads(Path(path).read_text(encoding='utf-8'))
    if not isinstance(data, dict) or data.get('schema_version') != SCHEMA_VERSION:
        raise DecisionError(f'{Path(path).name}: se requiere schema_version {SCHEMA_VERSION}')
    decisions = data.get('decisions')
    if not isinstance(decisions, list):
        raise DecisionError('decisions debe ser una lista')
    hints = data.get('approved_business_plan_hints', [])
    if not isinstance(hints, list) or not all(isinstance(h, str) and h for h in hints):
        raise DecisionError('approved_business_plan_hints debe ser una lista de textos')
    seen_ids, seen_hashes, seen_files = set(), set(), set()
    for d in decisions:
        for key in ('decision_id', 'provenance_hash', 'action', 'match', 'reason', 'reviewed_by', 'inbox_file'):
            if not d.get(key):
                raise DecisionError(f'Decisión sin {key}: {d.get("decision_id")}')
        if d['action'] not in ACTIONS:
            raise DecisionError(f'{d["decision_id"]}: acción no permitida {d["action"]}')
        if len(d['provenance_hash']) != 64:
            raise DecisionError(f'{d["decision_id"]}: provenance_hash inválido')
        match = d['match']
        if type(match.get('amount_cents')) is not int or not match.get('date'):
            raise DecisionError(f'{d["decision_id"]}: match requiere amount_cents entero y date')
        if d['action'] == 'LINK_INVOICE':
            inv = d.get('invoice') or {}
            if not inv.get('reference') or type(inv.get('amount_cents')) is not int:
                raise DecisionError(f'{d["decision_id"]}: LINK_INVOICE requiere invoice.reference y amount_cents')
            if inv['amount_cents'] != match['amount_cents']:
                raise DecisionError(f'{d["decision_id"]}: el importe de la factura difiere del cargo')
        else:
            corr = d.get('correction') or {}
            if not corr.get('vendor_name') or not corr.get('gl_account'):
                raise DecisionError(f'{d["decision_id"]}: CLASSIFY requiere correction.vendor_name y gl_account')
        name = Path(d['inbox_file']).name
        if name != d['inbox_file'] or not name.endswith('.csv'):
            raise DecisionError(f'{d["decision_id"]}: inbox_file debe ser un nombre .csv simple')
        for value, seen, label in ((d['decision_id'], seen_ids, 'decision_id'),
                                   (d['provenance_hash'], seen_hashes, 'provenance_hash'),
                                   (name, seen_files, 'inbox_file')):
            if value in seen:
                raise DecisionError(f'{label} duplicado: {value}')
            seen.add(value)
    return data


def legacy_confirmations(data):
    """Forma {importe: hash} que consumen seed_pending y la verificación previa."""
    out = {}
    for d in data['decisions']:
        key = str(d['match']['amount_cents'])
        if key in out:
            raise DecisionError(f'Dos decisiones con el mismo importe {key}: el registro de recuperación no puede distinguirlas')
        out[key] = d['provenance_hash']
    return out


def _matches(detail, match, lookup_vendor_alias):
    if detail['amount_cents'] != match['amount_cents'] or detail['date'] != match['date']:
        return False
    if 'merchant_contains' in match and match['merchant_contains'] not in detail['merchant_original']:
        return False
    if 'vendor_name' in match and detail['vendor_name'] != match['vendor_name']:
        return False
    if match.get('requires_vendor_alias') and not lookup_vendor_alias(detail['merchant_original']):
        return False
    return True


def _cents(value):
    sign = '-' if value < 0 else ''
    value = abs(value)
    return f'{sign}{value // 100}.{value % 100:02d}'


def appfolio_conflict(detail, invoices, property_code):
    """Factura Amex existente con el mismo importe, fecha y propiedad, sea cual sea el proveedor."""
    return [i for i in invoices if i['amount_cents'] == detail['amount_cents']
            and (i.get('bill_date') or i['date']) == detail['date'] and property_code in i['properties']]


def apply_decisions(data, plan, invoices, root, lookup_vendor_alias, period=None):
    """Escribe los CSV de inbox y new_vendors_required.csv.

    period=(inicio, fin) del statement: una decisión cuya fecha queda fuera no
    pertenece a este statement; se omite y no bloquea. Dentro del período, una
    decisión que no encuentra su transacción detiene el pipeline.
    Devuelve (aplicadas, omitidas).
    """
    root = Path(root)
    new_vendor_rows, applied, skipped = [], [], []
    for d in data['decisions']:
        match = d['match']
        if period and not (period[0] <= match['date'] <= period[1]):
            skipped.append(dict(decision_id=d['decision_id'], date=match['date'], reason='NOT_IN_STATEMENT'))
            continue
        found = [(i, det) for i, det in enumerate(plan['details'], 1)
                 if det['provenance_hash'] == d['provenance_hash']]
        if len(found) != 1:
            raise DecisionError(f'{d["decision_id"]}: la transacción confirmada no está en el archivo actual; requiere revisión')
        allocation_id, detail = found[0]
        if not _matches(detail, match, lookup_vendor_alias):
            raise DecisionError(f'{d["decision_id"]}: la transacción no coincide con los datos confirmados')
        if 'property_hint' in match and detail['property_hint'] != match['property_hint']:
            raise DecisionError(f'{d["decision_id"]}: property_hint distinto al confirmado')
        if d['action'] == 'LINK_INVOICE':
            inv = d['invoice']
            cand = [x for x in invoices if x['reference'] == inv['reference'] and x['amount_cents'] == inv['amount_cents']
                    and ('vendor_name' not in inv or x['vendor_name'] == inv['vendor_name'])
                    and ('date' not in inv or x['date'] == inv['date'])]
            if len(cand) != 1:
                raise DecisionError(f'{d["decision_id"]}: la factura {inv["reference"]} no aparece exactamente una vez en el Vendor Ledger')
            corrected = {'appfolio_invoice_id': cand[0]['invoice_id']}
        else:
            corr = d['correction']
            conflict = appfolio_conflict(detail, invoices, detail['property_resolved'])
            if conflict:
                # Una decisión de importar no se aplica si AppFolio ya muestra ese gasto: quedaría duplicado.
                skipped.append(dict(decision_id=d['decision_id'], date=match['date'], reason='CONFLICTS_WITH_APPFOLIO',
                                    evidence=[dict(vendor=i['vendor_name'], reference=i['reference'], bill_date=i.get('bill_date') or i['date'],
                                                   amount_cents=i['amount_cents'], source_lines=i['source_lines']) for i in conflict]))
                continue
            corrected = dict(property_code=detail['property_resolved'], vendor_name=corr['vendor_name'],
                             gl_account=corr['gl_account'], cash_account=detail['cash_account'],
                             description=detail['merchant_original'])
            if d.get('new_vendor_required'):
                new_vendor_rows.append(dict(status='NEW_VENDOR_REQUIRED', vendor_name=corr['vendor_name'],
                                            merchant_raw=detail['merchant_original'], property=corrected['property_code'],
                                            gl_account=corr['gl_account'], amount=_cents(detail['amount_cents']),
                                            date=detail['date'], provenance_hash=detail['provenance_hash']))
        with (root/'inbox'/d['inbox_file']).open('w', newline='', encoding='utf-8') as f:
            writer = csv.DictWriter(f, fieldnames=INBOX_FIELDS)
            writer.writeheader()
            writer.writerow(dict(decision_id=d['decision_id'], exception_id=f'reconciliation_{allocation_id}',
                                 allocation_id=allocation_id, action=d['action'],
                                 corrected_fields_json=json.dumps(corrected), reason=d['reason'],
                                 reviewed_by=d['reviewed_by'], exception_version=1))
        applied.append(d['decision_id'])
    with (root/'new_vendors_required.csv').open('w', newline='', encoding='utf-8-sig') as f:
        writer = csv.DictWriter(f, fieldnames=NEW_VENDOR_FIELDS)
        writer.writeheader()
        writer.writerows(new_vendor_rows)
    return applied, skipped
