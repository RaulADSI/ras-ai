"""Reconstrucción de facturas del vendor ledger, con trazabilidad de líneas."""
import csv
import hashlib
import io
import json
from datetime import datetime
from pathlib import Path
from scripts.persistence.ledger import parse_to_cents


def _norm(value):
    return ' '.join(value.upper().split())


def _optional_date(value, field):
    value = (value or '').strip()
    if not value:
        return None
    return datetime.strptime(value, '%m/%d/%Y').date().isoformat()


def read_appfolio_ledger(path, *, currency='USD', bank_account='Amex'):
    raw = Path(path).read_bytes()
    digest = hashlib.sha256(raw).hexdigest()
    reader = csv.DictReader(io.StringIO(raw.decode('utf-8-sig'), newline=''), strict=True)
    required = {'Reference','Bill Date','Payee Name','Paid','Unpaid','Property'}
    if not required <= set(reader.fieldnames or []):
        raise ValueError('Esquema AppFolio incompleto')
    # AppFolio exports use either Bank Account or Cash Account for the account
    # through which a bill was paid.  Prefer Bank Account when both are present
    # and record the exact source column in the audit rather than guessing.
    account_column = 'Bank Account' if 'Bank Account' in reader.fieldnames else 'Cash Account'
    if account_column not in reader.fieldnames:
        raise ValueError('Esquema AppFolio incompleto: falta Bank Account o Cash Account')
    groups, distribution_pools, ignored, invalid = {}, {}, [], []
    for row in reader:
        line = reader.line_num
        if not row.get('Bill Date','').strip() and not row.get('Payee Name','').strip():
            ignored.append(line)
            continue
        try:
            if None in row or any(row[k] is None for k in required | {account_column}):
                raise ValueError('Fila incompleta')
            day = datetime.strptime(row['Bill Date'].strip(), '%m/%d/%Y').date().isoformat()
            if not row['Payee Name'].strip():
                raise ValueError('Proveedor vacío')
            # El total original se reconstruye como pagado + pendiente, nunca solo Unpaid.
            paid = parse_to_cents(row['Paid'].strip().replace(',',''))
            unpaid = parse_to_cents(row['Unpaid'].strip().replace(',',''))
            due_date = _optional_date(row.get('Due Date', ''), 'Due Date')
            paid_date = None
            if paid != 0 and row.get('Paid Date','').strip():
                paid_date = _optional_date(row['Paid Date'], 'Paid Date')
        except ValueError as exc:
            invalid.append(dict(line=line,reason=str(exc)))
            continue
        reference = row['Reference'].strip()
        account = _norm(row[account_column])
        key = (account,_norm(row['Payee Name']),reference,day,currency)
        if not reference:
            # Fila individual, jamás agrupar todas las referencias vacías.
            key += (digest,line)
        invoice_id = 'appfolio_report_' + hashlib.sha256(json.dumps(key).encode()).hexdigest()
        item = groups.setdefault(key,dict(invoice_id=invoice_id,vendor_name=row['Payee Name'].strip(),
            date=day,currency=currency,amount_cents=0,reference=reference,bank_account=row[account_column].strip(),
            identity_type='vendor_reference_date' if reference else 'source_row',
            review_only=account != _norm(bank_account),source_file_hash=digest,source_lines=[],properties=[]))
        item.setdefault('paid_cents', 0)
        item.setdefault('unpaid_cents', 0)
        item.setdefault('payment_dates', [])
        item['paid_cents'] += paid
        item['unpaid_cents'] += unpaid
        if paid != 0:
            item['payment_dates'].append(paid_date)
        item['amount_cents'] += paid + unpaid
        item['source_lines'].append(line)
        item['properties'].append(row['Property'])
        # A blank AppFolio reference does not prove that each property row is a
        # separate invoice.  Preserve compatible split lines as a *review-only*
        # pool.  The matcher may later form a candidate only from one exact,
        # unique cent subset; the regular invoice feed stays line-based.
        if not reference and not item['review_only']:
            distribution_key = (account, _norm(row['Payee Name']), day, due_date, paid_date,
                                _norm(row.get('GL Account', '')), _norm(row.get('Check #', '')),
                                _norm(row.get('Description', '')), currency)
            pool_id = 'appfolio_distribution_pool_' + hashlib.sha256(
                json.dumps(distribution_key, separators=(',', ':')).encode()).hexdigest()
            pool = distribution_pools.setdefault(distribution_key, dict(
                pool_id=pool_id, vendor_name=row['Payee Name'].strip(), currency=currency,
                date=paid_date or day, date_basis='Paid Date' if paid_date else 'Bill Date',
                bill_date=day, due_date=due_date, bank_account=row[account_column].strip(),
                gl_account=row.get('GL Account', '').strip(), check_number=row.get('Check #', '').strip(),
                description=row.get('Description', '').strip(), source_file_hash=digest,
                line_items=[], source_lines=[], properties=[]))
            line_item = dict(line=line, amount_cents=paid + unpaid, paid_cents=paid, unpaid_cents=unpaid,
                             property=row['Property'], unit=row.get('Unit', '').strip())
            pool['line_items'].append(line_item)
            pool['source_lines'].append(line)
            pool['properties'].append(row['Property'])
    invoices = list(groups.values())
    for item in invoices:
        item['bill_date'] = item['date']
        item['date_basis'] = 'Bill Date'
        dates = set(item['payment_dates'])
        if item['unpaid_cents'] == 0 and item['paid_cents'] != 0 and len(dates) == 1 and None not in dates:
            item['date'] = next(iter(dates))
            item['date_basis'] = 'Paid Date'
    amex = [i for i in invoices if not i['review_only']]
    others = [i for i in invoices if i['review_only']]
    pools = [dict(pool, line_items=sorted(pool['line_items'], key=lambda item: item['line']),
                  source_lines=sorted(pool['source_lines']))
             for pool in distribution_pools.values()]
    return dict(invoices=amex,unreferenced_distribution_pools=sorted(pools, key=lambda item: item['pool_id']),
        other_accounts=others,invalid_rows=invalid,
        audit=dict(file_hash=digest,amount_basis='Paid + Unpaid',currency_assumption=currency,
            bank_account=bank_account,account_source_column=account_column,
            selected_lines=sum(len(i['source_lines']) for i in amex),
            referenced_invoices=sum(bool(i['reference']) for i in amex),
            unreferenced_lines=sum(not i['reference'] for i in amex),
            unreferenced_distribution_pools=len(pools),
            multiple_property_invoices=sum(len(set(i['properties']))>1 for i in amex),
            ignored_non_transaction_rows=len(ignored),invalid_rows=len(invalid)))
