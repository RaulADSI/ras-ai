"""Adaptador del CSV AMEX anotado: conserva posiciones y nunca infiere cuentas."""
import csv
import hashlib
import io
import re
from datetime import datetime
from pathlib import Path

from scripts.persistence.ledger import calculate_provenance_hash, parse_to_cents


ANNOTATED_HEADER = ['', '', '', '', 'Company', 'GL', '', '', '']
AMEX_CURRENCY = 'USD'


def _amex_currency(currency):
    """Apply the controlled AMEX currency policy.

    AMEX source extracts do not carry an authoritative currency field.  Rentify's
    approved intake policy declares every AMEX transaction as USD.  Callers may
    omit the argument or repeat ``USD`` for clarity, but cannot substitute a
    different currency silently.
    """
    if currency is not None and currency != AMEX_CURRENCY:
        raise ValueError(f'AMEX currency policy requires {AMEX_CURRENCY}')
    return AMEX_CURRENCY


def _amount(value):
    value = value.strip()
    if not re.fullmatch(r'[+-]?(?:[0-9]+|[0-9]{1,3}(?:,[0-9]{3})+)(?:\.[0-9]+)?', value):
        raise ValueError('Formato monetario inválido')
    result = value.replace(',', '')
    return result, parse_to_cents(result)


def read_annotated_amex_csv(path, *, account_ref, currency=AMEX_CURRENCY):
    """Solo acepta el formato observado, de nueve columnas, con fechas MM/DD/YYYY.

    No aplica filtros RAS ni clasifica. Las anotaciones y filas inválidas se
    devuelven separadas. Toda transacción válida entra inicialmente en revisión.
    """
    if not isinstance(account_ref, str) or not account_ref.strip():
        raise ValueError('Se requiere un alias de cuenta confirmado')
    currency = _amex_currency(currency)
    path = Path(path)
    raw = path.read_bytes()
    file_hash = hashlib.sha256(raw).hexdigest()
    reader = csv.reader(io.StringIO(raw.decode('utf-8-sig'), newline=''), strict=True)
    header = next(reader, None)
    if header is None or len(header) < 9 or [cell.strip() for cell in header[:9]] != ANNOTATED_HEADER or any(cell.strip() for cell in header[9:]):
        labeled = _read_labeled_activity(path, raw, file_hash, account_ref.strip(), currency)
        if labeled is not None:
            return labeled
        raise ValueError('Esquema AMEX no reconocido; se esperan nueve columnas y Company/GL en posiciones 5/6')
    records, contexts, exceptions, annotations = [], [], [], []
    blank_rows = 0
    parsed_total = accepted_total = rejected_total = 0
    unparseable_amounts = 0
    data_rows = 0
    while True:
        line = reader.line_num + 1
        try:
            row = next(reader)
        except StopIteration:
            break
        data_rows += 1
        if len(row) != len(header):
            raise ValueError(f'Esquema inválido en línea {line}: {len(row)} columnas')
        if not any(cell.strip() for cell in row):
            blank_rows += 1
            continue
        origin = dict(file_name=path.name, file_hash=file_hash, sheet_name='CSV', row_number=line)
        if not any(cell.strip() for cell in row[:4]):
            annotations.append(dict(**origin, raw_fields=row))
            continue
        cents = None
        try:
            amount_str, cents = _amount(row[3])
            parsed_total += cents
            if not re.fullmatch(r'\d{1,2}/\d{1,2}/\d{4}', row[0].strip()):
                raise ValueError('Fecha debe usar MM/DD/YYYY')
            original_date = datetime.strptime(row[0].strip(), '%m/%d/%Y').date().isoformat()
            if not row[1].strip() or not row[2].strip():
                raise ValueError('Proveedor y titular son obligatorios')
        except ValueError as exc:
            if cents is None:
                unparseable_amounts += 1
            else:
                rejected_total += cents
            exceptions.append(dict(**origin, raw_fields=row, reason=str(exc), amount_cents=cents))
            continue
        prov = calculate_provenance_hash(file_hash, 'CSV', line)
        records.append(dict(bank_id='AMEX', account_ref=account_ref.strip(), bank_reference='',
            amount_str=amount_str, currency=currency, original_date=original_date,
            file_hash=file_hash, sheet_name='CSV', row_number=line, provenance_hash=prov))
        contexts.append(dict(**origin, provenance_hash=prov, merchant=row[1], account_holder=row[2],
            company=row[4], gl_hint=row[5], additional_fields=row[6:], original_date=row[0], original_amount=row[3]))
        accepted_total += cents
    return dict(records=records, contexts=contexts, exceptions=exceptions, annotations=annotations,
        audit=dict(file_name=path.name, file_hash=file_hash, account_ref=account_ref.strip(), currency=currency,
            data_rows=data_rows, accepted_rows=len(records), rejected_rows=len(exceptions),
            annotation_rows=len(annotations), blank_rows=blank_rows,
            parsed_total_cents=parsed_total, accepted_total_cents=accepted_total,
            rejected_total_cents=rejected_total, unparseable_amounts=unparseable_amounts,
            totals_reconciled=parsed_total == accepted_total + rejected_total,
            complete_amount_control=unparseable_amounts == 0))


_DATE = re.compile(r'\d{1,2}/\d{1,2}/\d{4}')
_MONEY = re.compile(r'[+-]?(?:[0-9]+|[0-9]{1,3}(?:,[0-9]{3})+)(?:\.[0-9]+)?')
_INTEGER = re.compile(r'-?[0-9]+')


def _labeled_columns(rows):
    """Identifica columnas por etiqueta y por contenido; no usa posiciones fijas.

    Company y GL salen de la fila de etiquetas. Fecha, importe, referencia de
    cuenta, titular y comercio se reconocen por el contenido de las filas con
    fecha. Devuelve None si el archivo no tiene esa forma; cualquier ambigüedad
    es un error, nunca una suposición.
    """
    labels = [(n, r) for n, r in rows if {'company', 'gl'} <= {c.strip().lower() for c in r}]
    if not labels:
        return None
    if len(labels) != 1:
        raise ValueError('Formato AMEX activity: se esperaba una sola fila de etiquetas Company/GL')
    label_line, label_row = labels[0]
    names = [c.strip().lower() for c in label_row]
    if names.count('company') != 1 or names.count('gl') != 1:
        raise ValueError('Formato AMEX activity: etiquetas Company/GL repetidas')
    company, gl = names.index('company'), names.index('gl')
    dated = [(n, r) for n, r in rows if any(_DATE.fullmatch(c.strip()) for c in r)]
    if not dated:
        raise ValueError('Formato AMEX activity: no hay filas con fecha')
    width = max(len(r) for _, r in dated)
    cells = lambda i: [r[i].strip() if i < len(r) else '' for _, r in dated]
    date_cols = [i for i in range(width) if all(_DATE.fullmatch(v) for v in cells(i))]
    if len(date_cols) != 1:
        raise ValueError('Formato AMEX activity: no se identifica una única columna de fecha')
    date = date_cols[0]
    free = [i for i in range(width) if i not in (date, company, gl)]
    amount_cols = [i for i in free if all(_MONEY.fullmatch(v) for v in cells(i)) and any('.' in v for v in cells(i))]
    account_cols = [i for i in free if all(_INTEGER.fullmatch(v) for v in cells(i))]
    if len(amount_cols) != 1 or len(account_cols) != 1:
        raise ValueError('Formato AMEX activity: no se identifican columnas únicas de importe y cuenta')
    amount, account = amount_cols[0], account_cols[0]
    text = [i for i in free if i not in (amount, account) and i < amount and all(cells(i))]
    if len(text) != 2:
        raise ValueError('Formato AMEX activity: no se identifican comercio y titular')
    holder, merchant = sorted(text, key=lambda i: len(set(cells(i))))
    if len(set(cells(holder))) == len(set(cells(merchant))):
        raise ValueError('Formato AMEX activity: comercio y titular no se distinguen')
    used = {date, merchant, holder, account, amount, company, gl}
    return dict(label_line=label_line, date=date, merchant=merchant, holder=holder, account=account,
                amount=amount, company=company, gl=gl, extra=[i for i in range(width) if i not in used])


_HEADER_NAMES = dict(date=('date', 'transaction date'), merchant=('merchant', 'description'),
                    holder=('account', 'card member', 'cardmember', 'account holder'), amount=('amount',),
                    gl=('gl account', 'gl'), company=('company',))


def _named_header_columns(rows):
    """Encabezado explícito con nombres de columna (p. ej. Date, Merchant, Account, Amount, GL Account, Company).

    Sólo se acepta si cada nombre requerido aparece exactamente una vez en una única fila de encabezado.
    """
    headers = []
    for line, row in rows:
        names = [c.strip().lower() for c in row]
        found = {key: [i for i, n in enumerate(names) if n in options] for key, options in _HEADER_NAMES.items()}
        if all(found.values()):
            headers.append((line, found, len(row)))
    if not headers:
        return None
    if len(headers) != 1:
        raise ValueError('Formato AMEX con encabezado: se esperaba una sola fila de encabezado')
    line, found, width = headers[0]
    if any(len(v) != 1 for v in found.values()):
        raise ValueError('Formato AMEX con encabezado: columnas repetidas')
    columns = {key: v[0] for key, v in found.items()}
    columns.update(label_line=line, account=None, extra=[i for i in range(width) if i not in columns.values()])
    return columns


def _read_labeled_activity(path, raw, file_hash, account_ref, currency):
    """Lee el export AMEX activity con etiquetas Company/GL y lo entrega en el esquema anotado.

    Los importes conservan el signo de origen: compras positivas, créditos
    negativos. Subtotales, filas vacías y la fila de etiquetas quedan como
    anotaciones y nunca se convierten en transacciones.
    """
    reader = csv.reader(io.StringIO(raw.decode('utf-8-sig'), newline=''), strict=True)
    rows = []
    for row in reader:
        rows.append((reader.line_num, row))
    columns = _labeled_columns(rows)
    source_format = 'amex_activity_labeled_v1'
    if columns is None:
        columns = _named_header_columns(rows)
        source_format = 'amex_activity_named_header_v1'
    if columns is None:
        return None
    get = lambda r, i: r[i] if i < len(r) else ''
    records, contexts, exceptions, annotations = [], [], [], []
    blank_rows = 0
    parsed_total = accepted_total = rejected_total = non_transaction_total = 0
    unparseable_amounts = 0
    for line, row in rows:
        if not any(cell.strip() for cell in row):
            blank_rows += 1
            continue
        origin = dict(file_name=path.name, file_hash=file_hash, sheet_name='CSV', row_number=line)
        if line == columns['label_line'] or not _DATE.fullmatch(get(row, columns['date']).strip()):
            cents = None
            value = get(row, columns['amount']).strip()
            if value:
                try:
                    _, cents = _amount(value)
                    non_transaction_total += cents
                except ValueError:
                    unparseable_amounts += 1
            reason = 'LABEL_ROW' if line == columns['label_line'] else 'NON_TRANSACTION_SUMMARY_ROW'
            if reason != 'LABEL_ROW' and any(get(row, i).strip() for i in (columns['merchant'], columns['holder'], columns['account']) if i is not None):
                exceptions.append(dict(**origin, raw_fields=row, reason='Fila con datos de transacción sin fecha válida', amount_cents=cents))
                continue
            annotations.append(dict(**origin, raw_fields=row, reason=reason, amount_cents=cents))
            continue
        cents = None
        try:
            amount_str, cents = _amount(get(row, columns['amount']))
            parsed_total += cents
            original_date = datetime.strptime(get(row, columns['date']).strip(), '%m/%d/%Y').date().isoformat()
            if not get(row, columns['merchant']).strip() or not get(row, columns['holder']).strip():
                raise ValueError('Proveedor y titular son obligatorios')
        except ValueError as exc:
            if cents is None:
                unparseable_amounts += 1
            else:
                rejected_total += cents
            exceptions.append(dict(**origin, raw_fields=row, reason=str(exc), amount_cents=cents))
            continue
        prov = calculate_provenance_hash(file_hash, 'CSV', line)
        records.append(dict(bank_id='AMEX', account_ref=account_ref, bank_reference='',
            amount_str=amount_str, currency=currency, original_date=original_date,
            file_hash=file_hash, sheet_name='CSV', row_number=line, provenance_hash=prov))
        contexts.append(dict(**origin, provenance_hash=prov, merchant=get(row, columns['merchant']),
            account_holder=get(row, columns['holder']), company=get(row, columns['company']),
            gl_hint=get(row, columns['gl']), additional_fields=[get(row, i) for i in columns['extra']],
            original_date=get(row, columns['date']), original_amount=get(row, columns['amount']),
            source_account_ref=get(row, columns['account']).strip() if columns['account'] is not None else ''))
        accepted_total += cents
    return dict(records=records, contexts=contexts, exceptions=exceptions, annotations=annotations,
        audit=dict(file_name=path.name, file_hash=file_hash, account_ref=account_ref, currency=currency,
            source_format=source_format, column_map={k: v for k, v in columns.items() if k != 'label_line'},
            amount_sign='source sign preserved: purchases positive, credits negative',
            data_rows=len(rows), accepted_rows=len(records), rejected_rows=len(exceptions),
            annotation_rows=len(annotations), blank_rows=blank_rows,
            parsed_total_cents=parsed_total, accepted_total_cents=accepted_total,
            rejected_total_cents=rejected_total, non_transaction_total_cents=non_transaction_total,
            unparseable_amounts=unparseable_amounts,
            totals_reconciled=parsed_total == accepted_total + rejected_total,
            complete_amount_control=unparseable_amounts == 0))


def read_amex_activity_csv(path, *, currency=AMEX_CURRENCY):
    """Read the headerless AMEX ``activity`` export without changing its source.

    The observed activity export has ten columns: date, merchant, cardholder,
    account reference, amount, optional company/GL hints, and source-only
    annotations.  A final empty field is tolerated because some AMEX exports
    emit it inconsistently.  Rows with no transaction identity (for example,
    statement subtotals) are retained as annotations and never become ledger
    transactions.
    """
    currency = _amex_currency(currency)
    path = Path(path)
    raw = path.read_bytes()
    file_hash = hashlib.sha256(raw).hexdigest()
    reader = csv.reader(io.StringIO(raw.decode('utf-8-sig'), newline=''), strict=True)
    records, contexts, exceptions, annotations = [], [], [], []
    blank_rows = 0
    parsed_total = accepted_total = rejected_total = non_transaction_total = 0
    unparseable_amounts = 0
    data_rows = 0
    for row in reader:
        line = reader.line_num
        data_rows += 1
        if not any(cell.strip() for cell in row):
            blank_rows += 1
            continue
        if len(row) == 11 and not row[-1].strip():
            row = row[:-1]
        if len(row) != 10:
            raise ValueError(f'Esquema AMEX activity inválido en línea {line}: se esperaban 10 columnas')
        origin = dict(file_name=path.name, file_hash=file_hash, sheet_name='CSV', row_number=line)
        transaction_identity = row[:4]
        if not any(cell.strip() for cell in transaction_identity):
            cents = None
            try:
                if row[4].strip():
                    _, cents = _amount(row[4])
                    non_transaction_total += cents
            except ValueError:
                unparseable_amounts += 1
            annotations.append(dict(**origin, raw_fields=row,
                                    reason='NON_TRANSACTION_SUMMARY_ROW', amount_cents=cents))
            continue
        cents = None
        try:
            amount_str, cents = _amount(row[4])
            parsed_total += cents
            if not re.fullmatch(r'\d{1,2}/\d{1,2}/\d{4}', row[0].strip()):
                raise ValueError('Fecha debe usar MM/DD/YYYY')
            original_date = datetime.strptime(row[0].strip(), '%m/%d/%Y').date().isoformat()
            if not row[1].strip() or not row[2].strip() or not row[3].strip():
                raise ValueError('Proveedor, titular y referencia de cuenta son obligatorios')
        except ValueError as exc:
            if cents is None:
                unparseable_amounts += 1
            else:
                rejected_total += cents
            exceptions.append(dict(**origin, raw_fields=row, reason=str(exc), amount_cents=cents))
            continue
        provenance_hash = calculate_provenance_hash(file_hash, 'CSV', line)
        account_ref = row[3].strip()
        records.append(dict(bank_id='AMEX', account_ref=account_ref, bank_reference='',
            amount_str=amount_str, currency=currency, original_date=original_date,
            file_hash=file_hash, sheet_name='CSV', row_number=line, provenance_hash=provenance_hash))
        contexts.append(dict(**origin, provenance_hash=provenance_hash, merchant=row[1], account_holder=row[2],
            source_account_ref=account_ref, company=row[5], gl_hint=row[6], additional_fields=row[7:],
            original_date=row[0], original_amount=row[4]))
        accepted_total += cents
    return dict(records=records, contexts=contexts, exceptions=exceptions, annotations=annotations,
        audit=dict(file_name=path.name, file_hash=file_hash, source_format='amex_activity_v1', currency=currency,
            data_rows=data_rows, accepted_rows=len(records), rejected_rows=len(exceptions),
            annotation_rows=len(annotations), blank_rows=blank_rows,
            parsed_total_cents=parsed_total, accepted_total_cents=accepted_total,
            rejected_total_cents=rejected_total, non_transaction_total_cents=non_transaction_total,
            unparseable_amounts=unparseable_amounts,
            totals_reconciled=parsed_total == accepted_total + rejected_total,
            complete_amount_control=unparseable_amounts == 0))
