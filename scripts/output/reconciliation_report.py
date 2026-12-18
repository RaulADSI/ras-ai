"""Informe de conciliación AMEX vs AppFolio generado al final de cada ejecución.

Sólo describe el resultado: no vincula, no importa y no cambia estados.
"""
import csv
import json
import sqlite3
from pathlib import Path

from openpyxl import Workbook
from openpyxl.styles import Alignment, Font, PatternFill
from openpyxl.utils import get_column_letter

UNPAID_LABEL = 'Registrado en AppFolio, sin pago Amex'
# Cargo y devolución que se anulan: no requieren registro ni respuesta del titular.
COMPENSATED_LABEL = 'Compensado: cargo y devolución (sin registro)'
STATE_LABELS = {
    'MATCHED_EXISTING': 'Registrado en AppFolio',
    'READY_TO_IMPORT': 'Listo para importar',
    'REVIEW_REQUIRED': 'Pendiente de registro / revisión',
}
FINDING_LABELS = {
    'SAME_AMOUNT_DATE_OTHER_VENDOR': 'Mismo importe y fecha, otro proveedor (¿falta regla de proveedor?)',
    'SAME_VENDOR_DATE_AMOUNT_DIFFERS': 'Mismo proveedor y fecha, importe distinto (¿error de captura?)',
    'INVOICE_USED_BY_OTHER_BATCH': 'Factura ya usada por otro lote',
}
MONEY = '#,##0.00;(#,##0.00);-'
FONT = 'Arial'
HEADER_FILL = PatternFill('solid', start_color='1F3864')


def statement_status_column(path):
    """Valores de la columna Status del statement, por número de línea (1 = primera línea). Vacío si no existe."""
    with open(path, encoding='utf-8-sig', newline='') as handle:
        lines = list(csv.reader(handle))
    for number, row in enumerate(lines[:5], 1):
        names = [c.strip().lower() for c in row]
        if 'status' in names and ('merchant' in names or 'date' in names):
            col = names.index('status')
            return {i: (r[col].strip() if col < len(r) else '') for i, r in enumerate(lines, 1) if i > number}
    return {}


def _registered_by_status(value):
    v = (value or '').upper()
    return 'APPFOLIO' in v or v.startswith('PAID')


def _ledger_rows(db):
    conn = sqlite3.connect(f'file:{db}?mode=ro', uri=True)
    try:
        # Una compra repartida entre propiedades tiene varias asignaciones: se enlaza por la transacción, no por posición.
        matches, reasons = {}, {}
        for prov, j in conn.execute('''SELECT t.provenance_hash, m.match_details_json FROM invoice_matches m
                JOIN allocations a ON a.id=m.allocation_id JOIN transactions t ON t.id=a.transaction_id ORDER BY a.id'''):
            matches.setdefault(prov, json.loads(j))
        for prov, reason in conn.execute('''SELECT t.provenance_hash, e.reason FROM exceptions e
                JOIN allocations a ON a.id=e.allocation_id JOIN transactions t ON t.id=a.transaction_id
                WHERE e.status='PENDING' ORDER BY a.id'''):
            if reason not in reasons.setdefault(prov, []):
                reasons[prov].append(reason)
    finally:
        conn.close()
    return matches, reasons


def _style_header(ws, row, ncols):
    for c in range(1, ncols + 1):
        cell = ws.cell(row=row, column=c)
        cell.font = Font(name=FONT, bold=True, color='FFFFFF')
        cell.fill = HEADER_FILL
        cell.alignment = Alignment(wrap_text=True, vertical='center')


def _finish(ws, widths):
    for row in ws.iter_rows():
        for cell in row:
            if cell.font is None or cell.font.name != FONT:
                cell.font = Font(name=FONT, bold=cell.font.bold if cell.font else False, color=cell.font.color if cell.font else None)
    for i, w in enumerate(widths, 1):
        ws.column_dimensions[get_column_letter(i)].width = w


def build_reconciliation_report(plan, contexts, report, db, statement_path, output_path, *, ledger_path=None, period=None):
    matches, reasons = _ledger_rows(db)
    status = statement_status_column(statement_path)
    has_status = bool(status)
    near = {x['provenance_hash']: x['findings'] for x in report.get('statement_match', {}).get('near_matches', [])}
    ctx = {c['provenance_hash']: c for c in contexts}

    wb = Workbook()
    summary = wb.active
    summary.title = 'Resumen'
    detail = wb.create_sheet('Detalle')
    holders = wb.create_sheet('Por titular')
    findings = wb.create_sheet('Hallazgos')

    head = ['Fila statement', 'Fecha', 'Titular', 'Comercio', 'Importe', 'Proveedor', 'Propiedad', 'GL', 'Status statement',
            'Estado', 'Método de vínculo', 'Proveedor AppFolio', 'Referencia', 'Fecha factura', 'Importe documento',
            'Días de diferencia', 'Resolución', 'Motivo de revisión', 'Contraste con Status', 'Hallazgos']
    detail.append(head)
    _style_header(detail, 1, len(head))
    holder_names, finding_rows = [], []
    for d in plan['details']:
        c = ctx.get(d['provenance_hash'], {})
        holder = (c.get('account_holder') or '').strip() or '(sin titular)'
        if holder not in holder_names:
            holder_names.append(holder)
        m = matches.get(d['provenance_hash'], {})
        state = d.get('eligibility_state', '')
        label = STATE_LABELS.get(state, state)
        if state == 'MATCHED_EXISTING' and (m.get('appfolio_unpaid_cents') or 0) > 0:
            label = UNPAID_LABEL  # la factura existe pero el cargo de la tarjeta no se aplicó como pago
        elif state == 'REVIEW_REQUIRED' and reasons.get(d['provenance_hash']) == ['COMPENSATED_PURCHASE_CREDIT']:
            label = COMPENSATED_LABEL
        st = status.get(d['row_number'], '')
        if not has_status:
            contrast = ''
        elif _registered_by_status(st) and state != 'MATCHED_EXISTING':
            contrast = 'Status dice registrado; no se encontró en AppFolio'
        elif not _registered_by_status(st) and state == 'MATCHED_EXISTING':
            contrast = 'Encontrado en AppFolio; Status no lo marca'
        else:
            contrast = 'Coincide'
        found = near.get(d['provenance_hash'], [])
        for f in found:
            finding_rows.append((d, f))
        detail.append([d['row_number'], d['date'], holder, d['merchant_original'], d['amount_cents'] / 100,
                       d.get('vendor_name'), d.get('property_resolved'), d.get('gl_account'), st,
                       label, m.get('method'), m.get('vendor_original'), m.get('reference'),
                       m.get('bill_date'), (m['document_amount_cents'] / 100) if m.get('document_amount_cents') is not None else None,
                       m.get('date_gap_days'), m.get('resolution'), '; '.join(reasons.get(d['provenance_hash'], [])), contrast,
                       len(found) or None])
    last = detail.max_row
    for r in range(2, last + 1):
        detail.cell(row=r, column=5).number_format = MONEY
        detail.cell(row=r, column=15).number_format = MONEY
    detail.freeze_panes = 'A2'
    detail.auto_filter.ref = f'A1:{get_column_letter(len(head))}{last}'
    _finish(detail, [9, 11, 22, 34, 12, 22, 36, 26, 22, 30, 16, 22, 14, 12, 14, 10, 20, 30, 40, 10])

    rng = lambda col: f"Detalle!${col}$2:${col}${last}"
    summary['A1'] = 'Conciliación AMEX vs AppFolio'
    summary['A1'].font = Font(name=FONT, bold=True, size=14)
    info = [('Statement', Path(statement_path).name), ('Período', ' a '.join(map(str, period)) if period else ''),
            ('Vendor Ledger', Path(ledger_path).name if ledger_path else ''),
            ('Huella de entradas', report.get('input_fingerprint', '')),
            ('Nota', 'Informe descriptivo: no importa en AppFolio ni cambia estados. Los hallazgos son para revisión.')]
    for n, (k, v) in enumerate(info, 3):
        summary.cell(row=n, column=1, value=k).font = Font(name=FONT, bold=True)
        summary.cell(row=n, column=2, value=v)
    r0 = 3 + len(info) + 1
    summary.cell(row=r0, column=1, value='Estado'); summary.cell(row=r0, column=2, value='Transacciones'); summary.cell(row=r0, column=3, value='Importe')
    _style_header(summary, r0, 3)
    labels = [STATE_LABELS['MATCHED_EXISTING'], UNPAID_LABEL, STATE_LABELS['READY_TO_IMPORT'], COMPENSATED_LABEL,
              STATE_LABELS['REVIEW_REQUIRED']]
    for n, label in enumerate(labels, r0 + 1):
        summary.cell(row=n, column=1, value=label)
        summary.cell(row=n, column=2, value=f'=COUNTIFS({rng("J")},A{n})')
        summary.cell(row=n, column=3, value=f'=SUMIFS({rng("E")},{rng("J")},A{n})').number_format = MONEY
    t = r0 + len(labels) + 1
    summary.cell(row=t, column=1, value='Total statement (en alcance)').font = Font(name=FONT, bold=True)
    summary.cell(row=t, column=2, value=f'=SUM(B{r0 + 1}:B{t - 1})').font = Font(name=FONT, bold=True)
    cell = summary.cell(row=t, column=3, value=f'=SUM(C{r0 + 1}:C{t - 1})'); cell.font = Font(name=FONT, bold=True); cell.number_format = MONEY
    summary.cell(row=t + 1, column=1, value='Control: suma del Detalle')
    summary.cell(row=t + 1, column=3, value=f'=SUM({rng("E")})').number_format = MONEY
    summary.cell(row=t + 2, column=1, value='Diferencia (debe ser cero)')
    summary.cell(row=t + 2, column=3, value=f'=C{t}-C{t + 1}').number_format = MONEY
    r1 = t + 4
    if has_status:
        summary.cell(row=r1, column=1, value='Contraste con Status'); summary.cell(row=r1, column=2, value='Transacciones'); summary.cell(row=r1, column=3, value='Importe')
        _style_header(summary, r1, 3)
        for n, label in enumerate(['Coincide', 'Status dice registrado; no se encontró en AppFolio', 'Encontrado en AppFolio; Status no lo marca'], r1 + 1):
            summary.cell(row=n, column=1, value=label)
            summary.cell(row=n, column=2, value=f'=COUNTIFS({rng("S")},A{n})')
            summary.cell(row=n, column=3, value=f'=SUMIFS({rng("E")},{rng("S")},A{n})').number_format = MONEY
        r1 = r1 + 5
    else:
        summary.cell(row=r1, column=1, value='El statement no trae columna Status: no hay contraste.')
        r1 += 2
    summary.cell(row=r1, column=1, value='Hallazgos para revisión (ver hoja Hallazgos)').font = Font(name=FONT, bold=True)
    summary.cell(row=r1, column=2, value=f"=COUNTA(Hallazgos!E2:E{max(len(finding_rows) + 1, 2)})")
    _finish(summary, [48, 70, 16])

    hh = ['Titular', 'Transacciones', 'Importe total', 'Registradas', 'Importe registrado', 'Pendientes', 'Importe pendiente']
    holders.append(hh)
    _style_header(holders, 1, len(hh))
    reg, pend = STATE_LABELS['MATCHED_EXISTING'], STATE_LABELS['REVIEW_REQUIRED']
    for n, name in enumerate(sorted(holder_names), 2):
        holders.append([name, f'=COUNTIFS({rng("C")},A{n})', f'=SUMIFS({rng("E")},{rng("C")},A{n})',
                        f'=COUNTIFS({rng("C")},A{n},{rng("J")},"{reg}")', f'=SUMIFS({rng("E")},{rng("C")},A{n},{rng("J")},"{reg}")',
                        f'=COUNTIFS({rng("C")},A{n},{rng("J")},"{pend}")', f'=SUMIFS({rng("E")},{rng("C")},A{n},{rng("J")},"{pend}")'])
    end = holders.max_row
    holders.append(['Total'] + [f'=SUM({get_column_letter(c)}2:{get_column_letter(c)}{end})' for c in range(2, 8)])
    for row in holders.iter_rows(min_row=2):
        for cell in row[2::2]:
            cell.number_format = MONEY
    for cell in holders[holders.max_row]:
        cell.font = Font(name=FONT, bold=True)
    _finish(holders, [26, 14, 16, 13, 18, 13, 18])

    fh = ['Fila statement', 'Fecha', 'Comercio', 'Importe', 'Hallazgo', 'Proveedor AppFolio', 'Referencia', 'Fecha factura',
          'Importe documento', 'Diferencia', 'Líneas AppFolio', 'Nota']
    findings.append(fh)
    _style_header(findings, 1, len(fh))
    for d, f in finding_rows:
        findings.append([d['row_number'], d['date'], d['merchant_original'], d['amount_cents'] / 100, FINDING_LABELS.get(f['kind'], f['kind']),
                         f['vendor'], f.get('reference'), f['bill_date'], f['document_amount_cents'] / 100,
                         None, ', '.join(str(x) for x in f.get('lines', [])), f.get('note', '')])
        n = findings.max_row
        findings.cell(row=n, column=10, value=f'=I{n}-D{n}')
        for col in (4, 9, 10):
            findings.cell(row=n, column=col).number_format = MONEY
    if not finding_rows:
        findings.append(['Sin hallazgos.'])
    _finish(findings, [9, 11, 34, 12, 58, 24, 14, 12, 14, 12, 22, 40])

    output_path = Path(output_path)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    temporary = output_path.with_suffix('.tmp.xlsx')
    wb.save(temporary)
    temporary.replace(output_path)
    return dict(path=str(output_path), transactions=len(plan['details']), findings=len(finding_rows), has_status=has_status)
