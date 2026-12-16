"""Genera la solicitud a titulares AMEX a partir de la última corrida publicada del pipeline.

  python -m scripts.review.solicitud_amex [--para ricky@rentify.live] [--reporte audit/manual_pipeline_report.json]

Toma las partidas en revisión de la corrida, las agrupa por titular y crea en audit/solicitudes/<inicio>_<fin>/:
  - amex_pending_charges_<inicio>_<fin>.xlsx: hoja Charges con menú de propiedades, Properties e instrucciones;
  - listado_solicitudes.json: la solicitud congelada (transacciones, opciones del menú y su destino AppFolio).
El menú sale de data/master/property_menu.json y se valida contra el directorio de propiedades de AppFolio.
No envía nada; una solicitud ya enviada no se regenera.
"""
import argparse
import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path

from scripts.amex_cardholder_responses import HEADER_DROPDOWN, load_destinations
from scripts.config import AUDIT_DIR, MASTER_DIR
from scripts.ingestion.amex_ledger_adapter import read_annotated_amex_csv

SOLICITUDES = AUDIT_DIR / 'solicitudes'
SENT_LOG = SOLICITUDES / 'envios.json'
MENU = MASTER_DIR / 'property_menu.json'
DEFAULT_RECIPIENT = 'ricky@rentify.live'


def load_menu(path=MENU, directory=None):
    """Opciones del menú validadas: cada destino existe en el directorio de AppFolio."""
    destinations, directory_sha = load_destinations(directory) if directory else load_destinations()
    options = {}
    for o in json.loads(Path(path).read_text(encoding='utf-8'))['options']:
        targets = o.get('split_group') or [o.get('destination')]
        missing = [t for t in targets if t not in destinations]
        if missing:
            raise SystemExit(f'Opción {o["label"]!r}: destino fuera del directorio de AppFolio: {missing}')
        if o['label'] in options:
            raise SystemExit(f'Opción repetida en el menú: {o["label"]!r}')
        options[o['label']] = {k: v for k, v in o.items() if k != 'label'} | {'unit': ''}
    return options, directory_sha


# Sólo lo que el titular puede resolver: falta clasificar o no hay factura. Lo compensado (cargo y devolución
# que se anulan) y lo ambiguo contra facturas existentes lo resuelve contabilidad, no se le pregunta al titular.
CARDHOLDER_REASONS = {'INCOMPLETE_CLASSIFICATION', 'LOW_CLASSIFICATION_CONFIDENCE', 'NO_APPFOLIO_MATCH'}


def _reasons(root):
    import sqlite3
    db = Path(root) / 'ledger.db'
    if not db.exists():
        return None
    conn = sqlite3.connect(f'file:{db}?mode=ro', uri=True)
    try:
        out = {}
        for prov, reason in conn.execute('''SELECT t.provenance_hash, e.reason FROM exceptions e
                JOIN allocations a ON a.id=e.allocation_id JOIN transactions t ON t.id=a.transaction_id
                WHERE e.status='PENDING' '''):
            out.setdefault(prov, set()).add(reason)
        return out
    finally:
        conn.close()


def pending_items(report):
    """Partidas en revisión de la corrida que debe resolver el titular, con su titular según el statement."""
    root = Path(report['run_root'])
    reasons = _reasons(root)
    plan = json.loads((root / 'business_plan.json').read_text(encoding='utf-8'))
    statement = Path(report['input_files'][0]['path'])
    if hashlib.sha256(statement.read_bytes()).hexdigest() != report['input_files'][0]['sha256']:
        raise SystemExit('El statement cambió después de la corrida; vuelva a correr el pipeline.')
    holders = {c['provenance_hash']: (c.get('account_holder') or '').strip() for c in
               read_annotated_amex_csv(statement, account_ref='AMEX')['contexts']}
    groups = {}
    for d in plan['details']:
        if d.get('eligibility_state') != 'REVIEW_REQUIRED':
            continue
        if reasons is not None and not (reasons.get(d['provenance_hash'], set()) & CARDHOLDER_REASONS):
            continue
        holder = holders.get(d['provenance_hash']) or 'SIN TITULAR'
        needs_gl = 'DEFAULT_GL' in d['flags'] or 'LOW_VENDOR_CONFIDENCE' in d['flags']
        groups.setdefault(holder, []).append(dict(
            id=f"R{d['row_number']}-{d['provenance_hash'][:6]}", row=d['row_number'], date=d['date'],
            merchant=' '.join(d['merchant_original'].split()), amount=d['amount_cents'],
            need=['Property'] + (['What was purchased / purpose'] if needs_gl else []),
            prov=d['provenance_hash'], merchant_original=d['merchant_original'], vendor_name=d['vendor_name'],
            gl_account=d['gl_account'], needs_gl=needs_gl))
    return {h: dict(count=len(i), total_cents=sum(x['amount'] for x in i), items=sorted(i, key=lambda x: (x['date'], x['row'])))
            for h, i in groups.items()}


def build_workbook(groups, options, path):
    from openpyxl import Workbook
    from openpyxl.styles import Alignment, Font, PatternFill, Protection
    from openpyxl.worksheet.datavalidation import DataValidation
    header_font, header_fill = Font(name='Arial', bold=True, color='FFFFFF'), PatternFill('solid', start_color='1F3864')
    body, answer_fill = Font(name='Arial'), PatternFill('solid', start_color='FFF2CC')
    wb = Workbook()
    ws = wb.active
    ws.title = 'Charges'
    ws.append(HEADER_DROPDOWN)
    for holder, group in groups.items():
        for i in group['items']:
            ws.append([i['id'], holder.title(), i['date'], i['merchant'], i['amount'] / 100, ', '.join(i['need']), '', '', '', '', ''])
    last = ws.max_row
    for c in ws[1]:
        c.font, c.fill, c.alignment = header_font, header_fill, Alignment(wrap_text=True, vertical='center')
    for row in ws.iter_rows(min_row=2, max_row=last):
        for c in row:
            c.font = body
            if c.column >= 7:
                c.protection, c.fill = Protection(locked=False), answer_fill
        row[4].number_format = '#,##0.00'
    for col, width in zip('ABCDEFGHIJK', [13, 16, 11, 36, 12, 24, 58, 18, 30, 40, 30]):
        ws.column_dimensions[col].width = width
    ws.freeze_panes = 'A2'
    props = wb.create_sheet('Properties')
    props.append(['Property', 'Group', 'Address'])
    for label, o in options.items():
        props.append([label, o['group'], o['address']])
    for c in props[1]:
        c.font, c.fill = header_font, header_fill
    for row in props.iter_rows(min_row=2):
        for c in row:
            c.font = body
    for col, width in zip('ABC', [75, 30, 50]):
        props.column_dimensions[col].width = width
    menu = DataValidation(type='list', formula1=f'=Properties!$A$2:$A${len(options) + 1}', allow_blank=True,
                          showErrorMessage=True, errorTitle='Property',
                          error='Choose a property from the list. If it is not listed, leave it blank and explain in Notes.',
                          showInputMessage=True, promptTitle='Property', prompt='Choose from the list')
    ws.add_data_validation(menu)
    menu.add(f'G2:G{last}')
    split_groups = ', '.join(sorted({o['group'] for o in options.values() if o.get('split_group')}))
    guide = wb.create_sheet('How to fill')
    for line in ['How to fill the Charges sheet', '',
                 'Yellow columns are for your answers. Do not change ID, date, merchant or amount.',
                 'The Card member column shows whose card each charge is on.',
                 'Property: choose from the drop-down list. If the property is not listed, leave it blank and explain in Notes.',
                 f'"ALL BUILDINGS" options ({split_groups}) split the charge equally among all buildings of that property.',
                 'Unit / building: optional.',
                 'Purpose: only where the "Needed" column asks for it; briefly, what was purchased.',
                 'Split (other properties or other amounts): write property = amount; property = amount '
                 '(amounts must add up to the charge). Leave Property blank in that case.',
                 "Leave a row blank if you don't know yet; it stays pending.", '',
                 'Example (not a real charge):',
                 'Property: Cast Capital – 361 SHARAR AVENUE | Unit: 4 | Purpose: paint for unit turnover']:
        guide.append([line])
    guide['A1'].font = Font(name='Arial', bold=True, size=12)
    for row in guide.iter_rows(min_row=2):
        row[0].font = body
    guide.column_dimensions['A'].width = 130
    ws.protection.sheet = True
    ws.protection.formatColumns = False
    ws.protection.formatRows = False
    wb.save(path)


def generate(report_path=AUDIT_DIR / 'manual_pipeline_report.json', recipient=DEFAULT_RECIPIENT, menu=MENU, directory=None):
    report = json.loads(Path(report_path).read_text(encoding='utf-8'))
    start, end = report['statement_period']
    tag = f'{start.replace("-", "")}_{end.replace("-", "")}'
    folder = SOLICITUDES / tag
    request_id = f'amex-{tag}'
    sent = json.loads(SENT_LOG.read_text(encoding='utf-8')) if SENT_LOG.exists() else []
    done = [e for e in sent if e['status'] == 'SENT' and e.get('kind', 'solicitud:').startswith('solicitud:')
            and (e.get('request_id') == request_id or e.get('statement_period') == [start, end])]
    if done:
        raise SystemExit(f'Ya se envió una solicitud para el statement {start} – {end} ({done[-1]["request_id"]}); no se regenera.')
    options, directory_sha = load_menu(menu, directory)
    groups = pending_items(report)
    if not groups:
        raise SystemExit('La corrida no tiene partidas pendientes: no hay nada que solicitar.')
    folder.mkdir(parents=True, exist_ok=True)
    name = f'amex_pending_charges_{tag}.xlsx'
    build_workbook(groups, options, folder / name)
    manifest = dict(groups)
    manifest.update(_request_id=request_id, _answer_format='dropdown', _options=options, _recipient=recipient,
                    _statement_period=[start, end], _run_root=report['run_root'], _input_fingerprint=report['input_fingerprint'],
                    _property_directory_sha256=directory_sha, _generated_at=datetime.now(timezone.utc).isoformat(timespec='seconds'),
                    _files_sha256={name: hashlib.sha256((folder / name).read_bytes()).hexdigest()})
    (folder / 'listado_solicitudes.json').write_text(json.dumps(manifest, indent=2, ensure_ascii=False), encoding='utf-8')
    return dict(folder=str(folder), request_id=request_id, recipient=recipient, file=name,
                groups={h: dict(count=g['count'], total_cents=g['total_cents']) for h, g in groups.items()})


def main():
    parser = argparse.ArgumentParser(description='Genera la solicitud a titulares AMEX desde la última corrida del pipeline')
    parser.add_argument('--reporte', default=str(AUDIT_DIR / 'manual_pipeline_report.json'))
    parser.add_argument('--para', default=DEFAULT_RECIPIENT, help='Destinatario (por regla, Richard responde también por Armando)')
    args = parser.parse_args()
    print(json.dumps(generate(args.reporte, args.para), indent=2, ensure_ascii=False))


if __name__ == '__main__':
    main()
