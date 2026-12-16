"""Registro de lotes por statement AMEX.

Reglas:
- Un statement nuevo reemplaza al lote activo. Del lote anterior se conserva un
  historial mínimo: statement original, decisiones, CSV exportados y el
  registro de líneas exportadas/importadas. Sus archivos temporales se borran.
- Un lote con pendientes no se archiva: queda identificado (PENDING) con su
  carpeta completa, para poder resolverlos.
- Las líneas exportadas se registran por clave de contenido (cuenta, fecha,
  importe, comercio y ocurrencia). El hash de procedencia cambia con cualquier
  byte del archivo; la clave de contenido no. Así, reenviar un statement
  antiguo, aunque se haya vuelto a guardar, no genera otra vez las facturas.
"""
import hashlib
import json
import shutil
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

SCHEMA = """
CREATE TABLE IF NOT EXISTS statement_batches (
    fingerprint TEXT PRIMARY KEY,
    statement_sha256 TEXT,
    statement_name TEXT,
    period_start TEXT,
    period_end TEXT,
    root TEXT NOT NULL,
    status TEXT NOT NULL CHECK(status IN ('PROCESSING','ACTIVE','PENDING','ARCHIVED','FAILED')),
    pending_count INTEGER,
    pending_cents INTEGER,
    history_dir TEXT,
    created_at TEXT NOT NULL,
    closed_at TEXT,
    closed_reason TEXT
);
CREATE TABLE IF NOT EXISTS exported_lines (
    fingerprint TEXT NOT NULL,
    batch_id TEXT NOT NULL,
    allocation_id INTEGER NOT NULL,
    content_key TEXT NOT NULL,
    statement_sha256 TEXT NOT NULL,
    provenance_hash TEXT NOT NULL,
    original_date TEXT NOT NULL,
    amount_cents INTEGER NOT NULL,
    merchant TEXT NOT NULL,
    delivery_state TEXT NOT NULL,
    appfolio_reference TEXT,
    recorded_at TEXT NOT NULL,
    PRIMARY KEY (fingerprint, batch_id, allocation_id)
);
CREATE INDEX IF NOT EXISTS exported_lines_key ON exported_lines(content_key);
CREATE TABLE IF NOT EXISTS matched_documents (
    fingerprint TEXT NOT NULL,
    document_key TEXT NOT NULL,
    provenance_hash TEXT NOT NULL,
    recorded_at TEXT NOT NULL,
    PRIMARY KEY (fingerprint, document_key, provenance_hash)
);
"""


class BatchBlocked(ValueError):
    pass


def _now():
    return datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')


def _sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def initialize(conn):
    conn.executescript(SCHEMA)


def _base_key(d, account_ref='AMEX'):
    return (account_ref, d['date'], d['amount_cents'], ' '.join(d['merchant_original'].split()).upper())


def content_keys(details, account_ref='AMEX'):
    """Clave estable por transacción: no depende de los bytes del archivo."""
    seen, keys = {}, {}
    for d in details:
        base = _base_key(d, account_ref)
        n = seen.get(base, 0) + 1
        seen[base] = n
        payload = json.dumps([*base, n], ensure_ascii=False, separators=(',', ':'))
        keys[d['provenance_hash']] = hashlib.sha256(payload.encode('utf-8')).hexdigest()
    return keys


def statement_period(records):
    dates = sorted(r['original_date'] for r in records)
    return (dates[0], dates[-1]) if dates else (None, None)


def _ledger_has_exports(root):
    db = Path(root) / 'ledger.db'
    if not db.exists():
        return False
    conn = sqlite3.connect(f'file:{db}?mode=ro', uri=True)
    try:
        return conn.execute("SELECT 1 FROM sqlite_master WHERE name='export_items'").fetchone() is not None and \
            conn.execute('SELECT 1 FROM export_items LIMIT 1').fetchone() is not None
    finally:
        conn.close()


def sync_legacy_runs(conn):
    """Incorpora filas de `runs` creadas antes de este registro, sin modificarlas."""
    for fingerprint, root, report in conn.execute('SELECT fingerprint, root, report FROM runs').fetchall():
        if conn.execute('SELECT 1 FROM statement_batches WHERE fingerprint=?', (fingerprint,)).fetchone():
            continue
        if report:
            rep = json.loads(report)
            files = rep.get('input_files') or []
            sha = files[0]['sha256'] if files else None
            name = Path(files[0]['path']).name if files else None
            pending = rep.get('totals_by_state', {}).get('REVIEW_REQUIRED', 0) or 0
            count = rep.get('allocations_state', {}).get('REVIEW_REQUIRED', 0) or 0
            status = 'PENDING' if (pending or count) else 'ACTIVE'
            start = end = None
            plan_file = Path(root) / 'business_plan.json'
            if plan_file.exists():
                plan = json.loads(plan_file.read_text(encoding='utf-8'))
                dates = sorted([d['date'] for d in plan.get('details', [])] +
                               [x['record']['original_date'] for x in plan.get('excluded', [])])
                if dates:
                    start, end = dates[0], dates[-1]
            conn.execute("""INSERT INTO statement_batches (fingerprint,statement_sha256,statement_name,period_start,period_end,
                root,status,pending_count,pending_cents,created_at) VALUES (?,?,?,?,?,?,?,?,?,?)""",
                         (fingerprint, sha, name, start, end, root, status, count, pending, _now()))
            if Path(root).exists():
                record_completion(conn, fingerprint=fingerprint, statement_sha256=sha or 'legacy-unknown', root=root, report=rep)
        else:
            conn.execute("""INSERT INTO statement_batches (fingerprint,root,status,created_at,closed_reason)
                VALUES (?,?,'PROCESSING',?,'legacy run without report')""", (fingerprint, root, _now()))


def check_reuse(conn, fingerprint):
    row = conn.execute('SELECT status, closed_reason FROM statement_batches WHERE fingerprint=?', (fingerprint,)).fetchone()
    if row and row[0] == 'ARCHIVED':
        raise BatchBlocked(f'Este statement ya fue procesado y archivado (lote {fingerprint[:12]}). '
                           'No se generan de nuevo sus facturas; el historial está en history/.')
    if row and row[0] == 'FAILED' and (row[1] or '').startswith('reemplazado'):
        raise BatchBlocked(f'Este resultado fue reemplazado: {row[1]}. Consulte el lote vigente del statement.')


def check_new_statement(conn, *, fingerprint, statement_sha256, period):
    """Valida que un statement nuevo pueda iniciar un lote. No modifica nada.

    Devuelve los lotes del mismo statement que este reproceso reemplaza: sólo los que no exportaron nada
    (p. ej. tras aprobar respuestas de titulares). Con exportaciones el reproceso sigue bloqueado.
    """
    replaceable = []
    for fp, status, name, root in conn.execute(
            'SELECT fingerprint,status,statement_name,root FROM statement_batches WHERE statement_sha256=? AND fingerprint<>?',
            (statement_sha256, fingerprint)).fetchall():
        if status == 'ARCHIVED':
            raise BatchBlocked(f'Este statement ya fue procesado y archivado (lote {fp[:12]}). No se generan de nuevo sus facturas.')
        if status in ('PENDING', 'ACTIVE') and not _ledger_has_exports(root):
            replaceable.append(fp)
            continue
        if status != 'FAILED':
            raise BatchBlocked('Los archivos cambiaron después de iniciar un lote. Requiere revisar el lote anterior '
                               'antes de crear otra exportación; no borre el estado persistente.')
    for fp, root in conn.execute("SELECT fingerprint,root FROM statement_batches WHERE status='PROCESSING' AND fingerprint<>?",
                                 (fingerprint,)):
        if _ledger_has_exports(root):
            raise BatchBlocked(f'Hay una ejecución interrumpida con exportaciones (lote {fp[:12]}); requiere recuperación antes de un statement nuevo.')
    return replaceable


def replace_same_statement(conn, fingerprints, new_fingerprint):
    """Cierra los lotes reemplazados por un reproceso del mismo statement; su historial se conserva."""
    for fp in fingerprints:
        conn.execute("UPDATE statement_batches SET status='FAILED', closed_at=?, closed_reason=? WHERE fingerprint=?",
                     (_now(), f'reemplazado por reproceso del mismo statement sin exportaciones (lote {new_fingerprint[:12]})', fp))


def pending_transactions(conn, exclude_fingerprint, also_exclude=()):
    """Movimientos de los lotes PENDING (carpeta intacta), agrupados por identidad de contenido."""
    groups = {}
    for fp, root, name in conn.execute("SELECT fingerprint, root, statement_name FROM statement_batches WHERE status='PENDING' AND fingerprint<>?",
                                       (exclude_fingerprint,)).fetchall():
        if fp in also_exclude:
            continue
        plan_file = Path(root) / 'business_plan.json'
        if not plan_file.exists():
            raise BatchBlocked(f'El lote con pendientes {name or fp[:12]} no tiene business_plan.json; no se puede comparar por contenido.')
        for d in json.loads(plan_file.read_text(encoding='utf-8')).get('details', []):
            groups.setdefault(_base_key(d), []).append(dict(fingerprint=fp, statement_name=name, row_number=d['row_number']))
    return groups


def separate_shared(plan, contexts, pending):
    """Separa del lote nuevo los movimientos que ya están en un lote con pendientes.

    Misma identidad de contenido y misma cantidad en ambos lotes: movimiento
    repetido (SHARED_WITH_PENDING_BATCH). Cantidades distintas: no se puede
    saber cuál es cuál (AMBIGUOUS_SHARED_WITH_PENDING_BATCH). En ambos casos las
    partidas quedan identificadas como excluidas del lote nuevo, sin perder el
    control de importes; el lote pendiente no se toca. No cambia matching ni asignaciones.
    """
    if not pending:
        return []
    new_groups = {}
    for d in plan['details']:
        new_groups.setdefault(_base_key(d), []).append(d)
    affected = []
    for base, items in new_groups.items():
        if base not in pending:
            continue
        reason = 'SHARED_WITH_PENDING_BATCH' if len(items) == len(pending[base]) else 'AMBIGUOUS_SHARED_WITH_PENDING_BATCH'
        for d in items:
            affected.append(dict(provenance_hash=d['provenance_hash'], row_number=d['row_number'], date=d['date'],
                                 amount_cents=d['amount_cents'], merchant=d['merchant_original'], reason=reason,
                                 new_count=len(items), pending_count=len(pending[base]), pending=pending[base]))
    if not affected:
        return []
    moved = {a['provenance_hash']: a for a in affected}
    records = {r['provenance_hash']: r for r in plan['records']}
    for a in affected:
        plan['excluded'].append(dict(record=records[a['provenance_hash']], context=contexts[a['provenance_hash']],
                                     amount_cents=a['amount_cents'], reason=a['reason'],
                                     pending_batches=sorted({p['fingerprint'] for p in a['pending']})))
    plan['details'] = [d for d in plan['details'] if d['provenance_hash'] not in moved]
    plan['records'] = [r for r in plan['records'] if r['provenance_hash'] not in moved]
    summary = plan['summary']
    summary['included_rows'] = len(plan['records'])
    summary['excluded_rows'] = len(plan['excluded'])
    summary['included_total_cents'] = sum(d['amount_cents'] for d in plan['details'])
    summary['excluded_total_cents'] = sum(x['amount_cents'] for x in plan['excluded'])
    summary['control_valid'] = summary['source_total_cents'] == summary['included_total_cents'] + summary['excluded_total_cents']
    summary['proposed_allocation_rows'] = sum(len(d['fractions']) for d in plan['details'])
    summary['transactions_with_proration'] = sum(len(d['fractions']) > 1 for d in plan['details'])
    summary['transactions_with_flags'] = sum(bool(d['flags']) for d in plan['details'])
    plan['netting'] = [n for n in plan['netting'] if not set(n['provenance_hashes']) & set(moved)]
    summary['netting_groups'] = len(plan['netting'])
    summary['shared_with_pending_rows'] = len(affected)
    return affected


def exported_keys(conn, exclude_statement=None):
    rows = conn.execute('SELECT content_key, statement_sha256, batch_id, original_date, amount_cents, merchant FROM exported_lines')
    return {r[0]: dict(statement_sha256=r[1], batch_id=r[2], date=r[3], amount_cents=r[4], merchant=r[5])
            for r in rows if r[1] != exclude_statement}


def _history_dir(state_dir, fingerprint):
    return Path(state_dir) / 'history' / fingerprint


def _keep(history, source, name, expected_sha=None):
    source = Path(source)
    if not source.is_file() or (expected_sha and _sha(source) != expected_sha):
        return dict(file=None, sha256=expected_sha, origin=str(source), note='archivo no disponible con ese hash')
    target = history / name
    shutil.copyfile(source, target)
    digest = _sha(target)
    if digest != _sha(source):
        raise BatchBlocked(f'La copia de historial {name} no coincide con su origen.')
    return dict(file=name, sha256=digest, origin=str(source))


def refresh_delivery_states(conn, fingerprint, root):
    """Copia al registro el estado de entrega actual (EXPORTED/IMPORTED/...) y la referencia AppFolio."""
    if not _ledger_has_exports(root):
        return 0
    ledger = sqlite3.connect(f'file:{Path(root) / "ledger.db"}?mode=ro', uri=True)
    try:
        rows = ledger.execute('SELECT batch_id, allocation_id, delivery_state, appfolio_reference FROM export_items').fetchall()
    finally:
        ledger.close()
    for batch_id, allocation_id, state, reference in rows:
        conn.execute("""UPDATE exported_lines SET delivery_state=?, appfolio_reference=?
                        WHERE fingerprint=? AND batch_id=? AND allocation_id=?""",
                     (state, reference, fingerprint, batch_id, allocation_id))
    return len(rows)


def _archive(conn, fingerprint, root, state_dir):
    """Completa el historial mínimo y borra los temporales del lote."""
    root = Path(root)
    refresh_delivery_states(conn, fingerprint, root)
    report_row = conn.execute('SELECT report FROM runs WHERE fingerprint=?', (fingerprint,)).fetchone()
    report = json.loads(report_row[0]) if report_row and report_row[0] else {}
    history = _history_dir(state_dir, fingerprint)
    history.mkdir(parents=True, exist_ok=True)
    manifest_path = history / 'manifest.json'
    manifest = json.loads(manifest_path.read_text(encoding='utf-8')) if manifest_path.exists() else \
        dict(fingerprint=fingerprint, kept=[], input_files=report.get('input_files', []))
    if not manifest['kept'] and report.get('input_files'):
        # Lote anterior a este registro: intenta conservar statement y decisiones si aún coinciden.
        files = report['input_files']
        manifest['kept'].append(_keep(history, files[0]['path'], 'statement_' + Path(files[0]['path']).name, files[0]['sha256']))
        manifest['kept'] += [_keep(history, f['path'], Path(f['path']).name, f['sha256']) for f in files if f['path'].endswith('.json')]
    for batch in report.get('export', {}).get('batches', []):
        source = Path(batch.get('file_path') or '')
        if source.is_file():
            manifest['kept'].append(_keep(history, source, source.name))
    lines = conn.execute('SELECT COUNT(*), COALESCE(SUM(amount_cents),0) FROM exported_lines WHERE fingerprint=?',
                         (fingerprint,)).fetchone()
    states = dict(conn.execute('SELECT delivery_state, COUNT(*) FROM exported_lines WHERE fingerprint=? GROUP BY 1',
                               (fingerprint,)).fetchall())
    manifest.update(archived_at=_now(), totals_by_state=report.get('totals_by_state'),
                    exported_lines=lines[0], exported_allocation_cents=lines[1], delivery_states=states)
    manifest['temporary_root'] = str(root)
    manifest_path.write_text(json.dumps(manifest, indent=2, ensure_ascii=False), encoding='utf-8')
    conn.execute("""UPDATE statement_batches SET status='ARCHIVED', history_dir=?, closed_at=?, closed_reason=?
                    WHERE fingerprint=?""", (str(history), _now(), 'reemplazado por statement nuevo', fingerprint))
    return manifest


def supersede_previous(conn, *, fingerprint, state_dir):
    """Archiva lotes ACTIVE y marca como FAILED intentos sin exportación. PENDING no se toca."""
    archived = []
    for fp, status, root in conn.execute(
            "SELECT fingerprint,status,root FROM statement_batches WHERE status IN ('ACTIVE','PROCESSING') AND fingerprint<>?",
            (fingerprint,)).fetchall():
        if status == 'ACTIVE':
            archived.append(_archive(conn, fp, root, state_dir))
        else:
            conn.execute("UPDATE statement_batches SET status='FAILED', closed_at=?, closed_reason=? WHERE fingerprint=?",
                         (_now(), 'intento interrumpido sin exportaciones; reemplazado por statement nuevo', fp))
    return archived


def remove_temporaries(manifests, state_dir):
    """Borra las carpetas de trabajo de lotes ya archivados (después del COMMIT)."""
    removed = []
    base = Path(state_dir).resolve()
    for manifest in manifests:
        root = Path(manifest['temporary_root']).resolve()
        if base not in root.parents or root.name != manifest['fingerprint']:
            raise BatchBlocked(f'Ruta temporal inesperada; no se borra: {root}')
        if root.exists():
            shutil.rmtree(root)
            removed.append(str(root))
    return removed


def register_processing(conn, *, fingerprint, statement_path, decisions_path, input_files, period, root, state_dir):
    """Registra el lote y conserva desde ya el statement original y las decisiones."""
    history = _history_dir(state_dir, fingerprint)
    history.mkdir(parents=True, exist_ok=True)
    kept = [_keep(history, statement_path, 'statement_' + Path(statement_path).name),
            _keep(history, decisions_path, Path(decisions_path).name)]
    (history / 'manifest.json').write_text(json.dumps(dict(fingerprint=fingerprint, created_at=_now(), period=period,
        input_files=input_files, kept=kept), indent=2, ensure_ascii=False), encoding='utf-8')
    conn.execute("""INSERT OR REPLACE INTO statement_batches
        (fingerprint,statement_sha256,statement_name,period_start,period_end,root,status,history_dir,created_at)
        VALUES (?,?,?,?,?,?,'PROCESSING',?,?)""",
                 (fingerprint, _sha(statement_path), Path(statement_path).name, period[0], period[1], str(root),
                  str(history), _now()))


def record_completion(conn, *, fingerprint, statement_sha256, root, report):
    """Registra líneas exportadas y deja el lote ACTIVE o PENDING."""
    root = Path(root)
    rows, amounts, keys, details = [], {}, {}, {}
    if _ledger_has_exports(root):
        plan = json.loads((root / 'business_plan.json').read_text(encoding='utf-8'))
        keys = content_keys(plan['details'])
        details = {d['provenance_hash']: d for d in plan['details']}
        ledger = sqlite3.connect(f'file:{root / "ledger.db"}?mode=ro', uri=True)
        try:
            rows = ledger.execute("""SELECT e.batch_id, e.allocation_id, t.provenance_hash, e.delivery_state, e.appfolio_reference
                FROM export_items e JOIN allocations a ON a.id=e.allocation_id JOIN transactions t ON t.id=a.transaction_id
                ORDER BY e.id""").fetchall()
            amounts = dict(ledger.execute('SELECT id, amount_cents FROM allocations'))
        finally:
            ledger.close()
    now = _now()
    for batch_id, allocation_id, provenance, state, reference in rows:
        d = details[provenance]
        conn.execute("""INSERT OR REPLACE INTO exported_lines VALUES (?,?,?,?,?,?,?,?,?,?,?,?)""",
                     (fingerprint, batch_id, allocation_id, keys[provenance], statement_sha256, provenance,
                      d['date'], amounts[allocation_id], d['merchant_original'], state, reference, now))
    record_matched_documents(conn, fingerprint, root)
    pending = report.get('totals_by_state', {}).get('REVIEW_REQUIRED', 0) or 0
    count = report.get('allocations_state', {}).get('REVIEW_REQUIRED', 0) or 0
    # Un lote con partidas en revisión sigue pendiente aunque su importe neto sea cero (p. ej. compra y crédito).
    conn.execute('UPDATE statement_batches SET status=?, pending_count=?, pending_cents=? WHERE fingerprint=?',
                 ('PENDING' if count else 'ACTIVE', count, pending, fingerprint))
    return len(rows)


def record_matched_documents(conn, fingerprint, root):
    """Registra por contenido las facturas de AppFolio que este lote ya vinculó."""
    from scripts.reconciliation.statement_matcher import document_key
    db = Path(root) / 'ledger.db'
    if not db.exists():
        return 0
    ledger = sqlite3.connect(f'file:{db}?mode=ro', uri=True)
    try:
        if ledger.execute("SELECT 1 FROM sqlite_master WHERE name='invoice_matches'").fetchone() is None:
            return 0
        rows = ledger.execute('''SELECT m.match_details_json, t.provenance_hash FROM invoice_matches m
            JOIN allocations a ON a.id=m.allocation_id JOIN transactions t ON t.id=a.transaction_id''').fetchall()
    finally:
        ledger.close()
    now, n = _now(), 0
    for details, provenance in rows:
        m = json.loads(details)
        if 'bill_date' not in m or 'vendor_original' not in m:
            continue
        key = document_key(m['vendor_original'], m.get('reference'), m['bill_date'], m.get('document_amount_cents', m.get('amount_cents')))
        conn.execute('INSERT OR IGNORE INTO matched_documents VALUES (?,?,?,?)', (fingerprint, key, provenance, now))
        n += 1
    return n


def documents_matched_elsewhere(conn, fingerprint, also_exclude=()):
    """Documentos vinculados por otros lotes vigentes; los lotes FAILED o reemplazados no reservan documentos."""
    rows = conn.execute("SELECT DISTINCT m.document_key, m.fingerprint FROM matched_documents m "
                        "LEFT JOIN statement_batches b ON b.fingerprint=m.fingerprint "
                        "WHERE m.fingerprint<>? AND COALESCE(b.status,'') <> 'FAILED'", (fingerprint,))
    return {key for key, fp in rows if fp not in also_exclude}


def guard_duplicates(plan, history):
    """Bloquea si alguna transacción del statement ya fue exportada desde otro statement."""
    keys = content_keys(plan['details'])
    hits = [(d, history[keys[d['provenance_hash']]]) for d in plan['details'] if keys[d['provenance_hash']] in history]
    if hits:
        sample = '; '.join(f"{d['date']} {d['amount_cents']/100:.2f} {' '.join(d['merchant_original'].split())[:30]} (lote {h['batch_id']})"
                           for d, h in hits[:5])
        raise BatchBlocked(f'{len(hits)} transacciones de este statement ya se exportaron desde otro statement; '
                           f'no se generan de nuevo. Ejemplos: {sample}')
