"""G4.1 read-only, non-overwriting evidence freeze for an incremental G3 request."""
import hashlib
import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path


def canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':'), allow_nan=False)


def sha256_bytes(value):
    return hashlib.sha256(value).hexdigest()


def sha256_file(path):
    digest = hashlib.sha256()
    with Path(path).open('rb') as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b''):
            digest.update(block)
    return digest.hexdigest()


def _jsonable(row):
    return {key: row[key] for key in row.keys()}


def _write(path, value):
    Path(path).write_text(json.dumps(value, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')


def _db_files(database):
    database = Path(database)
    return [path for path in (database, Path(str(database) + '-wal'), Path(str(database) + '-shm')) if path.exists()]


def _db_hashes(database):
    return {path.name: sha256_file(path) for path in _db_files(database)}


def csv_inventory(root):
    root = Path(root)
    if not root.is_dir():
        raise ValueError('CSV root does not exist')
    rows = []
    for path in sorted(root.rglob('*.csv')):
        stat = path.stat()
        rows.append(dict(path=path.relative_to(root).as_posix(), size_bytes=stat.st_size,
                         sha256=sha256_file(path), mtime_utc=datetime.fromtimestamp(stat.st_mtime, timezone.utc).isoformat()))
    return rows


def _table(conn, sql, parameters=()):
    return [_jsonable(row) for row in conn.execute(sql, parameters)]


def _request_and_items(conn, request_id, expected_count, control_transaction_id):
    request = conn.execute('SELECT * FROM review_requests WHERE request_id=?', (request_id,)).fetchone()
    if request is None:
        raise ValueError('G3 request is unavailable')
    items = _table(conn, '''SELECT i.*,p.provenance_hash,p.file_hash,p.sheet_name,p.row_number,t.bank_id,t.account_ref,
                                   t.bank_reference,t.amount_cents,t.currency,t.original_date
                            FROM review_items i JOIN transaction_provenance p ON p.transaction_id=i.transaction_id
                            JOIN transactions t ON t.id=i.transaction_id
                            WHERE i.request_id=? ORDER BY i.transaction_id''', (request_id,))
    ids = [item['transaction_id'] for item in items]
    if len(items) != expected_count or len(set(ids)) != expected_count:
        raise ValueError(f'Expected exactly {expected_count} unique manifest items')
    if any(item['status'] != 'PENDING' for item in items):
        raise ValueError('Every G4 item must still be PENDING')
    control = next((item for item in items if item['transaction_id'] == control_transaction_id), None)
    if control is None or control['status'] != 'PENDING':
        raise ValueError(f'Control transaction {control_transaction_id} is not PENDING')
    return _jsonable(request), items


def _validate_g3_manifest(g3, request_id, items):
    if not isinstance(g3, dict) or g3.get('request_id') != request_id or not isinstance(g3.get('items'), list):
        raise ValueError('G3 manifest does not identify this request and its items')
    live = {item['transaction_id']: item['provenance_hash'] for item in items}
    manifest_items = g3['items']
    ids = [item.get('transaction_id') for item in manifest_items if isinstance(item, dict)]
    if len(ids) != len(manifest_items) or set(ids) != set(live) or len(set(ids)) != len(ids):
        raise ValueError('G3 manifest items differ from the live pending set')
    for item in manifest_items:
        provenance = item.get('provenance_hash', item.get('historical_provenance'))
        if provenance != live[item['transaction_id']]:
            raise ValueError('G3 manifest provenance differs from the ledger')


def _snapshot(conn, request_id, transaction_ids):
    marks = ','.join('?' for _ in transaction_ids)
    transaction_snapshot = _table(conn, f'''SELECT t.*,p.file_hash,p.sheet_name,p.row_number,p.provenance_hash
                                             FROM transactions t JOIN transaction_provenance p ON p.transaction_id=t.id
                                             WHERE t.id IN ({marks}) ORDER BY t.id''', transaction_ids)
    allocations = _table(conn, f'''SELECT * FROM allocations WHERE transaction_id IN ({marks}) ORDER BY id''', transaction_ids)
    allocation_ids = [row['id'] for row in allocations]
    allocation_marks = ','.join('?' for _ in allocation_ids) or 'NULL'
    decisions = _table(conn, f'''SELECT d.* FROM client_decisions d WHERE d.request_id=? ORDER BY d.decision_id''', (request_id,))
    submissions = _table(conn, 'SELECT * FROM review_submissions WHERE request_id=? ORDER BY submission_id', (request_id,))
    jobs = _table(conn, '''SELECT j.* FROM review_jobs j JOIN review_submissions s ON s.submission_id=j.submission_id
                            WHERE s.request_id=? ORDER BY j.submission_id''', (request_id,))
    batches = dict(export_batches=_table(conn, f'''SELECT DISTINCT b.* FROM export_batches b JOIN export_items e ON e.batch_id=b.batch_id
                                                    WHERE e.allocation_id IN ({allocation_marks}) ORDER BY b.batch_id''', allocation_ids),
                   export_items=_table(conn, f'''SELECT * FROM export_items WHERE allocation_id IN ({allocation_marks}) ORDER BY id''', allocation_ids),
                   incremental_gates=_table(conn, '''SELECT e.* FROM review_incremental_batch_events e
                                                       JOIN review_submissions s ON s.submission_id=e.submission_id
                                                       WHERE s.request_id=? ORDER BY e.event_id''', (request_id,)),
                   exceptions=_table(conn, f'''SELECT * FROM exceptions WHERE allocation_id IN ({allocation_marks}) ORDER BY exception_id''', allocation_ids))
    return transaction_snapshot, allocations, decisions, submissions, jobs, batches


def freeze(database, g3_manifest_path, output_dir, csv_root, *, expected_count=29, control_transaction_id=62, frozen_at=None):
    """Freeze G4.1 evidence without opening the ledger read-write or overwriting evidence."""
    database, g3_manifest_path, output_dir, csv_root = map(Path, (database, g3_manifest_path, output_dir, csv_root))
    if output_dir.exists():
        raise FileExistsError('G4 freeze evidence directory already exists')
    if not database.is_file() or not g3_manifest_path.is_file():
        raise ValueError('Database and G3 manifest must exist')
    if expected_count < 1 or control_transaction_id < 1:
        raise ValueError('Expected count and control transaction must be positive')
    g3_bytes = g3_manifest_path.read_bytes()
    g3 = json.loads(g3_bytes.decode('utf-8'))
    before_db, before_csv = _db_hashes(database), csv_inventory(csv_root)
    uri = database.resolve().as_uri() + '?mode=ro'
    conn = sqlite3.connect(uri, uri=True)
    conn.row_factory = sqlite3.Row
    try:
        request_id = g3.get('request_id') if isinstance(g3, dict) else None
        request, items = _request_and_items(conn, request_id, expected_count, control_transaction_id)
        _validate_g3_manifest(g3, request_id, items)
        tx_ids = [item['transaction_id'] for item in items]
        transactions, allocations, decisions, submissions, jobs, batches = _snapshot(conn, request_id, tx_ids)
        active_delivery = {'RESERVED', 'EXPORTED', 'IMPORTED', 'IMPORT_FAILED_REVIEW'}
        reserved = [row for row in batches['export_items'] if row['delivery_state'] in active_delivery]
        if reserved:
            raise ValueError('G4 items already have reserved, exported, or imported allocations')
        manifest_body = dict(schema_version=1, manifest_type='g4_financial_freeze', request_id=request_id,
                             frozen_at=frozen_at or datetime.now(timezone.utc).isoformat(timespec='seconds'),
                             g3_manifest_sha256=sha256_bytes(g3_bytes), expected_item_count=expected_count,
                             control_transaction_id=control_transaction_id, items=[dict(transaction_id=item['transaction_id'],
                             review_item_id=item['item_id'], provenance_hash=item['provenance_hash'], amount_cents=item['amount_cents'],
                             pending_status_at_freeze='PENDING') for item in items])
        manifest = dict(manifest_body, manifest_sha256=sha256_bytes(canonical(manifest_body).encode('utf-8')))
        ledger_snapshot = dict(database_files_before=before_db, request=request, review_items=items,
                               counts=dict(manifest_items=len(items), unique_transaction_ids=len(set(tx_ids)), pending_items=len(items),
                                           reserved_exported_imported_allocations=0))
    finally:
        conn.close()
    after_db, after_csv = _db_hashes(database), csv_inventory(csv_root)
    if before_db != after_db:
        raise RuntimeError('SQLite changed during read-only G4 freeze')
    if before_csv != after_csv:
        raise RuntimeError('CSV inventory changed during G4 freeze')
    # Directory creation itself is the non-overwrite boundary.  We deliberately
    # retain an incomplete directory after an I/O failure rather than risking an
    # overwrite or a second run that silently reuses partial evidence.
    output_dir.mkdir(parents=True, exist_ok=False)
    (output_dir / 'g3_manifest.json').write_bytes(g3_bytes)
    _write(output_dir / 'g4_manifest.json', manifest)
    _write(output_dir / 'ledger_snapshot.json', ledger_snapshot)
    _write(output_dir / 'transaction_snapshot.json', transactions)
    _write(output_dir / 'allocation_snapshot.json', allocations)
    _write(output_dir / 'decision_snapshot.json', decisions)
    _write(output_dir / 'submission_snapshot.json', submissions)
    _write(output_dir / 'job_snapshot.json', jobs)
    _write(output_dir / 'batch_snapshot.json', batches)
    _write(output_dir / 'csv_inventory.json', before_csv)
    artifact_hashes = {path.name: sha256_file(path) for path in sorted(output_dir.iterdir()) if path.is_file()}
    evidence_body = dict(schema_version=1, evidence_type='g4_freeze_evidence', g4_manifest_sha256=manifest['manifest_sha256'],
                         g3_manifest_file_sha256=sha256_bytes(g3_bytes), database_files_before=before_db,
                         database_files_after=after_db, sqlite_unchanged=True, csv_inventory_unchanged=True,
                         control_transaction_id=control_transaction_id, control_transaction_status='PENDING',
                         checks=ledger_snapshot['counts'], artifact_sha256=artifact_hashes)
    evidence = dict(evidence_body, evidence_sha256=sha256_bytes(canonical(evidence_body).encode('utf-8')))
    _write(output_dir / 'freeze_evidence.json', evidence)
    return dict(output_dir=str(output_dir), manifest_items=len(items), manifest_sha256=manifest['manifest_sha256'],
                evidence_sha256=evidence['evidence_sha256'], sqlite_unchanged=True, csv_inventory_unchanged=True)
