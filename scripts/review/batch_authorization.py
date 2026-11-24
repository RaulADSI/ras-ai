"""Explicit authorization gate for internal incremental review batches."""
import hashlib
import json

from scripts.output.bulk_bill_generator import publish_reserved_batch
from scripts.persistence.ledger import Ledger
from scripts.review.service import text, utcnow


PENDING = 'INCREMENTAL_BATCH_PENDING_AUTHORIZATION'
AUTHORIZED = 'AUTHORIZED'
PUBLISHED = 'PUBLISHED_INTERNAL'
ACTIVE_DELIVERY_STATES = ('RESERVED', 'EXPORTED', 'IMPORTED', 'IMPORT_FAILED_REVIEW')


def _encoded(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), ensure_ascii=False, allow_nan=False)


def _digest(value):
    return hashlib.sha256(_encoded(value).encode('utf-8')).hexdigest()


def _gate_id(submission_id):
    return 'incremental-' + hashlib.sha256(submission_id.encode('utf-8')).hexdigest()[:32]


def _allocation_snapshot(conn, allocation_ids):
    if not allocation_ids:
        return []
    placeholders = ','.join('?' for _ in allocation_ids)
    rows = conn.execute(f'''SELECT a.id,a.transaction_id,a.amount_cents,a.property_code,a.vendor_name,
                                   a.gl_account,a.cash_account,a.description,a.eligibility_state
                            FROM allocations a WHERE a.id IN ({placeholders}) ORDER BY a.id''', allocation_ids).fetchall()
    if len(rows) != len(allocation_ids):
        raise ValueError('Incremental allocation disappeared')
    return [dict(allocation_id=row[0], transaction_id=row[1], amount_cents=row[2], property_code=row[3],
                 vendor_name=row[4], gl_account=row[5], cash_account=row[6], description=row[7],
                 eligibility_state=row[8]) for row in rows]


def _append(conn, *, gate_id, submission_id, status, allocation_ids, evidence_hash, responsible, reason,
            batch_id=None, result=None):
    conn.execute('''INSERT INTO review_incremental_batch_events
                    (gate_id,submission_id,status,allocation_ids_json,evidence_hash,responsible,reason,batch_id,result_json,created_at)
                    VALUES (?,?,?,?,?,?,?,?,?,?)''',
                 (gate_id, submission_id, status, _encoded(allocation_ids), evidence_hash, responsible, reason,
                  batch_id, _encoded(result or {}), utcnow()))


def _latest(conn, gate_id):
    row = conn.execute('''SELECT submission_id,status,allocation_ids_json,evidence_hash,responsible,reason,batch_id,result_json
                          FROM review_incremental_batch_events WHERE gate_id=? ORDER BY event_id DESC LIMIT 1''',
                       (gate_id,)).fetchone()
    if not row:
        raise ValueError('Incremental batch gate unavailable')
    return dict(submission_id=row[0], status=row[1], allocation_ids=json.loads(row[2]), evidence_hash=row[3],
                responsible=row[4], reason=row[5], batch_id=row[6], result=json.loads(row[7]))


def create_pending_gate(conn, submission_id):
    """Record newly eligible allocations after successful reprocessing, never publish them."""
    gate_id = _gate_id(submission_id)
    existing = conn.execute('SELECT 1 FROM review_incremental_batch_events WHERE gate_id=?', (gate_id,)).fetchone()
    if existing:
        return gate_id
    rows = conn.execute('''SELECT DISTINCT a.id FROM review_decision_allocations r
                           JOIN allocations a ON a.id=r.allocation_id
                           WHERE r.decision_id IN (SELECT decision_id FROM client_decisions WHERE submission_id=?)
                             AND a.eligibility_state='READY_TO_IMPORT'
                             AND NOT EXISTS (SELECT 1 FROM export_items e WHERE e.allocation_id=a.id
                                             AND e.delivery_state IN ('RESERVED','EXPORTED','IMPORTED','IMPORT_FAILED_REVIEW'))
                           ORDER BY a.id''', (submission_id,)).fetchall()
    allocation_ids = [row[0] for row in rows]
    if not allocation_ids:
        return None
    snapshot = _allocation_snapshot(conn, allocation_ids)
    evidence_hash = _digest(dict(submission_id=submission_id, allocations=snapshot))
    _append(conn, gate_id=gate_id, submission_id=submission_id, status=PENDING, allocation_ids=allocation_ids,
            evidence_hash=evidence_hash, responsible='system', reason='Client reprocessing completed; explicit batch authorization required')
    Ledger(conn)._audit('INCREMENTAL_BATCH_PENDING_AUTHORIZATION',
                        dict(gate_id=gate_id, submission_id=submission_id, allocation_ids=allocation_ids,
                             evidence_hash=evidence_hash))
    return gate_id


def _verify_current_snapshot(conn, event):
    snapshot = _allocation_snapshot(conn, event['allocation_ids'])
    if any(row['eligibility_state'] != 'READY_TO_IMPORT' for row in snapshot):
        raise ValueError('Incremental allocation is no longer eligible')
    placeholders = ','.join('?' for _ in event['allocation_ids'])
    reserved = conn.execute(f'''SELECT 1 FROM export_items WHERE allocation_id IN ({placeholders})
                                AND delivery_state IN ('RESERVED','EXPORTED','IMPORTED','IMPORT_FAILED_REVIEW')''',
                            event['allocation_ids']).fetchone()
    if reserved:
        raise ValueError('Incremental allocation already reserved or exported')
    if _digest(dict(submission_id=event['submission_id'], allocations=snapshot)) != event['evidence_hash']:
        raise ValueError('Incremental allocation evidence changed')


def _existing_batch_for(conn, allocation_ids):
    placeholders = ','.join('?' for _ in allocation_ids)
    candidates = conn.execute(f'''SELECT batch_id FROM export_items WHERE allocation_id IN ({placeholders})
                                  GROUP BY batch_id HAVING COUNT(DISTINCT allocation_id)=?''',
                              (*allocation_ids, len(allocation_ids))).fetchall()
    for batch_id, in candidates:
        ids = [row[0] for row in conn.execute('SELECT allocation_id FROM export_items WHERE batch_id=? ORDER BY allocation_id', (batch_id,))]
        if ids == allocation_ids:
            return batch_id
    return None


def authorize_incremental_batch(conn, gate_id, *, responsible, reason, output_dir):
    """Consume one explicit authorization and publish exactly its frozen allocation set."""
    text(responsible, 'responsible')
    text(reason, 'reason', 4000)
    event = _latest(conn, gate_id)
    if event['status'] == PUBLISHED:
        return event['result']
    if event['status'] == PENDING:
        _verify_current_snapshot(conn, event)
        with Ledger(conn)._atomic():
            _append(conn, gate_id=gate_id, submission_id=event['submission_id'], status=AUTHORIZED,
                    allocation_ids=event['allocation_ids'], evidence_hash=event['evidence_hash'],
                    responsible=responsible, reason=reason)
            Ledger(conn)._audit('INCREMENTAL_BATCH_AUTHORIZED',
                                dict(gate_id=gate_id, submission_id=event['submission_id'], responsible=responsible))
        event = _latest(conn, gate_id)
    if event['status'] != AUTHORIZED:
        raise ValueError('Incremental batch gate is not authorizable')
    batch_id = _existing_batch_for(conn, event['allocation_ids'])
    ledger = Ledger(conn)
    if batch_id is None:
        batch_id, snapshot = ledger.reserve_batch(event['allocation_ids'])
        if batch_id is None:
            raise ValueError('Incremental allocation is no longer reservable')
    else:
        snapshot = ledger.get_snapshot(batch_id)
    path = publish_reserved_batch(ledger, batch_id, output_dir)
    result = dict(gate_id=gate_id, batch_id=batch_id, file_path=str(path), items=len(snapshot),
                  file_hash=hashlib.sha256(path.read_bytes()).hexdigest())
    with ledger._atomic():
        latest = _latest(conn, gate_id)
        if latest['status'] == PUBLISHED:
            return latest['result']
        _append(conn, gate_id=gate_id, submission_id=event['submission_id'], status=PUBLISHED,
                allocation_ids=event['allocation_ids'], evidence_hash=event['evidence_hash'],
                responsible=event['responsible'], reason=event['reason'], batch_id=batch_id, result=result)
        ledger._audit('INCREMENTAL_BATCH_PUBLISHED_INTERNAL', result)
    return result


def publish_incremental(conn, output_dir, *, gate_id, responsible, reason):
    """Compatibility entry point: publication is impossible without explicit authorization."""
    return authorize_incremental_batch(conn, gate_id, responsible=responsible, reason=reason, output_dir=output_dir)
