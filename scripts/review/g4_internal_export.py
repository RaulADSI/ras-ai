"""G4.4 deterministic local materialization; never reserves or exports operational allocations."""
import hashlib
import json
from pathlib import Path

from scripts.output.snapshot_csv import snapshot_csv_bytes
from scripts.persistence.ledger import Ledger
from scripts.review.service import ReviewService, digest, encoded, text, utcnow


class _Item:
    def __init__(self, source_item_id, amount_cents, currency, date, property_code,
                 vendor_name, gl_account, cash_account, description):
        self.allocation_id = source_item_id
        self.amount_cents = amount_cents
        self.currency = currency
        self.date = date
        self.property_code = property_code
        self.vendor_name = vendor_name
        self.gl_account = gl_account
        self.cash_account = cash_account
        self.description = description


def _append_event(conn, batch_id, event_type, evidence):
    evidence_hash = digest(encoded(evidence))
    conn.execute('''INSERT INTO g4_internal_export_events(batch_id,event_type,evidence_json,evidence_hash,created_at_utc)
                    VALUES (?,?,?,?,?)''', (batch_id,event_type,encoded(evidence),evidence_hash,utcnow()))
    return evidence_hash


def _ready_items(conn, candidate_ids):
    if not isinstance(candidate_ids, (list, tuple)) or not candidate_ids or any(not isinstance(value, str) or not value for value in candidate_ids):
        raise ValueError('Explicit non-empty candidate IDs are required')
    if len(set(candidate_ids)) != len(candidate_ids):
        raise ValueError('Duplicate candidate ID')
    service = ReviewService(conn)
    rows = []
    for candidate_id in sorted(candidate_ids):
        row = conn.execute('''SELECT c.candidate_hash,c.candidate_json,g.candidate_hash,g.outcome,g.evidence_hash
                              FROM g4_allocation_candidates c JOIN g4_financial_gate_results g ON g.candidate_id=c.candidate_id
                              WHERE c.candidate_id=?''', (candidate_id,)).fetchone()
        if not row or row[0] != row[2] or row[3] != 'READY_TO_IMPORT':
            raise ValueError('Candidate is unavailable or not READY_TO_IMPORT')
        candidate = json.loads(row[1]); transaction = candidate['transaction']; fractions = candidate['fractions']
        protected = dict(transaction=transaction, allocations=candidate['protected_allocations'],
                         exceptions=candidate['protected_exceptions'])
        if service.snapshot(candidate['transaction_id']) != encoded(protected):
            raise ValueError('Candidate protected facts changed after financial gate')
        request = service.request(candidate['request_id'])
        if request['company'] != candidate['company']:
            raise ValueError('Candidate company changed after financial gate')
        if not fractions or sum(part.get('amount_cents', 0) for part in fractions) != transaction[4]:
            raise ValueError('Candidate violates cent conservation')
        Ledger.validate_coverage_and_signs(transaction[4], [part.get('amount_cents') for part in fractions])
        classification = candidate['classification']
        for index, fraction in enumerate(fractions):
            if service.property(fraction['property_id'], request['company']) != fraction['accounting_code']:
                raise ValueError('Candidate property changed after financial gate')
            source_item_id = candidate_id + ':' + str(index)
            item = _Item(source_item_id, fraction['amount_cents'], transaction[5], transaction[6],
                         fraction['accounting_code'], classification['vendor_name'], classification['gl_account'],
                         classification['cash_account'], classification['description'])
            snapshot = dict(source_item_id=source_item_id, candidate_id=candidate_id, candidate_hash=row[0],
                            gate_evidence_hash=row[4], transaction_id=candidate['transaction_id'],
                            amount_cents=item.amount_cents, currency=item.currency, date=item.date,
                            property_code=item.property_code, vendor_name=item.vendor_name,
                            gl_account=item.gl_account, cash_account=item.cash_account, description=item.description)
            rows.append((item, snapshot))
    if len({item.allocation_id for item, _ in rows}) != len(rows):
        raise ValueError('Export source item collision')
    if len({item.currency for item, _ in rows}) != 1:
        raise ValueError('A controlled G4 export may contain one currency only')
    return rows


def _materialize(path, content):
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists():
        existing = path.read_bytes()
        if existing != content:
            raise ValueError('Existing controlled export bytes do not match its immutable snapshot')
        return True
    try:
        with path.open('xb') as stream:
            stream.write(content)
    except FileExistsError:
        return _materialize(path, content)
    return False


def export(conn, candidate_ids, output_dir, *, responsible, reason):
    """Create or recover exactly one local CSV for an explicit READY candidate set."""
    text(responsible, 'responsible')
    text(reason, 'reason', 4000)
    output_dir = Path(output_dir).resolve()
    rows = _ready_items(conn, candidate_ids)
    content = snapshot_csv_bytes([item for item, _ in rows])
    csv_sha256 = hashlib.sha256(content).hexdigest()
    snapshots = [snapshot for _, snapshot in rows]
    selection = dict(schema_version=1, candidate_ids=sorted(candidate_ids),
                     candidates=[dict(candidate_id=s['candidate_id'], candidate_hash=s['candidate_hash'],
                                           gate_evidence_hash=s['gate_evidence_hash']) for s in snapshots])
    selection_hash = digest(encoded(selection))
    authorization_hash = digest(encoded(dict(selection_hash=selection_hash, responsible=responsible, reason=reason)))
    batch_id = 'g4_internal_' + selection_hash[:32]
    path = output_dir / (batch_id + '.csv')
    snapshot = dict(selection=selection, currency=rows[0][0].currency, item_count=len(rows),
                    total_cents=sum(item.amount_cents for item, _ in rows), csv_sha256=csv_sha256,
                    csv_bytes=len(content), output_path=str(path))
    transaction_set_hash = digest(encoded([dict(transaction_id=s['transaction_id'], amount_cents=s['amount_cents'])
                                          for s in snapshots]))
    selection_snapshot_hash = digest(encoded(snapshot))
    rule_set_version = 'g4-financial-gate-v1'
    materialization = dict(batch_id=batch_id, csv_sha256=csv_sha256,
                           transaction_set_hash=transaction_set_hash,
                           selection_snapshot_hash=selection_snapshot_hash,
                           selection_snapshot=snapshot, rule_set_version=rule_set_version,
                           batch_total_cents=snapshot['total_cents'], generated_at_utc=utcnow(),
                           file_path=str(path))
    materialization_hash = digest(encoded(materialization))
    with Ledger(conn)._atomic():
        old = conn.execute('''SELECT authorization_hash,csv_sha256,output_path FROM g4_internal_export_batches
                              WHERE selection_hash=?''', (selection_hash,)).fetchone()
        if old:
            if old[0] != authorization_hash or old[1] != csv_sha256 or old[2] != str(path):
                raise ValueError('Existing controlled export has different authorization or materialization')
        else:
            conn.execute('''INSERT INTO g4_internal_export_batches VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)''',
                         (batch_id,selection_hash,authorization_hash,responsible,reason,snapshot['currency'],
                          snapshot['item_count'],snapshot['total_cents'],encoded(snapshot),csv_sha256,
                          len(content),str(path),utcnow()))
            conn.executemany('''INSERT INTO g4_internal_export_items VALUES (?,?,?,?,?,?,?,?,?)''',
                             [(batch_id,s['source_item_id'],s['candidate_id'],s['candidate_hash'],s['gate_evidence_hash'],
                               s['transaction_id'],s['amount_cents'],encoded(s),digest(encoded(s))) for s in snapshots])
            conn.execute('''INSERT INTO g4_csv_materializations VALUES (?,?,?,?,?,?,?,?,?,?)''',
                         (batch_id,csv_sha256,transaction_set_hash,selection_snapshot_hash,encoded(snapshot),
                          rule_set_version,snapshot['total_cents'],materialization['generated_at_utc'],str(path),materialization_hash))
            _append_event(conn,batch_id,'MATERIALIZATION_INTENT',dict(batch_id=batch_id,selection_hash=selection_hash,
                                                                         authorization_hash=authorization_hash,csv_sha256=csv_sha256))
            Ledger(conn)._audit('G4_INTERNAL_EXPORT_INTENDED',dict(batch_id=batch_id,selection_hash=selection_hash,
                                                                     csv_sha256=csv_sha256,item_count=len(rows)))
    existed = _materialize(path, content)
    with Ledger(conn)._atomic():
        already = conn.execute('SELECT 1 FROM g4_internal_export_events WHERE batch_id=? AND event_type=?',
                               (batch_id,'MATERIALIZED')).fetchone()
        if not already:
            _append_event(conn,batch_id,'MATERIALIZED',dict(batch_id=batch_id,csv_sha256=csv_sha256,
                                                              csv_bytes=len(content),output_path=str(path)))
            Ledger(conn)._audit('G4_INTERNAL_EXPORT_MATERIALIZED',dict(batch_id=batch_id,csv_sha256=csv_sha256,
                                                                         output_path=str(path)))
    stored = conn.execute('''SELECT transaction_set_hash,selection_snapshot_hash,rule_set_version,materialization_hash
                             FROM g4_csv_materializations WHERE batch_id=?''', (batch_id,)).fetchone()
    if not stored:
        raise RuntimeError('Controlled CSV materialization record is unavailable')
    transaction_set_hash, selection_snapshot_hash, rule_set_version, materialization_hash = stored
    return dict(batch_id=batch_id,selection_hash=selection_hash,csv_sha256=csv_sha256,
                item_count=len(rows),total_cents=snapshot['total_cents'],currency=snapshot['currency'],
                output_path=str(path),transaction_set_hash=transaction_set_hash,
                selection_snapshot_hash=selection_snapshot_hash,rule_set_version=rule_set_version,
                materialization_hash=materialization_hash,duplicate=existed)
