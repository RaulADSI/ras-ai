"""G4.3.1 deterministic candidates; deliberately does not decide eligibility."""
import json
import uuid

from scripts.review.g4_resolution import _freeze
from scripts.review.service import ReviewService, digest, encoded, utcnow


def build(conn, freeze_path, decision_id):
    freeze = _freeze(freeze_path)
    service = ReviewService(conn)
    with service.ledger._atomic():
        row = conn.execute('''SELECT d.decision_id,d.request_id,d.transaction_id,d.provenance_hash,d.freeze_sha256,d.decision,
                                      d.allocations_json,i.snapshot_json,i.context_json,q.status
                               FROM g4_resolution_decisions d JOIN review_items i ON i.request_id=d.request_id AND i.transaction_id=d.transaction_id
                               JOIN g4_reprocess_requests q ON q.decision_id=d.decision_id WHERE d.decision_id=?''', (decision_id,)).fetchone()
        if not row or row[9] != 'QUEUED':
            raise ValueError('Queued G4 reprocess request unavailable')
        decision_id, request_id, tx, provenance, freeze_hash, action, fractions_json, snapshot, context_json, _ = row
        if freeze_hash != freeze['manifest_sha256'] or tx not in {x['transaction_id'] for x in freeze['items']}:
            raise ValueError('Decision does not belong to this freeze')
        freeze_item = next(x for x in freeze['items'] if x['transaction_id'] == tx)
        live = conn.execute('SELECT provenance_hash FROM transaction_provenance WHERE transaction_id=?', (tx,)).fetchone()
        if not live or live[0] != provenance or provenance != freeze_item['provenance_hash']:
            raise ValueError('Provenance changed after freeze')
        if service.snapshot(tx) != snapshot:
            raise ValueError('Protected transaction facts changed after freeze')
        facts, fractions, context = json.loads(snapshot), json.loads(fractions_json), json.loads(context_json)
        if facts['transaction'][4] != freeze_item['amount_cents'] or sum(x['amount_cents'] for x in fractions) != facts['transaction'][4]:
            raise ValueError('Candidate fails exact cent conservation')
        candidate = dict(schema_version=1, candidate_type='g4_allocation_candidate', decision_id=decision_id,
                         request_id=request_id, transaction_id=tx, freeze_sha256=freeze_hash, action=action,
                         company=service.request(request_id)['company'],
                         transaction=facts['transaction'], protected_allocations=facts['allocations'],
                         protected_exceptions=facts['exceptions'], classification=context['classification'],
                         blockers=context['blockers'], fractions=fractions)
        candidate_hash = digest(encoded(candidate))
        old = conn.execute('SELECT candidate_hash,candidate_json FROM g4_allocation_candidates WHERE decision_id=?', (decision_id,)).fetchone()
        if old:
            if old[0] != candidate_hash or old[1] != encoded(candidate):
                raise ValueError('Existing candidate differs from deterministic input')
            return dict(candidate_id=conn.execute('SELECT candidate_id FROM g4_allocation_candidates WHERE decision_id=?', (decision_id,)).fetchone()[0], candidate_hash=candidate_hash, duplicate=True, eligibility='NOT_EVALUATED')
        candidate_id = uuid.uuid4().hex
        conn.execute('INSERT INTO g4_allocation_candidates VALUES (?,?,?,?,?,?,?,?)',
                     (candidate_id, decision_id, request_id, tx, freeze_hash, candidate_hash, encoded(candidate), utcnow()))
        service.ledger._audit('G4_ALLOCATION_CANDIDATE_BUILT', dict(candidate_id=candidate_id, decision_id=decision_id, candidate_hash=candidate_hash))
        return dict(candidate_id=candidate_id, candidate_hash=candidate_hash, duplicate=False, eligibility='NOT_EVALUATED')
