"""G4.2 human resolutions: immutable intent, never financial eligibility."""
import json
import uuid

from scripts.review.g4_exclusions import validate_and_record
from scripts.review.service import ReviewService, distribute, digest, encoded, exact_keys, text, utcnow


def _freeze(path):
    manifest = json.loads(path.read_text(encoding='utf-8'))
    body = dict(manifest); stored = body.pop('manifest_sha256', None)
    if not isinstance(stored, str) or digest(encoded(body)) != stored or manifest.get('manifest_type') != 'g4_financial_freeze':
        raise ValueError('Invalid G4 freeze manifest')
    return manifest


def submit(conn, freeze_path, payload, *, operator):
    """Persist valid human intent and enqueue only recalculation work."""
    text(operator, 'operator')
    exact_keys(payload, ('submission_id', 'request_id', 'request_version', 'responses'))
    freeze = _freeze(freeze_path)
    if payload['request_id'] != freeze['request_id'] or type(payload['request_version']) is not int:
        raise ValueError('Resolution does not match frozen request')
    text(payload['submission_id'], 'submission_id')
    payload_hash = digest(encoded(dict(payload=payload, operator=operator, freeze=freeze['manifest_sha256'])))
    frozen = {row['transaction_id']: row for row in freeze['items']}
    if not isinstance(payload['responses'], list) or not payload['responses']:
        raise ValueError('Resolution requires responses')
    service = ReviewService(conn)
    with service.ledger._atomic():
        old = conn.execute('SELECT payload_hash,result_json FROM g4_resolution_submissions WHERE submission_id=?', (payload['submission_id'],)).fetchone()
        if old:
            if old[0] != payload_hash: raise ValueError('Submission ID reused with different content')
            return json.loads(old[1])
        request = service.request(payload['request_id'])
        if request['version'] != payload['request_version']:
            raise ValueError('Request version is stale')
        responses, exclusions, seen, queued = [], [], set(), 0
        for response in payload['responses']:
            action = response.get('decision') if isinstance(response, dict) else None
            fields = {'ASSIGN_PROPERTY': ('property_id',), 'SPLIT': ('allocations',), 'PENDING': (),
                      'EXCLUDED': ('exclusion',)}
            if action not in fields: raise ValueError('Unsupported decision')
            exact_keys(response, ('transaction_id','decision') + fields[action], ('notes',))
            tx = response['transaction_id']
            if type(tx) is not int or tx in seen or tx not in frozen: raise ValueError('Invalid, duplicate, or non-frozen transaction')
            seen.add(tx); notes = response.get('notes', '')
            if not isinstance(notes, str) or len(notes) > 4000 or (action == 'EXCLUDED' and not notes.strip()): raise ValueError('Invalid exclusion reason or notes')
            live = conn.execute('SELECT provenance_hash FROM transaction_provenance WHERE transaction_id=?', (tx,)).fetchone()
            if not live or live[0] != frozen[tx]['provenance_hash']: raise ValueError('Transaction provenance changed since freeze')
            status = conn.execute('SELECT status FROM review_items WHERE request_id=? AND transaction_id=?', (request['request_id'], tx)).fetchone()
            if not status or status[0] != 'PENDING': raise ValueError('Transaction is no longer pending')
            existing = conn.execute('SELECT 1 FROM g4_resolution_decisions WHERE freeze_sha256=? AND transaction_id=?', (freeze['manifest_sha256'], tx)).fetchone()
            if existing: raise ValueError('Frozen transaction already resolved')
            amount = frozen[tx]['amount_cents']; fractions = []
            if action == 'ASSIGN_PROPERTY': fractions = [dict(property_id=response['property_id'], amount_cents=amount)]
            if action == 'SPLIT': fractions = distribute(amount, response['allocations'])
            for fraction in fractions: fraction['accounting_code'] = service.property(fraction['property_id'], request['company'])
            decision_id, decided_at = uuid.uuid4().hex, utcnow()
            responses.append((decision_id, payload['submission_id'], request['request_id'], tx, live[0], freeze['manifest_sha256'], request['version'], action,
                              response.get('property_id'), encoded(fractions), notes, operator, decided_at))
            if action == 'EXCLUDED':
                exclusions.append(dict(decision_id=decision_id, transaction_id=tx, provenance_hash=live[0],
                                       exclusion=response['exclusion'], decided_at_utc=decided_at))
            queued += bool(fractions)
        result = dict(submission_id=payload['submission_id'], decisions=len(responses), reprocess_queued=queued,
                      exclusions_evidenced=len(exclusions), financial_gate='NOT_RUN', ready_to_import_written=False)
        conn.execute('INSERT INTO g4_resolution_submissions VALUES (?,?,?,?,?,?,?,?)', (payload['submission_id'], request['request_id'], freeze['manifest_sha256'], request['version'], payload_hash, operator, utcnow(), encoded(result)))
        conn.executemany('INSERT INTO g4_resolution_decisions VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)', responses)
        for exclusion in exclusions:
            validate_and_record(conn, decision_id=exclusion['decision_id'], request_id=request['request_id'],
                                transaction_id=exclusion['transaction_id'], provenance_hash=exclusion['provenance_hash'],
                                freeze_sha256=freeze['manifest_sha256'], payload=exclusion['exclusion'],
                                operator=operator, decided_at_utc=exclusion['decided_at_utc'])
        conn.executemany("INSERT INTO g4_reprocess_requests VALUES (?, 'QUEUED', ?)", [(row[0], utcnow()) for row in responses if row[7] in ('ASSIGN_PROPERTY','SPLIT')])
        service.ledger._audit('G4_HUMAN_RESOLUTION_PERSISTED', dict(request_id=request['request_id'], freeze_sha256=freeze['manifest_sha256'], decisions=len(responses), queued=queued))
        return result
