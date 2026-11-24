"""G4.3.2 evidence-only financial gate; never reserves, exports, or mutates allocations."""
import json
import uuid

from scripts.review.service import ReviewService, digest, encoded, utcnow

RULES_VERSION = 'g4-financial-gate-v1'

def _protected_change_codes(expected, live):
    codes = []
    if expected['transaction'][4] != live['transaction'][4]: codes.append('AMOUNT_CHANGED_AFTER_FREEZE')
    if expected['transaction'][5] != live['transaction'][5]: codes.append('CURRENCY_CHANGED_AFTER_FREEZE')
    if expected['transaction'][6] != live['transaction'][6]: codes.append('DATE_CHANGED_AFTER_FREEZE')
    old, now = expected['allocations'], live['allocations']
    if [(x[0],x[2]) for x in old] != [(x[0],x[2]) for x in now]: codes.append('PROPERTY_CHANGED_AFTER_FREEZE')
    if [(x[0],x[3]) for x in old] != [(x[0],x[3]) for x in now]: codes.append('VENDOR_CHANGED_AFTER_FREEZE')
    if [(x[0],x[4]) for x in old] != [(x[0],x[4]) for x in now]: codes.append('GL_CHANGED_AFTER_FREEZE')
    if expected != live: codes.append('PROTECTED_FACTS_CHANGED')
    return codes


def evaluate(conn, candidate_id):
    service = ReviewService(conn)
    with service.ledger._atomic():
        row = conn.execute('SELECT candidate_hash,candidate_json FROM g4_allocation_candidates WHERE candidate_id=?', (candidate_id,)).fetchone()
        if not row: raise ValueError('G4 candidate unavailable')
        candidate_hash, raw = row
        old = conn.execute('SELECT candidate_hash,outcome,reason_codes_json,evidence_hash FROM g4_financial_gate_results WHERE candidate_id=?', (candidate_id,)).fetchone()
        if old:
            if old[0] != candidate_hash: raise ValueError('Candidate version is obsolete')
            return dict(candidate_id=candidate_id, outcome=old[1], reason_codes=json.loads(old[2]), evidence_hash=old[3], duplicate=True)
        candidate = json.loads(raw); reasons = []
        tx = candidate['transaction_id']; transaction = candidate['transaction']; allocations = candidate['protected_allocations']
        expected = dict(transaction=transaction, allocations=allocations, exceptions=candidate['protected_exceptions'])
        ids = [a[0] for a in allocations]
        has_match = bool(ids and conn.execute(f"SELECT 1 FROM invoice_matches WHERE allocation_id IN ({','.join('?' for _ in ids)})", ids).fetchone())
        try:
            live = json.loads(service.snapshot(tx))
        except ValueError:
            # A linked invoice/exported allocation is itself a fail-closed gate
            # finding; preserve evidence instead of aborting without a result.
            live = expected
            reasons.append('EXISTING_INVOICE_MATCH' if has_match else 'ALLOCATION_NOT_REVIEWABLE')
        reasons.extend(_protected_change_codes(expected, live))
        if expected['exceptions'] != live['exceptions']:
            reasons.append('HISTORICAL_EXCEPTION_OR_BLOCKER')
        if not isinstance(transaction[4], int) or not transaction[4]: reasons.append('INVALID_AMOUNT')
        if not isinstance(transaction[5], str) or len(transaction[5]) != 3: reasons.append('INVALID_CURRENCY')
        if not isinstance(transaction[6], str) or len(transaction[6]) != 10: reasons.append('INVALID_DATE')
        fractions = candidate['fractions']
        if not fractions or sum(x.get('amount_cents', 0) for x in fractions) != transaction[4] or any(type(x.get('amount_cents')) is not int or not x['amount_cents'] or x['amount_cents'] * transaction[4] < 0 for x in fractions): reasons.append('CENT_CONSERVATION_FAILED')
        request = service.request(candidate['request_id']); classification = candidate['classification']
        if request['company'] != candidate.get('company'): reasons.append('COMPANY_CHANGED_AFTER_FREEZE')
        for field in ('vendor_name','gl_account','cash_account','description'):
            value = classification.get(field)
            if not isinstance(value, str) or not value.strip() or any(flag in value.upper() for flag in ('UNKNOWN','REVISAR','DEFAULT_GL')): reasons.append('INCOMPLETE_CLASSIFICATION'); break
        if candidate['blockers'] or candidate['protected_exceptions']: reasons.append('HISTORICAL_EXCEPTION_OR_BLOCKER')
        for fraction in fractions:
            try:
                if service.property(fraction['property_id'], request['company']) != fraction.get('accounting_code'):
                    reasons.append('PROPERTY_OR_COMPANY_INVALID'); break
            except ValueError:
                reasons.append('PROPERTY_OR_COMPANY_INVALID'); break
        if ids:
            marks = ','.join('?' for _ in ids)
            if conn.execute(f"SELECT 1 FROM export_items WHERE allocation_id IN ({marks})", ids).fetchone(): reasons.append('ALLOCATION_ALREADY_DELIVERED')
            if conn.execute(f"SELECT 1 FROM invoice_matches WHERE allocation_id IN ({marks})", ids).fetchone(): reasons.append('EXISTING_INVOICE_MATCH')
        outcome = 'READY_TO_IMPORT' if not reasons else 'REVIEW_REQUIRED'
        evidence = dict(candidate_id=candidate_id, candidate_hash=candidate_hash, rules_version=RULES_VERSION,
                        transaction_id=tx, freeze_sha256=candidate['freeze_sha256'], reason_codes=sorted(set(reasons)),
                        outcome=outcome)
        evidence_hash = digest(encoded(evidence)); reason_json = encoded(evidence['reason_codes'])
        conn.execute('INSERT INTO g4_financial_gate_results VALUES (?,?,?,?,?,?,?,?,?)',
                     (uuid.uuid4().hex,candidate_id,candidate_hash,RULES_VERSION,outcome,reason_json,encoded(evidence),evidence_hash,utcnow()))
        service.ledger._audit('G4_FINANCIAL_GATE_EVALUATED', evidence)
        return dict(candidate_id=candidate_id, outcome=outcome, reason_codes=evidence['reason_codes'], evidence_hash=evidence_hash, duplicate=False)
