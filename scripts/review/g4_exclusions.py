"""Immutable, policy-bound G4 exclusion evidence; never creates a gate result."""
import json

from scripts.review.service import digest, encoded, exact_keys, text, utcnow


def _sha256(value, field):
    text(value, field)
    if len(value) != 64 or any(char not in '0123456789abcdef' for char in value):
        raise ValueError(f'Invalid {field}')
    return value


def register_complete_statement_scope(conn, scope, *, registered_by):
    """Register immutable evidence of one complete frozen AMEX statement scope.

    Registration is deliberately separate from a human exclusion decision.  A
    missing or unverified scope cannot be used as proof that a transaction is
    outside a statement.
    """
    text(registered_by, 'registered_by')
    exact_keys(scope, ('scope_id', 'reconciliation_freeze_sha256', 'statement_id',
                       'statement_manifest_sha256', 'completeness_evidence_sha256',
                       'transactions', 'evidence_reference'))
    for field in ('scope_id', 'statement_id', 'evidence_reference'):
        text(scope[field], field, 2000)
    for field in ('reconciliation_freeze_sha256', 'statement_manifest_sha256', 'completeness_evidence_sha256'):
        _sha256(scope[field], field)
    identities = scope['transactions']
    if not isinstance(identities, list) or not identities:
        raise ValueError('Statement scope requires transaction identities')
    normalized, ids, provenances = [], set(), set()
    for identity in identities:
        exact_keys(identity, ('transaction_id', 'provenance_hash'))
        tx, provenance = identity['transaction_id'], identity['provenance_hash']
        if type(tx) is not int or tx <= 0 or tx in ids:
            raise ValueError('Statement scope requires unique positive transaction IDs')
        _sha256(provenance, 'statement transaction provenance_hash')
        if provenance in provenances:
            raise ValueError('Statement scope requires unique provenance hashes')
        live = conn.execute('SELECT provenance_hash FROM transaction_provenance WHERE transaction_id=?', (tx,)).fetchone()
        if not live or live[0] != provenance:
            raise ValueError('Statement scope identity does not match ledger provenance')
        ids.add(tx); provenances.add(provenance); normalized.append(dict(transaction_id=tx, provenance_hash=provenance))
    canonical = dict(reconciliation_freeze_sha256=scope['reconciliation_freeze_sha256'],
                     statement_id=scope['statement_id'], statement_manifest_sha256=scope['statement_manifest_sha256'],
                     completeness_evidence_sha256=scope['completeness_evidence_sha256'],
                     transactions=sorted(normalized, key=lambda row: row['transaction_id']), evidence_reference=scope['evidence_reference'])
    scope_hash = digest(encoded(canonical))
    old = conn.execute('SELECT scope_hash FROM g4_frozen_statement_scopes WHERE scope_id=?', (scope['scope_id'],)).fetchone()
    if old:
        if old[0] != scope_hash:
            raise ValueError('Statement scope ID reused with different content')
        return dict(scope_id=scope['scope_id'], scope_hash=scope_hash, duplicate=True)
    if conn.execute('SELECT 1 FROM g4_frozen_statement_scopes WHERE reconciliation_freeze_sha256=? AND statement_id=?',
                    (scope['reconciliation_freeze_sha256'], scope['statement_id'])).fetchone():
        raise ValueError('Frozen statement already has registered scope evidence')
    conn.execute('''INSERT INTO g4_frozen_statement_scopes VALUES (?,?,?,?,?,?,?,?,?,?,?)''',
                 (scope['scope_id'], scope['reconciliation_freeze_sha256'], scope['statement_id'],
                  scope['statement_manifest_sha256'], 'COMPLETE_VERIFIED', scope['completeness_evidence_sha256'],
                  encoded(sorted(normalized, key=lambda row: row['transaction_id'])), scope_hash, scope['evidence_reference'], registered_by, utcnow()))
    return dict(scope_id=scope['scope_id'], scope_hash=scope_hash, duplicate=False)


def validate_and_record(conn, *, decision_id, request_id, transaction_id, provenance_hash,
                        freeze_sha256, payload, operator, decided_at_utc):
    """Fail closed unless the approved rule and complete frozen scope prove exclusion."""
    exact_keys(payload, ('rule_id', 'rule_version', 'scope_id', 'evidence_reference'))
    text(payload['rule_id'], 'rule_id')
    if type(payload['rule_version']) is not int or payload['rule_version'] <= 0:
        raise ValueError('Invalid exclusion rule version')
    for field in ('scope_id', 'evidence_reference'):
        text(payload[field], field, 2000)
    rule = conn.execute('''SELECT status,effective_from_utc,effective_to_utc,content_hash
                           FROM g4_exclusion_rules WHERE rule_id=? AND rule_version=?''',
                        (payload['rule_id'], payload['rule_version'])).fetchone()
    if not rule or rule[0] != 'ACTIVE' or decided_at_utc < rule[1] or (rule[2] and decided_at_utc > rule[2]):
        raise ValueError('Exclusion rule is unavailable or ineffective')
    if conn.execute('SELECT 1 FROM g4_exclusion_rule_withdrawals WHERE rule_id=? AND rule_version=?',
                    (payload['rule_id'], payload['rule_version'])).fetchone():
        raise ValueError('Exclusion rule has been withdrawn')
    scope = conn.execute('''SELECT reconciliation_freeze_sha256,statement_id,statement_manifest_sha256,
                                   complete_verification_status,completeness_evidence_sha256,transaction_identities_json,
                                   scope_hash,evidence_reference
                            FROM g4_frozen_statement_scopes WHERE scope_id=?''', (payload['scope_id'],)).fetchone()
    if not scope:
        raise ValueError('Complete frozen statement scope evidence is required')
    if scope[0] != freeze_sha256 or scope[3] != 'COMPLETE_VERIFIED':
        raise ValueError('Statement scope does not verify this frozen reconciliation')
    if any(identity['transaction_id'] == transaction_id or identity['provenance_hash'] == provenance_hash
           for identity in json.loads(scope[5])):
        raise ValueError('Transaction belongs to the frozen AMEX statement and cannot be excluded')
    evidence = dict(schema_version=1, decision_id=decision_id, request_id=request_id,
                    transaction_id=transaction_id, provenance_hash=provenance_hash, freeze_sha256=freeze_sha256,
                    rule_id=payload['rule_id'], rule_version=payload['rule_version'], rule_content_hash=rule[3],
                    scope_id=payload['scope_id'], statement_id=scope[1], statement_manifest_sha256=scope[2],
                    complete_verification_status=scope[3], completeness_evidence_sha256=scope[4],
                    scope_hash=scope[6], scope_evidence_reference=scope[7],
                    decision_evidence_reference=payload['evidence_reference'], operator=operator,
                    decided_at_utc=decided_at_utc)
    evidence_hash = digest(encoded(evidence))
    conn.execute('''INSERT INTO g4_exclusion_evidence VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)''',
                 (decision_id, payload['rule_id'], payload['rule_version'], rule[3], payload['scope_id'], scope[1],
                  scope[2], transaction_id, provenance_hash, freeze_sha256, encoded(evidence), evidence_hash, decided_at_utc))
    return dict(evidence_hash=evidence_hash, rule_content_hash=rule[3], scope_hash=scope[6])
