"""Approved, immutable company/property/GL assignment rules for AMEX.

The catalog only produces auditable ``AUTO_CLASSIFIED`` or
``REVIEW_REQUIRED`` evidence.  It deliberately cannot modify allocations,
create a G4 candidate, invoke the financial gate, reserve an item, or export.
Those steps retain their separate G4 contracts.
"""
import json

from scripts.ingestion.amex_ledger_adapter import read_amex_activity_csv
from scripts.review.service import ReviewService, digest, encoded, exact_keys, text, utcnow


MATCH_FIELDS = ('merchant', 'cardholder', 'account_ref', 'source_company')
ASSIGNMENT_FIELDS = ('company', 'property_id', 'gl_account', 'vendor_name', 'cash_account', 'description')


def _sha256(value, field):
    text(value, field)
    if len(value) != 64 or any(character not in '0123456789abcdef' for character in value):
        raise ValueError(f'Invalid {field}')
    return value


def _timestamp(value, field):
    text(value, field)
    if not value.endswith('Z'):
        raise ValueError(f'{field} must be UTC')
    return value


def _rule_body(rule, *, verify_approval=True):
    exact_keys(rule, ('rule_id', 'rule_version', 'status', 'effective_from_utc', 'effective_to_utc',
                      'match', 'assignment', 'evidence_requirements', 'approval'))
    text(rule['rule_id'], 'rule_id')
    if type(rule['rule_version']) is not int or rule['rule_version'] <= 0:
        raise ValueError('Invalid rule_version')
    if rule['status'] != 'ACTIVE':
        raise ValueError('New assignment rules must be ACTIVE; retirement is append-only')
    _timestamp(rule['effective_from_utc'], 'effective_from_utc')
    if rule['effective_to_utc'] is not None:
        _timestamp(rule['effective_to_utc'], 'effective_to_utc')
        if rule['effective_to_utc'] <= rule['effective_from_utc']:
            raise ValueError('Invalid rule effective period')
    match = rule['match']
    if not isinstance(match, dict) or not match or set(match) - set(MATCH_FIELDS):
        raise ValueError('Rule match must use one or more approved exact source fields')
    for field, value in match.items():
        text(value, f'match.{field}', 2000)
    assignment = rule['assignment']
    exact_keys(assignment, ASSIGNMENT_FIELDS)
    for field in ASSIGNMENT_FIELDS:
        text(assignment[field], f'assignment.{field}', 2000)
    requirements = rule['evidence_requirements']
    if not isinstance(requirements, list) or not requirements or any(not isinstance(value, str) or not value.strip() for value in requirements):
        raise ValueError('Explicit evidence requirements are required')
    approval = rule['approval']
    exact_keys(approval, ('authority', 'approved_by', 'approved_at_utc', 'approval_reference', 'approval_evidence_sha256',
                          'approved_content_hash'))
    if approval['authority'] != 'Accounting Rentify':
        raise ValueError('Only Accounting Rentify may approve accounting assignment rules')
    for field in ('authority', 'approved_by', 'approval_reference'):
        text(approval[field], f'approval.{field}', 2000)
    _timestamp(approval['approved_at_utc'], 'approval.approved_at_utc')
    _sha256(approval['approval_evidence_sha256'], 'approval.approval_evidence_sha256')
    body = dict(rule_id=rule['rule_id'], rule_version=rule['rule_version'], status=rule['status'],
                effective_from_utc=rule['effective_from_utc'], effective_to_utc=rule['effective_to_utc'],
                match=dict(sorted(match.items())), assignment=assignment,
                evidence_requirements=requirements)
    content_hash = digest(encoded(body))
    if verify_approval and approval['approved_content_hash'] != content_hash:
        raise ValueError('Approval does not cover this exact rule content')
    return body, content_hash


def rule_content_hash(rule):
    """Return the canonical content hash that Accounting Rentify approves."""
    return _rule_body(rule, verify_approval=False)[1]


def register_rule(conn, rule):
    """Persist one Accounting Rentify-approved rule or repeat it idempotently."""
    body, content_hash = _rule_body(rule)
    approval = rule['approval']
    service = ReviewService(conn)
    with service.ledger._atomic():
        property_code = service.property(body['assignment']['property_id'], body['assignment']['company'])
        # The approved property identity must remain the rule's immutable target.
        if not property_code:
            raise ValueError('Rule property is unavailable')
        old = conn.execute('SELECT content_hash FROM g4_accounting_assignment_rules WHERE rule_id=? AND rule_version=?',
                           (body['rule_id'], body['rule_version'])).fetchone()
        if old:
            if old[0] != content_hash:
                raise ValueError('Rule version reused with different content')
            return dict(rule_id=body['rule_id'], rule_version=body['rule_version'], content_hash=content_hash, duplicate=True)
        conn.execute('''INSERT INTO g4_accounting_assignment_rules VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)''',
                     (body['rule_id'], body['rule_version'], body['status'], body['effective_from_utc'], body['effective_to_utc'],
                      encoded(body['match']), encoded(body['assignment']), encoded(body['evidence_requirements']),
                      approval['authority'], approval['approved_by'], approval['approved_at_utc'], approval['approval_reference'],
                      approval['approval_evidence_sha256'], encoded(body), content_hash))
        service.ledger._audit('G4_ACCOUNTING_ASSIGNMENT_RULE_REGISTERED',
                              dict(rule_id=body['rule_id'], rule_version=body['rule_version'], content_hash=content_hash,
                                   approved_by=approval['approved_by']))
        return dict(rule_id=body['rule_id'], rule_version=body['rule_version'], content_hash=content_hash, duplicate=False)


def withdraw_rule(conn, payload):
    """Append a withdrawal; historical rules and evaluations remain immutable."""
    exact_keys(payload, ('withdrawal_id', 'rule_id', 'rule_version', 'withdrawn_by', 'withdrawn_at_utc',
                         'reason', 'approval_reference', 'evidence_sha256'))
    for field in ('withdrawal_id', 'rule_id', 'withdrawn_by', 'reason', 'approval_reference'):
        text(payload[field], field, 2000)
    if type(payload['rule_version']) is not int or payload['rule_version'] <= 0:
        raise ValueError('Invalid rule_version')
    _timestamp(payload['withdrawn_at_utc'], 'withdrawn_at_utc')
    _sha256(payload['evidence_sha256'], 'evidence_sha256')
    service = ReviewService(conn)
    with service.ledger._atomic():
        if not conn.execute('SELECT 1 FROM g4_accounting_assignment_rules WHERE rule_id=? AND rule_version=?',
                            (payload['rule_id'], payload['rule_version'])).fetchone():
            raise ValueError('Rule unavailable')
        old = conn.execute('SELECT withdrawal_id FROM g4_accounting_assignment_rule_withdrawals WHERE rule_id=? AND rule_version=?',
                           (payload['rule_id'], payload['rule_version'])).fetchone()
        if old:
            if old[0] != payload['withdrawal_id']:
                raise ValueError('Rule already withdrawn')
            return dict(withdrawal_id=old[0], duplicate=True)
        conn.execute('INSERT INTO g4_accounting_assignment_rule_withdrawals VALUES (?,?,?,?,?,?,?,?)',
                     tuple(payload[field] for field in ('withdrawal_id', 'rule_id', 'rule_version', 'withdrawn_by',
                                                        'withdrawn_at_utc', 'reason', 'approval_reference', 'evidence_sha256')))
        service.ledger._audit('G4_ACCOUNTING_ASSIGNMENT_RULE_WITHDRAWN', payload)
        return dict(withdrawal_id=payload['withdrawal_id'], duplicate=False)


def _active_rules(conn, evaluated_at_utc):
    rows = conn.execute('''SELECT rule_id,rule_version,effective_from_utc,effective_to_utc,match_json,assignment_json,content_hash
                           FROM g4_accounting_assignment_rules r
                           WHERE status='ACTIVE' AND effective_from_utc<=? AND (effective_to_utc IS NULL OR effective_to_utc>=?)
                             AND NOT EXISTS (SELECT 1 FROM g4_accounting_assignment_rule_withdrawals w
                                             WHERE w.rule_id=r.rule_id AND w.rule_version=r.rule_version)
                           ORDER BY rule_id,rule_version''', (evaluated_at_utc, evaluated_at_utc)).fetchall()
    return [dict(rule_id=row[0], rule_version=row[1], effective_from_utc=row[2], effective_to_utc=row[3],
                 match=json.loads(row[4]), assignment=json.loads(row[5]), content_hash=row[6]) for row in rows]


def _catalog_hash(rules):
    return digest(encoded([dict(rule_id=rule['rule_id'], rule_version=rule['rule_version'],
                                content_hash=rule['content_hash']) for rule in rules]))


def _matching_rules(rules, facts):
    return [rule for rule in rules if all(facts[field] == value for field, value in rule['match'].items())]


def evaluate_statement(conn, statement_path, *, evaluated_at_utc=None):
    """Evaluate an already-ingested statement against active approved rules.

    Writes immutable classification evidence only.  It is intentionally unable
    to update ``allocations`` or any candidate/gate/export table.
    """
    evaluated_at_utc = evaluated_at_utc or utcnow()
    _timestamp(evaluated_at_utc, 'evaluated_at_utc')
    statement = read_amex_activity_csv(statement_path)
    if statement['exceptions'] or not statement['audit']['complete_amount_control']:
        raise ValueError('Statement must be a complete valid AMEX activity snapshot')
    contexts = {context['provenance_hash']: context for context in statement['contexts']}
    service = ReviewService(conn)
    with service.ledger._atomic():
        rules = _active_rules(conn, evaluated_at_utc)
        catalog_hash = _catalog_hash(rules)
        results, created = [], 0
        for record in statement['records']:
            context = contexts[record['provenance_hash']]
            transaction = conn.execute('SELECT transaction_id FROM transaction_provenance WHERE provenance_hash=?',
                                       (record['provenance_hash'],)).fetchone()
            if not transaction:
                raise ValueError('Statement record has not been registered in this ledger')
            transaction_id = transaction[0]
            old = conn.execute('''SELECT outcome,rule_id,rule_version,assignment_json,reason_codes_json,evidence_hash
                                  FROM g4_accounting_rule_evaluations
                                  WHERE transaction_id=? AND provenance_hash=? AND catalog_hash=?''',
                               (transaction_id, record['provenance_hash'], catalog_hash)).fetchone()
            if old:
                results.append(dict(transaction_id=transaction_id, provenance_hash=record['provenance_hash'], outcome=old[0],
                                    rule_id=old[1], rule_version=old[2], assignment=json.loads(old[3]),
                                    reason_codes=json.loads(old[4]), evidence_hash=old[5], duplicate=True))
                continue
            facts = dict(merchant=context['merchant'].strip(), cardholder=context['account_holder'].strip(),
                         account_ref=context['source_account_ref'].strip(), source_company=context['company'].strip())
            matches = _matching_rules(rules, facts)
            rule = matches[0] if len(matches) == 1 else None
            reasons, assignment = [], {}
            if not matches:
                reasons.append('NO_APPROVED_ASSIGNMENT_RULE')
            elif len(matches) != 1:
                reasons.append('AMBIGUOUS_APPROVED_ASSIGNMENT_RULE')
            else:
                assignment = rule['assignment']
                try:
                    service.property(assignment['property_id'], assignment['company'])
                except ValueError:
                    reasons.append('RULE_REFERENCES_INACTIVE_OR_FOREIGN_PROPERTY')
                if any(not assignment[field].strip() for field in ('gl_account', 'vendor_name', 'cash_account', 'description')):
                    reasons.append('RULE_INCOMPLETE')
            outcome = 'AUTO_CLASSIFIED' if not reasons else 'REVIEW_REQUIRED'
            evidence = dict(schema_version=1, transaction_id=transaction_id, provenance_hash=record['provenance_hash'],
                            statement_sha256=statement['audit']['file_hash'], catalog_hash=catalog_hash,
                            evaluated_at_utc=evaluated_at_utc, source_facts=facts, outcome=outcome,
                            rule_id=rule['rule_id'] if rule and outcome == 'AUTO_CLASSIFIED' else None,
                            rule_version=rule['rule_version'] if rule and outcome == 'AUTO_CLASSIFIED' else None,
                            rule_content_hash=rule['content_hash'] if rule and outcome == 'AUTO_CLASSIFIED' else None,
                            assignment=assignment if outcome == 'AUTO_CLASSIFIED' else {}, reason_codes=sorted(reasons))
            evidence_hash = digest(encoded(evidence))
            evaluation_id = digest(encoded(dict(transaction_id=transaction_id, provenance_hash=record['provenance_hash'],
                                                catalog_hash=catalog_hash)))
            conn.execute('INSERT INTO g4_accounting_rule_evaluations VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)',
                         (evaluation_id, transaction_id, record['provenance_hash'], catalog_hash, outcome,
                          evidence['rule_id'], evidence['rule_version'], evidence['rule_content_hash'],
                          encoded(evidence['assignment']), encoded(evidence['reason_codes']), encoded(evidence), evidence_hash,
                          evaluated_at_utc))
            created += 1
            results.append(dict(transaction_id=transaction_id, provenance_hash=record['provenance_hash'], outcome=outcome,
                                rule_id=evidence['rule_id'], rule_version=evidence['rule_version'], assignment=evidence['assignment'],
                                reason_codes=evidence['reason_codes'], evidence_hash=evidence_hash, duplicate=False))
        if created:
            service.ledger._audit('G4_ACCOUNTING_ASSIGNMENT_RULES_EVALUATED',
                                  dict(statement_sha256=statement['audit']['file_hash'], catalog_hash=catalog_hash,
                                       automatic=sum(item['outcome'] == 'AUTO_CLASSIFIED' for item in results),
                                       review_required=sum(item['outcome'] == 'REVIEW_REQUIRED' for item in results)))
        return dict(statement_sha256=statement['audit']['file_hash'], catalog_hash=catalog_hash, results=results,
                    automatic=sum(item['outcome'] == 'AUTO_CLASSIFIED' for item in results),
                    review_required=sum(item['outcome'] == 'REVIEW_REQUIRED' for item in results))
