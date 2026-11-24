"""Generate candidates within a statement/vendor/resolved-property population.

Population membership permits searching; it is not invoice membership evidence.
"""

MAX_GROUP_SEARCH_TRANSACTIONS = 12
_MEMBERSHIP_FIELDS = ('vendor', 'property', 'statement_sha256', 'mapping_sha256')


def _validate_membership(membership):
    if not isinstance(membership, dict) or any(not str(membership.get(key, '')).strip() for key in _MEMBERSHIP_FIELDS):
        raise ValueError('Vendor, property, statement and mapping provenance are required')


def _validate_inputs(transactions, invoice):
    ids = [item.get('id') for item in transactions]
    if not all(isinstance(item, dict) and isinstance(item.get('id'), str) and item['id'].strip() for item in transactions):
        raise ValueError('Transaction identities must be distinct and nonblank')
    if len(ids) != len(set(ids)):
        raise ValueError('Transaction identities must be distinct and nonblank')
    if any(type(item.get('amount_cents')) is not int for item in transactions):
        raise ValueError('Transaction amounts must be integer cents')
    if not isinstance(invoice, dict) or not isinstance(invoice.get('id'), str) or not invoice['id'].strip():
        raise ValueError('Invoice identity is required')
    if type(invoice.get('amount_cents')) is not int:
        raise ValueError('Invoice amount must be integer cents')
    lines = invoice.get('source_lines')
    if not isinstance(lines, list) or not lines or len(lines) != len(set(lines)):
        raise ValueError('Invoice source lines must be nonempty and distinct')


def evaluate_grouped_invoice(transactions, invoice, *, membership, existing_reservations=()):
    """Return an exact individual/group candidate, ambiguity, or reservation conflict.

    Membership describes the search population, not invoice membership. More than
    ``MAX_GROUP_SEARCH_TRANSACTIONS`` yields review rather than a negative
    result. Inputs are never mutated; reservations are only consulted.
    """
    _validate_membership(membership)
    _validate_inputs(transactions, invoice)
    ordered = sorted(({**item} for item in transactions), key=lambda item: item['id'])
    invoice_id, lines = invoice['id'], tuple(invoice['source_lines'])
    if len(ordered) > MAX_GROUP_SEARCH_TRANSACTIONS:
        return dict(status='REVIEW_REQUIRED', reason='GROUP_SEARCH_SIZE_LIMIT', candidates=[])

    target, candidates = invoice['amount_cents'], []
    for mask in range(1, 1 << len(ordered)):
        members = tuple(item['id'] for index, item in enumerate(ordered) if mask & (1 << index))
        if sum(item['amount_cents'] for index, item in enumerate(ordered) if mask & (1 << index)) == target:
            candidates.append(members)
    candidates.sort()
    if not candidates:
        return dict(status='NO_MATCH', reason='NO_EXACT_APPROVED_POPULATION_CANDIDATE', candidates=[])
    for reservation in existing_reservations:
        if reservation.get('invoice_id') == invoice_id:
            return dict(status='REVIEW_REQUIRED', reason='RESERVED_INVOICE_CONFLICT', candidates=candidates)
        if set(lines).intersection(reservation.get('source_lines', ())):
            return dict(status='REVIEW_REQUIRED', reason='RESERVED_SOURCE_LINE_CONFLICT', candidates=candidates)
    if len(candidates) > 1:
        return dict(status='REVIEW_REQUIRED', reason='MULTIPLE_EXACT_TRANSACTION_CANDIDATES', candidates=candidates)
    return dict(status='MATCHED_CANDIDATE', reason=None, candidates=candidates, invoice_id=invoice_id,
                source_lines=list(lines), membership=dict(membership))
