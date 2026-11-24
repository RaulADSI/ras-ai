"""Trusted application service. HTTP authorization belongs to review.web.

Client submissions never classify an allocation as READY_TO_IMPORT.
"""
import hashlib
import json
import re
import uuid
from datetime import datetime, timezone

from scripts.persistence.ledger import Ledger


def encoded(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), ensure_ascii=False, allow_nan=False)


def digest(value):
    return hashlib.sha256(value.encode('utf-8')).hexdigest()


def utcnow():
    return datetime.now(timezone.utc).isoformat(timespec='seconds')


def text(value, field, limit=200):
    if not isinstance(value, str) or not value.strip() or len(value) > limit:
        raise ValueError(f'Invalid {field}')
    return value


def exact_keys(value, required, optional=()):
    if not isinstance(value, dict) or set(value) - set(required) - set(optional) or set(required) - set(value):
        raise ValueError('Missing, unknown or protected fields')


def distribute(amount_cents, allocations):
    """Integer largest remainder on absolute cents, with stable property ID ties."""
    if type(amount_cents) is not int or not amount_cents:
        raise ValueError('Split requires a nonzero integer amount')
    if not isinstance(allocations, list) or not 2 <= len(allocations) <= 100:
        raise ValueError('Split requires 2 to 100 allocations')
    if any(isinstance(a, dict) and 'property_ids' in a for a in allocations):
        # Group percentages remain exact; equal members are integer weights,
        # never rounded recurring percentages such as 8.33%.
        groups, seen = {}, set()
        for allocation in allocations:
            exact_keys(allocation, ('property_ids', 'percentage'))
            members = allocation['property_ids']
            if not isinstance(members, list) or not members:
                raise ValueError('Group requires property IDs')
            for member in members:
                text(member, 'property_id')
                if member in seen:
                    raise ValueError('Duplicate property across split groups')
                seen.add(member)
            groups[min(members)] = (sorted(members), allocation['percentage'])
        if len(seen) > 100:
            raise ValueError('Split exceeds 100 properties')
        totals = distribute(amount_cents, [dict(property_id=key, percentage=value[1])
                                          for key, value in groups.items()])
        result = []
        for total in totals:
            members = groups[total['property_id']][0]
            cents, remainder = divmod(abs(total['amount_cents']), len(members))
            for index, member in enumerate(members):
                part = cents + (index < remainder)
                if not part:
                    raise ValueError('Split produces zero-cent allocations')
                result.append(dict(property_id=member, amount_cents=part * (1 if amount_cents > 0 else -1)))
        return sorted(result, key=lambda row: row['property_id'])
    weights = {}
    for allocation in allocations:
        exact_keys(allocation, ('property_id', 'percentage'))
        property_id = text(allocation['property_id'], 'property_id')
        percentage = allocation['percentage']
        if not isinstance(percentage, str) or not re.fullmatch(r'(?:0|[1-9]\d{0,2})\.\d{2}', percentage):
            raise ValueError('Percentage must be decimal text with two decimal places')
        weight = int(percentage.replace('.', ''))
        if not 0 < weight <= 10000 or property_id in weights:
            raise ValueError('Invalid or duplicate allocation')
        weights[property_id] = weight
    if sum(weights.values()) != 10000:
        raise ValueError('Split must total 100.00')
    parts = {key: divmod(abs(amount_cents) * weight, 10000) for key, weight in weights.items()}
    remaining = abs(amount_cents) - sum(part[0] for part in parts.values())
    winners = set(sorted(parts, key=lambda key: (-parts[key][1], key))[:remaining])
    result = [dict(property_id=key, amount_cents=(parts[key][0] + (key in winners)) * (1 if amount_cents > 0 else -1))
              for key in sorted(parts)]
    if any(row['amount_cents'] == 0 for row in result):
        raise ValueError('Split produces zero-cent allocations')
    return result


class ReviewService:
    def __init__(self, conn, now=utcnow):
        self.conn = conn
        self.ledger = Ledger(conn)
        self.now = now

    def request(self, request_id):
        cursor = self.conn.execute('SELECT * FROM review_requests WHERE request_id=?', (request_id,))
        row = cursor.fetchone()
        if row is None:
            raise ValueError('Review request unavailable')
        return dict(zip([c[0] for c in cursor.description], row))

    def active(self, request_id):
        request = self.request(request_id)
        if request['status'] in ('EXPIRED', 'REVOKED') or request['expires_at'] <= self.now():
            raise ValueError('Review access expired or revoked')
        return request

    def snapshot(self, transaction_id):
        transaction = self.conn.execute('SELECT id,bank_id,account_ref,bank_reference,amount_cents,currency,original_date FROM transactions WHERE id=?', (transaction_id,)).fetchone()
        if not transaction:
            raise ValueError('Unknown transaction')
        allocations = self.conn.execute('SELECT id,amount_cents,property_code,vendor_name,gl_account,cash_account,description,eligibility_state FROM allocations WHERE transaction_id=? ORDER BY id', (transaction_id,)).fetchall()
        if not allocations:
            raise ValueError('Transaction has no allocations')
        for allocation in allocations:
            self.ledger._reviewable(allocation[0])
        exceptions = self.conn.execute('SELECT e.exception_id,e.version,e.status,e.reason,e.metadata_json FROM exceptions e JOIN allocations a ON a.id=e.allocation_id WHERE a.transaction_id=? ORDER BY e.exception_id', (transaction_id,)).fetchall()
        return encoded(dict(transaction=transaction, allocations=allocations, exceptions=exceptions))

    def import_catalog(self, properties):
        """Administrative input: never accept property membership from the form."""
        with self.ledger._atomic():
            self._import_catalog(properties)
            self.ledger._audit('REVIEW_CATALOG_IMPORTED', dict(properties=properties))

    def _import_catalog(self, properties):
        """Import within the caller's writer transaction."""
        if not self.conn.in_transaction:
            raise RuntimeError('Catalog import requires a transaction')
        if not isinstance(properties, list) or not properties:
            raise ValueError('Explicit authorized property catalog required')
        seen = set()
        for prop in properties:
            exact_keys(prop, ('property_id', 'company', 'name', 'accounting_code', 'active'))
            for key in ('property_id', 'company', 'name', 'accounting_code'):
                text(prop[key], key, 500)
            if type(prop['active']) is not bool or prop['property_id'] in seen:
                raise ValueError('Invalid or duplicate property')
            seen.add(prop['property_id'])
            old = self.conn.execute('SELECT company,accounting_code FROM review_properties WHERE property_id=?', (prop['property_id'],)).fetchone()
            if old and old != (prop['company'], prop['accounting_code']):
                raise ValueError('Property identity cannot be reassigned')
            self.conn.execute('INSERT INTO review_properties VALUES (?,?,?,?,?) ON CONFLICT(property_id) DO UPDATE SET name=excluded.name,active=excluded.active',
                              tuple(prop[key] for key in ('property_id', 'company', 'name', 'accounting_code', 'active')))

    def create(self, *, creation_key, company, currency, recipient, expires_at, items):
        for key, value in dict(creation_key=creation_key, company=company, currency=currency, recipient=recipient).items():
            text(value, key)
        if not re.fullmatch(r'[^\s@<>]+@[^\s@<>]+\.[^\s@<>]+', recipient):
            raise ValueError('Invalid recipient')
        expiry = datetime.fromisoformat(expires_at)
        if expiry.tzinfo is None:
            raise ValueError('Timezone required')
        expires_at = expiry.astimezone(timezone.utc).isoformat(timespec='seconds')
        if not isinstance(items, list) or not items or len(items) > 1000:
            raise ValueError('Request requires 1 to 1000 items')
        creation_hash = digest(encoded(dict(company=company, currency=currency, recipient=recipient, expires_at=expires_at, items=items)))
        with self.ledger._atomic():
            old = self.conn.execute('SELECT request_id,creation_hash FROM review_requests WHERE creation_key=?', (creation_key,)).fetchone()
            if old:
                if old[1] != creation_hash:
                    raise ValueError('Creation key reused with different content')
                return old[0]
            if expires_at <= self.now():
                raise ValueError('Expiry must be in the future')
            request_id = uuid.uuid4().hex
            prepared, seen, total = [], set(), 0
            for item in items:
                exact_keys(item, ('transaction_id', 'review_type', 'context'))
                tx = item['transaction_id']
                if type(tx) is not int or tx in seen:
                    raise ValueError('Invalid or duplicate transaction')
                seen.add(tx)
                if item['review_type'] not in ('UNRESOLVED_PROPERTY', 'SPLIT_REQUIRED'):
                    raise ValueError('Unsupported review type')
                context = item['context']
                exact_keys(context, ('company', 'merchant_original', 'classification', 'blockers'))
                if context['company'] != company or not isinstance(context['classification'], dict) or not isinstance(context['blockers'], list):
                    raise ValueError('Invalid server classification context')
                text(context['merchant_original'], 'merchant_original', 2000)
                snapshot = self.snapshot(tx)
                parsed = json.loads(snapshot)
                if parsed['transaction'][1] != 'AMEX' or parsed['transaction'][5] != currency:
                    raise ValueError('AMEX and one currency required')
                # First release reviews whole, unsplit unresolved property events.
                if len(parsed['allocations']) != 1 or parsed['allocations'][0][1] != parsed['transaction'][4]:
                    raise ValueError('Previously split transactions require analyst review')
                if self.conn.execute("SELECT 1 FROM review_items i JOIN review_requests r ON r.request_id=i.request_id WHERE i.transaction_id=? AND (i.status='ACCEPTED' OR (i.status='PENDING' AND r.status NOT IN ('REVOKED','EXPIRED','CLOSED') AND r.expires_at>?))", (tx, self.now())).fetchone():
                    raise ValueError('Transaction already has an active review')
                total += parsed['transaction'][4]
                prepared.append((uuid.uuid4().hex, request_id, tx, item['review_type'], snapshot, encoded(context)))
            self.conn.execute('INSERT INTO review_requests(request_id,creation_key,creation_hash,company,currency,recipient,status,transaction_count,total_cents,created_at,expires_at) VALUES (?,?,?,?,?,?,\'DRAFT\',?,?,?,?)',
                              (request_id, creation_key, creation_hash, company, currency, recipient, len(items), total, self.now(), expires_at))
            self.conn.executemany('INSERT INTO review_items(item_id,request_id,transaction_id,review_type,snapshot_json,context_json) VALUES (?,?,?,?,?,?)', prepared)
            self.conn.execute("INSERT INTO review_deliveries(request_id,status,updated_at) VALUES (?,'QUEUED',?)", (request_id, self.now()))
            self.ledger._audit('REVIEW_CREATED', dict(request_id=request_id, transaction_ids=sorted(seen)))
            return request_id

    def revoke(self, request_id):
        with self.ledger._atomic():
            self.request(request_id)
            self.conn.execute("UPDATE review_requests SET status='REVOKED',token_version=token_version+1 WHERE request_id=?", (request_id,))
            self.ledger._audit('REVIEW_REVOKED', dict(request_id=request_id))

    def property(self, property_id, company):
        text(property_id, 'property_id')
        row = self.conn.execute('SELECT accounting_code FROM review_properties WHERE property_id=? AND company=? AND active=1', (property_id, company)).fetchone()
        if row is None:
            raise ValueError('Property unavailable for this company')
        return row[0]

    def submit(self, payload, *, declared_name, access_method='review_link_session', authorize=None):
        exact_keys(payload, ('submission_id', 'review_request_id', 'request_version', 'responses'))
        for key in ('submission_id', 'review_request_id'):
            text(payload[key], key)
        if access_method != 'apps_script_drive_receipt' or declared_name is not None:
            text(declared_name, 'declared_name')
        if access_method not in ('review_link_session', 'apps_script_drive_receipt'):
            raise ValueError('Unsupported client access method')
        if type(payload['request_version']) is not int or payload['request_version'] < 1:
            raise ValueError('Invalid request version')
        responses = payload['responses']
        if not isinstance(responses, list) or not 1 <= len(responses) <= 1000:
            raise ValueError('Submission requires responses')
        payload_hash = digest(encoded(dict(payload=payload, declared_name=declared_name, access_method=access_method)))
        with self.ledger._atomic():
            if authorize is not None:
                authorize()
            request = self.active(payload['review_request_id'])
            old = self.conn.execute('SELECT payload_hash,result_json FROM review_submissions WHERE submission_id=?', (payload['submission_id'],)).fetchone()
            if old:
                if old[0] != payload_hash:
                    raise ValueError('Submission ID reused with different content')
                return json.loads(old[1])
            if request['status'] in ('CLOSED', 'SUBMITTED') or payload['request_version'] != request['version']:
                raise ValueError('Request closed or stale version; reload the form')
            identity = encoded(dict(intended_recipient=request['recipient'], declared_name=declared_name,
                                    access_method=access_method, personally_verified=False))
            prepared, seen, accepted = [], set(), 0
            for response in responses:
                try:
                    action = response.get('decision') if isinstance(response, dict) else None
                    fields = {'ASSIGN_PROPERTY': ('property_id',), 'SPLIT': ('allocations',), 'PENDING': ()}
                    if action not in fields:
                        raise ValueError('Unsupported decision')
                    exact_keys(response, ('transaction_id', 'decision') + fields[action], ('notes',))
                    tx = response['transaction_id']
                    if type(tx) is not int or tx in seen:
                        raise ValueError('Invalid or duplicate transaction')
                    seen.add(tx)
                    notes = response.get('notes', '')
                    if not isinstance(notes, str) or len(notes) > 4000:
                        raise ValueError('Invalid notes')
                    item = self.conn.execute('SELECT item_id,snapshot_json,status FROM review_items WHERE request_id=? AND transaction_id=?', (request['request_id'], tx)).fetchone()
                    if not item or item[2] != 'PENDING':
                        raise ValueError('Transaction outside request or already answered')
                    if self.snapshot(tx) != item[1]:
                        raise ValueError('Transaction changed since request creation')
                    amount = json.loads(item[1])['transaction'][4]
                    fractions = []
                    if action == 'SPLIT':
                        fractions = distribute(amount, response['allocations'])
                    elif action == 'ASSIGN_PROPERTY':
                        if not amount:
                            raise ValueError('Zero-amount transaction requires analyst review')
                        fractions = [dict(property_id=response['property_id'], amount_cents=amount)]
                    for fraction in fractions:
                        fraction['accounting_code'] = self.property(fraction['property_id'], request['company'])
                    accepted += bool(fractions)
                    prepared.append((uuid.uuid4().hex, payload['submission_id'], request['request_id'], item[0], tx,
                                     action, response.get('property_id'), encoded(fractions), notes, identity, self.now(), 'CLIENT_FORM'))
                except (ValueError, TypeError) as exc:
                    tx_label = response.get('transaction_id', '?') if isinstance(response, dict) else '?'
                    raise ValueError(f'Transaction {tx_label}: {exc}') from exc
            pending_before = self.conn.execute("SELECT count(*) FROM review_items WHERE request_id=? AND status='PENDING'", (request['request_id'],)).fetchone()[0]
            status = 'SUBMITTED' if pending_before == accepted else 'PARTIALLY_SUBMITTED'
            result = dict(submission_id=payload['submission_id'], accepted=accepted, pending=pending_before-accepted, status=status, version=request['version']+1)
            self.conn.execute('INSERT INTO review_submissions VALUES (?,?,?,?,?,?,?)',
                              (payload['submission_id'], request['request_id'], payload_hash, encoded(payload), identity, self.now(), encoded(result)))
            self.conn.executemany('INSERT INTO client_decisions VALUES (?,?,?,?,?,?,?,?,?,?,?,?)', prepared)
            for decision in prepared:
                if decision[5] != 'PENDING':
                    self.conn.execute("UPDATE review_items SET status='ACCEPTED' WHERE item_id=?", (decision[3],))
            if accepted:
                self.conn.execute("INSERT INTO review_jobs(submission_id,status) VALUES (?,'QUEUED')", (payload['submission_id'],))
            self.conn.execute('UPDATE review_requests SET status=?,version=version+1,submitted_at=? WHERE request_id=?', (status, self.now(), request['request_id']))
            self.ledger._audit('CLIENT_SUBMISSION_ACCEPTED', dict(request_id=request['request_id'], **result))
            return result
