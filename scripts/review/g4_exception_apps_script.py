"""Signed, idempotent Apps Script transport for G4 exception evidence.

This module is deliberately separate from financial resolution.  It publishes
an immutable exception-workflow manifest and verifies incoming evidence
receipts; it never creates allocations, candidates, gate results, exports, or
external accounting records.
"""
import hashlib
import hmac
import json
import re
import urllib.request
import uuid
from datetime import datetime, timezone
from urllib.parse import urlsplit

from scripts.review.service import ReviewService, digest, encoded, utcnow


_HEX64 = re.compile(r'^[a-f0-9]{64}$')
_SOURCE = re.compile(r'^[a-z0-9._-]{3,100}$')
_UUID = re.compile(r'^[a-f0-9-]{36}$')
_PROTECTED_TABLES = ('allocations', 'export_batches', 'export_items', 'g4_allocation_candidates',
                     'g4_financial_gate_results', 'g4_internal_export_batches', 'g4_internal_export_items')


def _text(name, value):
    if not isinstance(value, str):
        raise ValueError(f'Invalid {name}')
    return f'{name}:{len(value.encode("utf-8"))}:{value}\n'


def _integer(name, value):
    if type(value) is not int:
        raise ValueError(f'Invalid {name}')
    return f'{name}:{value}\n'


def workflow_envelope(workflow):
    """Canonical byte contract shared verbatim with Apps Script Code.gs."""
    out = 'g4-exception-workflow-v1\n'
    out += _integer('schema_version', workflow['schema_version'])
    out += _text('workflow_id', workflow['workflow_id'])
    out += _text('run_id', workflow['run_id'])
    out += _text('sender_source', workflow['sender_source'])
    out += _integer('case_count', len(workflow['cases']))
    for index, item in enumerate(workflow['cases']):
        out += _integer('case_index', index)
        out += _text('exception_id', item['exception_id'])
        out += _integer('transaction_id', item['transaction_id'])
        out += _text('exception_type', item['exception_type'])
        out += _text('evidence_hash', item['evidence_hash'])
    return out


def workflow_manifest(conn, workflow_id, *, sender_source='rentify-g4-automated-intake'):
    """Build the only authority that Apps Script may use for one workflow."""
    if not isinstance(workflow_id, str) or not _HEX64.fullmatch(workflow_id):
        raise ValueError('Invalid workflow ID')
    if not isinstance(sender_source, str) or not _SOURCE.fullmatch(sender_source):
        raise ValueError('Invalid sender source')
    row = conn.execute('SELECT statement_sha256 FROM g4_exception_workflows WHERE workflow_id=?', (workflow_id,)).fetchone()
    if not row:
        raise ValueError('Exception workflow unavailable')
    cases = conn.execute('''SELECT c.case_id,c.transaction_id,c.category,e.evidence_hash
                            FROM g4_exception_workflow_cases wc
                            JOIN g4_exception_cases c ON c.case_id=wc.case_id
                            JOIN g4_exception_case_evidence e ON e.case_id=c.case_id
                            WHERE wc.workflow_id=?
                            ORDER BY c.case_id,e.evidence_hash''', (workflow_id,)).fetchall()
    prepared, seen = [], set()
    for case_id, transaction_id, category, evidence_hash in cases:
        if case_id in seen:
            # Evidence is immutable. Multiple competing snapshots are a conflict,
            # never an opportunity to pick one silently.
            raise ValueError('Exception case has ambiguous evidence')
        seen.add(case_id)
        prepared.append(dict(exception_id=case_id, transaction_id=transaction_id,
                             exception_type=category, evidence_hash=evidence_hash))
    if not prepared:
        raise ValueError('Exception workflow has no cases')
    workflow = dict(schema_version=1, workflow_id=workflow_id, run_id=row[0],
                    sender_source=sender_source, cases=prepared)
    return dict(workflow=workflow, workflow_manifest_sha256=digest(workflow_envelope(workflow)))


def publish_envelope(publication):
    out = 'g4-exception-publish-v1\n'
    out += _integer('schema_version', publication['schema_version'])
    out += _text('event_type', publication['event_type'])
    out += _text('published_at_utc', publication['published_at_utc'])
    out += _text('nonce', publication['nonce'])
    out += _text('idempotency_key', publication['idempotency_key'])
    out += _text('workflow_manifest_sha256', publication['workflow_manifest_sha256'])
    out += workflow_envelope(publication['workflow'])
    return out


def receipt_envelope(receipt, authorization, responses):
    out = 'g4-exception-receipt-v1\n'
    out += _integer('envelope_version', authorization['envelope_version'])
    out += _integer('schema_version', receipt['schema_version'])
    out += _text('submission_id', receipt['submission_id'])
    out += _text('received_at', receipt['received_at'])
    out += _text('report_type', receipt['payload']['report_type'])
    for key in ('workflow_id', 'run_id', 'workflow_manifest_sha256', 'sender_source', 'idempotency_key'):
        out += _text(key, authorization[key])
    out += _integer('response_count', len(responses))
    for index, response in enumerate(responses):
        out += _integer('response_index', index)
        out += _text('exception_id', response['exception_id'])
        out += _integer('transaction_id', response['transaction_id'])
        out += _text('exception_type', response['exception_type'])
        out += _text('evidence_hash', response['evidence_hash'])
        out += _text('notes', response['notes'])
    return out


def _require_secret(secret):
    if not isinstance(secret, str) or len(secret.encode('utf-8')) < 32:
        raise ValueError('Configured Apps Script HMAC secret required')
    return secret


def _hmac(envelope, secret):
    return hmac.new(_require_secret(secret).encode('utf-8'), envelope.encode('utf-8'), hashlib.sha256).hexdigest()


def _utcnow_z():
    return datetime.now(timezone.utc).isoformat(timespec='seconds').replace('+00:00', 'Z')


def publication(conn, workflow_id, *, secret, published_at_utc=None, nonce=None):
    manifest = workflow_manifest(conn, workflow_id)
    published_at_utc = published_at_utc or _utcnow_z()
    nonce = nonce or uuid.uuid4().hex
    if not isinstance(published_at_utc, str) or not re.fullmatch(r'\d{4}-\d{2}-\d{2}T.*Z', published_at_utc):
        raise ValueError('Exception publication needs a UTC timestamp')
    if not isinstance(nonce, str) or not re.fullmatch(r'[a-f0-9]{32,64}', nonce):
        raise ValueError('Exception publication nonce invalid')
    body = dict(schema_version=1, event_type='g4_exception_workflow_published',
                workflow=manifest['workflow'], workflow_manifest_sha256=manifest['workflow_manifest_sha256'],
                published_at_utc=published_at_utc, nonce=nonce,
                idempotency_key=digest('g4-exception-publish-idempotency-v1\n' + manifest['workflow_manifest_sha256']))
    body['hmac_sha256'] = _hmac(publish_envelope(body), secret)
    return body


def publish(conn, workflow_id, *, endpoint_url, secret, post=None, published_at_utc=None, nonce=None):
    """Publish signed manifest first; caller must not email if this is uncertain."""
    parts = urlsplit(endpoint_url)
    if parts.scheme != 'https' or not parts.netloc or parts.username or parts.password:
        raise ValueError('Apps Script receiver must be an HTTPS URL')
    body = publication(conn, workflow_id, secret=secret, published_at_utc=published_at_utc, nonce=nonce)
    raw = encoded(body).encode('utf-8')
    if post is None:
        request = urllib.request.Request(endpoint_url, data=raw, headers={'Content-Type': 'application/json'}, method='POST')
        with urllib.request.urlopen(request, timeout=20) as response:  # nosec B310: explicit configured HTTPS endpoint
            received = json.loads(response.read().decode('utf-8'))
    else:
        received = post(endpoint_url, raw, {'Content-Type': 'application/json'})
    if not isinstance(received, dict) or received.get('success') is not True or received.get('workflow_id') != workflow_id or \
            received.get('workflow_manifest_sha256') != body['workflow_manifest_sha256']:
        raise RuntimeError('Apps Script did not confirm the exception workflow publication')
    return dict(publication=body, acknowledgement=received)


def _snapshot(conn):
    return {table: conn.execute(f'SELECT * FROM {table}').fetchall() for table in _PROTECTED_TABLES}


def _exact(value, required):
    return isinstance(value, dict) and set(value) == set(required)


def _valid_timestamp(value):
    if not isinstance(value, str) or not value.endswith('Z'):
        return False
    try:
        datetime.fromisoformat(value.replace('Z', '+00:00')).astimezone(timezone.utc)
        return True
    except ValueError:
        return False


def verify_and_persist(conn, receipt, *, secret, recorded_at_utc=None):
    """Verify a Drive receipt and persist only immutable exception evidence."""
    before = _snapshot(conn)
    if not _exact(receipt, ('schema_version', 'submission_id', 'received_at', 'payload')) or receipt['schema_version'] != 1 or \
            not isinstance(receipt['submission_id'], str) or not _UUID.fullmatch(receipt['submission_id']) or not _valid_timestamp(receipt['received_at']):
        raise ValueError('Invalid exception receipt envelope')
    payload = receipt['payload']
    if not _exact(payload, ('report_type', 'authorization', 'responses')) or payload['report_type'] != 'g4_exception_response' or \
            not isinstance(payload['responses'], list) or not payload['responses']:
        raise ValueError('Invalid exception receipt payload')
    auth = payload['authorization']
    auth_fields = ('envelope_version', 'workflow_id', 'run_id', 'workflow_manifest_sha256', 'sender_source', 'idempotency_key', 'hmac_sha256')
    if not _exact(auth, auth_fields) or auth['envelope_version'] != 1 or \
            any(not isinstance(auth[key], str) for key in auth_fields[1:]) or \
            not all(_HEX64.fullmatch(auth[key]) for key in ('workflow_id', 'run_id', 'workflow_manifest_sha256', 'idempotency_key', 'hmac_sha256')) or \
            not _SOURCE.fullmatch(auth['sender_source']):
        raise ValueError('Invalid exception receipt authorization')
    responses = payload['responses']
    allowed_keys = ('exception_id', 'transaction_id', 'exception_type', 'evidence_hash', 'notes')
    if len(responses) > 1000 or any(not _exact(row, allowed_keys) or type(row['transaction_id']) is not int or row['transaction_id'] < 1 or
                                    not isinstance(row['notes'], str) or len(row['notes']) > 4000 or
                                    not _HEX64.fullmatch(row['exception_id']) or not _HEX64.fullmatch(row['evidence_hash']) or
                                    not isinstance(row['exception_type'], str) or not re.fullmatch(r'[A-Z0-9_]{3,100}', row['exception_type'])
                                    for row in responses):
        raise ValueError('Invalid exception receipt responses')
    manifest = workflow_manifest(conn, auth['workflow_id'], sender_source=auth['sender_source'])
    if auth['run_id'] != manifest['workflow']['run_id'] or auth['workflow_manifest_sha256'] != manifest['workflow_manifest_sha256']:
        raise ValueError('Exception receipt references stale or foreign workflow evidence')
    expected_responses = [dict(**case, notes=response['notes']) for case, response in zip(manifest['workflow']['cases'], responses)]
    if len(responses) != len(expected_responses) or responses != expected_responses:
        raise ValueError('Exception receipt identities do not match the authorized workflow')
    expected_signature = _hmac(receipt_envelope(receipt, auth, responses), secret)
    if not hmac.compare_digest(auth['hmac_sha256'], expected_signature):
        raise ValueError('Exception receipt signature invalid')
    receipt_hash = digest(encoded(receipt))
    service = ReviewService(conn)
    with service.ledger._atomic():
        old = conn.execute('SELECT receipt_sha256 FROM g4_exception_receipts WHERE workflow_id=? AND idempotency_key=?',
                           (auth['workflow_id'], auth['idempotency_key'])).fetchone()
        if old:
            if old[0] != receipt_hash:
                raise ValueError('Exception idempotency key reused with different receipt')
            result = dict(workflow_id=auth['workflow_id'], submission_id=receipt['submission_id'], duplicate=True)
        else:
            conn.execute('INSERT INTO g4_exception_receipts VALUES (?,?,?,?,?,?,?,?)',
                         (auth['workflow_id'], auth['idempotency_key'], receipt['submission_id'], receipt_hash,
                          encoded(receipt), receipt['received_at'], auth['sender_source'], recorded_at_utc or utcnow()))
            service.ledger._audit('G4_EXCEPTION_RECEIPT_VERIFIED',
                                  dict(workflow_id=auth['workflow_id'], submission_id=receipt['submission_id'],
                                       receipt_sha256=receipt_hash))
            result = dict(workflow_id=auth['workflow_id'], submission_id=receipt['submission_id'], duplicate=False)
    if _snapshot(conn) != before:
        raise RuntimeError('Exception receipt changed a protected financial or export table')
    return result
