"""Same-cycle G4 exception detection and notification, without financial effects."""
import json
import uuid
from email.message import EmailMessage
from urllib.parse import urlencode, urlsplit

from scripts.ingestion.amex_ledger_adapter import read_amex_activity_csv
from scripts.reconciliation.appfolio_adapter import read_appfolio_ledger
from scripts.review.g4_accounting_assignment_catalog import evaluate_statement
from scripts.review.g4_appfolio_match_report import _candidates, _status
from scripts.review.service import ReviewService, digest, encoded, utcnow


def _https_url(value, field):
    if not isinstance(value, str):
        raise ValueError(f'Invalid {field}')
    parsed = urlsplit(value)
    if parsed.scheme != 'https' or not parsed.netloc or parsed.username or parsed.password:
        raise ValueError(f'{field} must be an HTTPS URL')
    return value


def _table_snapshot(conn):
    tables = ('allocations', 'export_batches', 'export_items', 'g4_allocation_candidates',
              'g4_financial_gate_results', 'g4_internal_export_batches', 'g4_internal_export_items')
    return {table: conn.execute(f'SELECT * FROM {table}').fetchall() for table in tables}


def _case_id(statement_sha256, transaction_id, category):
    return digest(encoded(dict(statement_sha256=statement_sha256, transaction_id=transaction_id, category=category)))


def _record_case(conn, service, *, statement_sha256, transaction_id, provenance_hash, amount_cents, currency,
                 category, evidence, detected_at_utc):
    case_id = _case_id(statement_sha256, transaction_id, category)
    evidence_hash = digest(encoded(evidence))
    old = conn.execute('SELECT case_id FROM g4_exception_cases WHERE case_id=?', (case_id,)).fetchone()
    if not old:
        conn.execute('INSERT INTO g4_exception_cases VALUES (?,?,?,?,?,?,?,?)',
                     (case_id, statement_sha256, transaction_id, provenance_hash, category, amount_cents, currency, detected_at_utc))
    conn.execute('INSERT OR IGNORE INTO g4_exception_case_evidence VALUES (?,?,?,?)',
                 (case_id, evidence_hash, encoded(evidence), detected_at_utc))
    return case_id


def detect(conn, statement_path, appfolio_path, *, detected_at_utc=None):
    """Persist immutable case/evidence records; never change financial state."""
    detected_at_utc = detected_at_utc or utcnow()
    statement = read_amex_activity_csv(statement_path)
    appfolio = read_appfolio_ledger(appfolio_path)
    if statement['exceptions'] or not statement['audit']['complete_amount_control'] or appfolio['invalid_rows']:
        raise ValueError('Exception detection requires complete, valid source snapshots')
    before = _table_snapshot(conn)
    evaluations = evaluate_statement(conn, statement_path, evaluated_at_utc=detected_at_utc)
    by_provenance = {row['provenance_hash']: row for row in evaluations['results']}
    contexts = {row['provenance_hash']: row for row in statement['contexts']}
    service, cases = ReviewService(conn), []
    with service.ledger._atomic():
        for record in statement['records']:
            context = contexts[record['provenance_hash']]
            tx = conn.execute('SELECT transaction_id FROM transaction_provenance WHERE provenance_hash=?',
                              (record['provenance_hash'],)).fetchone()
            if not tx:
                raise ValueError('Statement record is not registered')
            transaction_id, amount = tx[0], int(record['amount_str'].replace(',', '').replace('.', ''))
            # Avoid float-like conversion: source adapter already validated the exact cents in the ledger.
            amount = conn.execute('SELECT amount_cents FROM transactions WHERE id=?', (transaction_id,)).fetchone()[0]
            evaluation = by_provenance[record['provenance_hash']]
            match_candidates = _candidates(record, context, appfolio['invoices'])
            match_status = _status(match_candidates)
            categories = []
            if evaluation['outcome'] == 'REVIEW_REQUIRED':
                categories.append('MISSING_COMPANY_ASSIGNMENT' if not context['company'].strip() else 'MISSING_PROPERTY_OR_GL_ASSIGNMENT')
            if match_status == 'NO_MATCH':
                categories.append('MISSING_APPFOLIO_INVOICE_MATCH')
            elif match_status in ('AMBIGUOUS', 'DATE_DISCREPANCY'):
                categories.append('APPFOLIO_MATCH_REVIEW_REQUIRED')
            duplicate = conn.execute('''SELECT count(*) FROM transactions t
                                        WHERE t.bank_id='AMEX' AND t.account_ref=? AND t.amount_cents=?
                                          AND t.currency=? AND t.original_date=?''',
                                     (record['account_ref'], amount, record['currency'], record['original_date'])).fetchone()[0]
            if duplicate > 1:
                categories.append('POSSIBLE_DUPLICATE_TRANSACTION')
            blockers = conn.execute('''SELECT e.reason FROM exceptions e JOIN allocations a ON a.id=e.allocation_id
                                       WHERE a.transaction_id=? AND e.status='PENDING' ORDER BY e.exception_id''',
                                    (transaction_id,)).fetchall()
            if blockers:
                categories.append('HISTORICAL_BLOCKER_OR_EXCEPTION')
            for category in categories:
                evidence = dict(schema_version=1, statement_sha256=statement['audit']['file_hash'],
                                appfolio_sha256=appfolio['audit']['file_hash'], transaction_id=transaction_id,
                                provenance_hash=record['provenance_hash'], source_row=record['row_number'],
                                category=category, amount_cents=amount, currency=record['currency'],
                                source_context=dict(merchant=context['merchant'], cardholder=context['account_holder'],
                                                    account_ref=context['source_account_ref'], company=context['company'],
                                                    gl_hint=context['gl_hint']), accounting_rule_evaluation=evaluation,
                                appfolio_match_status=match_status, appfolio_candidates=match_candidates,
                                pending_blockers=[row[0] for row in blockers])
                case_id = _record_case(conn, service, statement_sha256=statement['audit']['file_hash'],
                                       transaction_id=transaction_id, provenance_hash=record['provenance_hash'],
                                       amount_cents=amount, currency=record['currency'], category=category,
                                       evidence=evidence, detected_at_utc=detected_at_utc)
                cases.append(dict(case_id=case_id, transaction_id=transaction_id, provenance_hash=record['provenance_hash'],
                                  category=category, amount_cents=amount, currency=record['currency']))
        if cases:
            service.ledger._audit('G4_EXCEPTION_CASES_DETECTED',
                                  dict(statement_sha256=statement['audit']['file_hash'], case_ids=sorted({c['case_id'] for c in cases})))
    if _table_snapshot(conn) != before:
        raise RuntimeError('Exception detection changed a protected financial or export table')
    return dict(statement_sha256=statement['audit']['file_hash'], appfolio_sha256=appfolio['audit']['file_hash'],
                catalog_hash=evaluations['catalog_hash'], cases=cases)


def create_workflow(conn, detection, *, recipient, form_url, created_at_utc):
    _https_url(form_url, 'form_url')
    if not isinstance(recipient, str) or '@' not in recipient or '\n' in recipient or '\r' in recipient:
        raise ValueError('Configured exception recipient required')
    workflow_id = digest(encoded(dict(statement_sha256=detection['statement_sha256'], appfolio_sha256=detection['appfolio_sha256'],
                                     catalog_hash=detection['catalog_hash'], recipient=recipient)))
    service = ReviewService(conn)
    with service.ledger._atomic():
        old = conn.execute('SELECT workflow_id FROM g4_exception_workflows WHERE workflow_id=?', (workflow_id,)).fetchone()
        if not old:
            conn.execute('INSERT INTO g4_exception_workflows VALUES (?,?,?,?,?,?,?)',
                         (workflow_id, detection['statement_sha256'], detection['appfolio_sha256'], detection['catalog_hash'],
                          recipient, form_url, created_at_utc))
            conn.execute('INSERT INTO g4_exception_notification_deliveries VALUES (?,\'QUEUED\',0,NULL,NULL,?)',
                         (workflow_id, created_at_utc))
            conn.execute('INSERT INTO g4_exception_notification_events VALUES (?,?,?,?,?)',
                         (uuid.uuid4().hex, workflow_id, 'QUEUED', encoded(dict(case_count=len(detection['cases'])),), created_at_utc))
        for case in detection['cases']:
            conn.execute('INSERT OR IGNORE INTO g4_exception_workflow_cases VALUES (?,?)', (workflow_id, case['case_id']))
    return workflow_id


def dispatch(conn, workflow_id, *, sender, send, retry_uncertain=False, now=None):
    """Send one summary only. Provider ambiguity requires an explicit retry."""
    now = now or utcnow()
    service = ReviewService(conn)
    with service.ledger._atomic():
        row = conn.execute('''SELECT w.recipient,w.form_url,d.status,d.attempts FROM g4_exception_workflows w
                              JOIN g4_exception_notification_deliveries d ON d.workflow_id=w.workflow_id
                              WHERE w.workflow_id=?''', (workflow_id,)).fetchone()
        if not row:
            raise ValueError('Exception workflow unavailable')
        recipient, form_url, status, attempts = row
        if status == 'SENT':
            return dict(workflow_id=workflow_id, status='SENT', duplicate=True)
        if status == 'UNCERTAIN' and not retry_uncertain:
            return dict(workflow_id=workflow_id, status='UNCERTAIN', retry_required=True)
        conn.execute("UPDATE g4_exception_notification_deliveries SET status='SENDING',attempts=?,last_error_type=NULL,updated_at_utc=? WHERE workflow_id=?",
                     (attempts + 1, now, workflow_id))
        conn.execute('INSERT INTO g4_exception_notification_events VALUES (?,?,?,?,?)',
                     (uuid.uuid4().hex, workflow_id, 'SENDING', encoded(dict(attempt=attempts + 1)), now))
        cases = conn.execute('''SELECT c.case_id,c.category,c.amount_cents,c.currency FROM g4_exception_cases c
                                JOIN g4_exception_workflow_cases w ON w.case_id=c.case_id
                                WHERE w.workflow_id=? ORDER BY c.case_id''', (workflow_id,)).fetchall()
    link = form_url + ('&' if '?' in form_url else '?') + urlencode(dict(flow='exceptions', workflow_id=workflow_id))
    message = EmailMessage(); message['Subject'] = f'AMEX — {len(cases)} exception(s) require review'
    message['From'], message['To'] = sender, recipient
    message['Message-ID'] = f'<rentify-g4-exceptions-{workflow_id[:24]}@rentify.local>'
    message.set_content('AMEX reconciliation completed with exceptions requiring evidence.\n\n'
                        f'Cases: {len(cases)}\nForm: {link}\n\n'
                        'This form records proposed evidence only. It does not approve accounting decisions, create exports, or call AppFolio.\n')
    try:
        reference = send(message)
    except Exception as exc:
        with service.ledger._atomic():
            conn.execute("UPDATE g4_exception_notification_deliveries SET status='UNCERTAIN',last_error_type=?,updated_at_utc=? WHERE workflow_id=?",
                         (type(exc).__name__, now, workflow_id))
            conn.execute('INSERT INTO g4_exception_notification_events VALUES (?,?,?,?,?)',
                         (uuid.uuid4().hex, workflow_id, 'UNCERTAIN', encoded(dict(error_type=type(exc).__name__)), now))
        return dict(workflow_id=workflow_id, status='UNCERTAIN', retry_required=True)
    with service.ledger._atomic():
        conn.execute("UPDATE g4_exception_notification_deliveries SET status='SENT',provider_reference=?,updated_at_utc=? WHERE workflow_id=?",
                     (str(reference or message['Message-ID']), now, workflow_id))
        conn.execute('INSERT INTO g4_exception_notification_events VALUES (?,?,?,?,?)',
                     (uuid.uuid4().hex, workflow_id, 'SENT', encoded(dict(provider_reference=str(reference or message['Message-ID']))), now))
        service.ledger._audit('G4_EXCEPTION_NOTIFICATION_SENT', dict(workflow_id=workflow_id, cases=len(cases)))
    return dict(workflow_id=workflow_id, status='SENT', duplicate=False)


def run(conn, statement_path, appfolio_path, *, recipient, form_url, sender, send, now=None, retry_uncertain=False):
    """Detect, persist, and notify in one controlled cycle."""
    detection = detect(conn, statement_path, appfolio_path, detected_at_utc=now)
    if not detection['cases']:
        return dict(detection=detection, notification=dict(status='NOT_REQUIRED'))
    workflow_id = create_workflow(conn, detection, recipient=recipient, form_url=form_url, created_at_utc=now or utcnow())
    return dict(detection=detection, notification=dispatch(conn, workflow_id, sender=sender, send=send,
                                                            retry_uncertain=retry_uncertain, now=now))
