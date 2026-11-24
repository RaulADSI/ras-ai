"""Recoverable reprocessing. Decisions and accounting eligibility stay separate."""
import json
from contextlib import contextmanager
from difflib import SequenceMatcher

from scripts.persistence.ledger import Ledger
from scripts.reconciliation.engine import ReconciliationEngine, normalize_vendor
from scripts.review.service import ReviewService, utcnow
from scripts.review.batch_authorization import create_pending_gate


class _TransactionalLedger(Ledger):
    """Only used inside the worker's existing BEGIN IMMEDIATE transaction."""
    @contextmanager
    def _atomic(self):
        if not self.conn.in_transaction:
            raise RuntimeError('Worker transaction missing')
        yield


def pending_classifications(conn):
    result = {}
    for allocation_id, metadata in conn.execute("SELECT allocation_id,metadata_json FROM exceptions WHERE status='PENDING' ORDER BY exception_id"):
        classification = json.loads(metadata).get('classification')
        if classification:
            result[allocation_id] = classification
    return result


def process_jobs(conn, invoices):
    """Invoices must be a successfully loaded, complete authoritative snapshot.

    Each job applies fractions and reconciles atomically. Failure rolls back the
    accounting changes; FAILED is retryable. No lease can expire mid-application:
    SQLite's writer lock serializes workers for the entire transaction.
    """
    if not isinstance(invoices, list):
        raise ValueError('Verified invoice list required')
    service = ReviewService(conn)
    outcomes = {}
    jobs = [row[0] for row in conn.execute("SELECT submission_id FROM review_jobs WHERE status IN ('QUEUED','FAILED') ORDER BY rowid")]
    for submission_id in jobs:
        try:
            with service.ledger._atomic():
                if conn.execute('SELECT status FROM review_jobs WHERE submission_id=?', (submission_id,)).fetchone() == ('SUCCEEDED',):
                    continue
                ledger = _TransactionalLedger(conn)
                classes = pending_classifications(conn)
                targets, blocked = set(), {}
                rows = conn.execute('''SELECT d.decision_id,d.transaction_id,d.allocations_json,i.item_id,i.snapshot_json,i.context_json,d.request_id
                    FROM client_decisions d JOIN review_items i ON i.item_id=d.item_id
                    WHERE d.submission_id=? AND d.decision!='PENDING' ORDER BY d.transaction_id''', (submission_id,)).fetchall()
                for decision_id, tx, fractions_json, item_id, snapshot, context_json, request_id in rows:
                    if service.snapshot(tx) != snapshot:
                        raise ValueError('Transaction changed before decision application')
                    context = json.loads(context_json)
                    fractions = json.loads(fractions_json)
                    # AppFolio may hold one bill for the unsplit event. Comparing
                    # only the new fraction amounts would miss it and double-pay.
                    original_amount = json.loads(snapshot)['transaction'][4]
                    currency = json.loads(snapshot)['transaction'][5]
                    if len(fractions) > 1:
                        vendor = normalize_vendor(context['classification'].get('vendor_name', ''))
                        if any(invoice.get('amount_cents') == original_amount and invoice.get('currency') == currency
                               and SequenceMatcher(None, vendor, normalize_vendor(invoice.get('vendor_name', ''))).ratio() >= .6
                               for invoice in invoices):
                            context['blockers'] = context['blockers'] + ['POSSIBLE_UNSPLIT_INVOICE_MATCH']
                    original = json.loads(snapshot)['allocations'][0][0]
                    for index, fraction in enumerate(fractions):
                        # Membership can have been disabled after submission.
                        if service.property(fraction['property_id'], service.request(request_id)['company']) != fraction['accounting_code']:
                            raise ValueError('Property accounting mapping changed')
                        classification = dict(context['classification'], property_code=fraction['accounting_code'])
                        protected = tuple(classification.get(key, '') for key in ('vendor_name','gl_account','cash_account','description'))
                        if index == 0:
                            allocation_id = original
                            conn.execute('UPDATE allocations SET amount_cents=?,property_code=?,vendor_name=?,gl_account=?,cash_account=?,description=? WHERE id=?',
                                         (fraction['amount_cents'], fraction['accounting_code'], *protected, allocation_id))
                        else:
                            allocation_id = conn.execute("INSERT INTO allocations(transaction_id,amount_cents,property_code,vendor_name,gl_account,cash_account,description,eligibility_state) VALUES (?,?,?,?,?,?,?,'REVIEW_REQUIRED')",
                                                         (tx, fraction['amount_cents'], fraction['accounting_code'], *protected)).lastrowid
                        conn.execute('INSERT INTO review_decision_allocations VALUES (?,?,?,?)',
                                     (decision_id, allocation_id, fraction['property_id'], fraction['amount_cents']))
                        classes[allocation_id] = classification
                        if context['blockers']:
                            blocked[allocation_id] = context['blockers']
                        else:
                            targets.add(allocation_id)
                    ledger.validate_coverage_and_signs(json.loads(snapshot)['transaction'][4], [f['amount_cents'] for f in fractions])
                    conn.execute("UPDATE review_items SET status='PROCESSED' WHERE item_id=?", (item_id,))
                    ledger._audit('CLIENT_DECISION_APPLIED', dict(decision_id=decision_id, transaction_id=tx))
                results = ReconciliationEngine(ledger).run(invoices, classes, allocation_ids=targets)
                for allocation_id, blockers in blocked.items():
                    ledger.create_exception(allocation_id, f'reconciliation_{allocation_id}', 'REMAINING_REVIEW_BLOCKERS',
                                            dict(blockers=blockers, classification=classes[allocation_id]))
                    results[allocation_id] = 'REVIEW_REQUIRED'
                conn.execute("UPDATE review_jobs SET status='SUCCEEDED',attempts=attempts+1,last_error=NULL,completed_at=? WHERE submission_id=?", (utcnow(), submission_id))
                for request_id in {row[6] for row in rows}:
                    if not conn.execute("SELECT 1 FROM review_items WHERE request_id=? AND status!='PROCESSED'", (request_id,)).fetchone():
                        conn.execute("UPDATE review_requests SET status='CLOSED',closed_at=? WHERE request_id=? AND status='SUBMITTED'", (utcnow(), request_id))
                ledger._audit('CLIENT_REPROCESS_COMPLETED', dict(submission_id=submission_id, results=results))
                gate_id = create_pending_gate(conn, submission_id)
                outcomes[submission_id] = dict(status='SUCCEEDED', results=results,
                                               incremental_batch_gate=gate_id)
        except Exception as exc:
            # Store no arbitrary exception text from external dependencies.
            with service.ledger._atomic():
                conn.execute("UPDATE review_jobs SET status='FAILED',attempts=attempts+1,last_error=? WHERE submission_id=? AND status!='SUCCEEDED'", (type(exc).__name__, submission_id))
                service.ledger._audit('CLIENT_REPROCESS_FAILED', dict(submission_id=submission_id, error_type=type(exc).__name__))
            outcomes[submission_id] = dict(status='FAILED', error_type=type(exc).__name__)
    return outcomes


def publish_incremental(conn, output_dir, *, gate_id, responsible, reason):
    """Publish only through the explicit incremental batch authorization gate."""
    from scripts.review.batch_authorization import publish_incremental as authorized_publish
    return authorized_publish(conn, output_dir, gate_id=gate_id, responsible=responsible, reason=reason)
