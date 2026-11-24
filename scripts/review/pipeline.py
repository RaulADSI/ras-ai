"""Bridge from the approved AMEX run to persistent client review."""
import json
from datetime import datetime, timezone
from pathlib import Path

from scripts.persistence.ledger import connect
from scripts.persistence.migrate import migrate
from scripts.review.service import ReviewService
from scripts.review.catalog import sync_catalog
from scripts.config import MAPPING_RULES
from scripts.review.worker import process_jobs


def create_from_plan(service, plan, *, creation_key, company, recipient, expires_at):
    # This adapter belongs exclusively to the existing approved RAS AMEX scope.
    if company != 'RAS':
        raise ValueError('Approved AMEX adapter only supports RAS')
    expiry = datetime.fromisoformat(expires_at)
    if expiry.tzinfo is None:
        raise ValueError('Timezone required')
    expires_at = expiry.astimezone(timezone.utc).isoformat(timespec='seconds')
    old = service.conn.execute('SELECT request_id,company,recipient,expires_at FROM review_requests WHERE creation_key=?', (creation_key,)).fetchone()
    if old:
        if old[1:] != (company, recipient, expires_at):
            raise ValueError('Existing request configuration changed; revoke and create explicitly')
        return old[0]
    items = []
    for detail in plan['details']:
        if 'UNRESOLVED_PROPERTY' not in detail.get('flags', []) and not detail['property_resolved'].startswith('REVISAR PROP:'):
            continue
        parent = service.conn.execute('SELECT transaction_id FROM transaction_provenance WHERE provenance_hash=?', (detail['provenance_hash'],)).fetchone()
        if not parent:
            raise ValueError('Plan transaction missing from canonical ledger')
        states = service.conn.execute('SELECT eligibility_state FROM allocations WHERE transaction_id=?', parent).fetchall()
        if states and all(row[0] != 'REVIEW_REQUIRED' for row in states):
            continue
        classification = dict(property_code=detail['property_resolved'], vendor_name=detail['vendor_name'],
                              gl_account='DEFAULT_GL' if 'DEFAULT_GL' in detail['flags'] else detail['gl_account'],
                              cash_account=detail['cash_account'], description=detail['merchant_original'],
                              confidence=detail['vendor_score'])
        blockers = [flag for flag in detail.get('flags', []) if flag != 'UNRESOLVED_PROPERTY']
        items.append(dict(transaction_id=parent[0], review_type='UNRESOLVED_PROPERTY',
                          context=dict(company=company, merchant_original=detail['merchant_original'], classification=classification, blockers=blockers)))
    if not items:
        return None
    return service.create(creation_key=creation_key, company=company, currency='USD', recipient=recipient, expires_at=expires_at, items=items)


def advance_review(root, report, config=None):
    """Opt-in creation, automatic recovery of already accepted client decisions.

    Called on reused runs too. It never changes the ingestion fingerprint or
    removes the run registry. Configuration contains no secrets.
    """
    root = Path(root)
    database = root / 'ledger.db'
    if not database.is_file():
        return report
    # Existing installations remain read-only here until review is configured.
    conn = connect(database)
    try:
        installed = conn.execute("SELECT 1 FROM sqlite_master WHERE name='review_requests'").fetchone()
    finally:
        conn.close()
    if config is None and not installed:
        return report
    migrate(database)
    conn = connect(database)
    try:
        service = ReviewService(conn)
        if config is not None:
            sync_catalog(service, config.get('catalog_path', MAPPING_RULES), company=config['company'])
            plan = json.loads((root / 'business_plan.json').read_text(encoding='utf-8'))
            create_from_plan(service, plan, creation_key=config['creation_key'], company=config['company'],
                             recipient=config['recipient'], expires_at=config['expires_at'])
        jobs = conn.execute("SELECT 1 FROM review_jobs WHERE status IN ('QUEUED','FAILED')").fetchone()
        if jobs:
            from scripts.config import VENDOR_LEDGER
            from scripts.reconciliation.appfolio_adapter import read_appfolio_ledger
            appfolio = read_appfolio_ledger(VENDOR_LEDGER)
            if appfolio['invalid_rows']:
                raise ValueError('Invalid AppFolio source; review jobs remain pending')
            report['review_processing'] = process_jobs(conn, appfolio['invoices'] + appfolio['other_accounts'])
        if conn.execute('SELECT 1 FROM review_jobs').fetchone():
            report['totals_by_state'] = dict(conn.execute('SELECT eligibility_state,SUM(amount_cents) FROM allocations GROUP BY eligibility_state'))
            report['allocations_state'] = dict(conn.execute('SELECT eligibility_state,COUNT(*) FROM allocations GROUP BY eligibility_state'))
            report['delivery_state'] = dict(conn.execute('SELECT delivery_state,COUNT(*) FROM export_items GROUP BY delivery_state'))
            report['status'] = 'COMPLETED_WITH_REVIEW' if report['allocations_state'].get('REVIEW_REQUIRED') else 'COMPLETED'
            if conn.execute("SELECT 1 FROM review_jobs WHERE status='FAILED'").fetchone():
                report['status'] = 'CLIENT_REPROCESS_FAILED'
        report['incremental_batch_gates'] = [dict(gate_id=gate_id, submission_id=submission_id, status=status,
                                                   batch_id=batch_id)
                                             for gate_id, submission_id, status, batch_id in conn.execute('''
            SELECT gate_id,submission_id,status,batch_id FROM (
                SELECT *,ROW_NUMBER() OVER (PARTITION BY gate_id ORDER BY event_id DESC) AS rn
                FROM review_incremental_batch_events) WHERE rn=1 ORDER BY gate_id''')]
        report['client_review'] = [dict(request_id=rid, status=status, transaction_count=count, total_cents=total,
                                      pending=pending, accepted=accepted, processed=processed)
                                  for rid, status, count, total, pending, accepted, processed in conn.execute('''
            SELECT r.request_id,r.status,r.transaction_count,r.total_cents,
                SUM(i.status='PENDING'),SUM(i.status='ACCEPTED'),SUM(i.status='PROCESSED')
            FROM review_requests r JOIN review_items i ON i.request_id=r.request_id GROUP BY r.request_id''')]
        return report
    finally:
        conn.close()
