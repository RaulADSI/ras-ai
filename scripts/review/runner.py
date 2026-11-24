"""One worker iteration for a process supervisor; no background tasks on import."""
from scripts.review.delivery import deliver
from scripts.review.worker import process_jobs


def run_once(service, access, *, origin, sender, send, invoices, output_dir):
    deliveries = {}
    for request_id, in service.conn.execute("SELECT request_id FROM review_deliveries WHERE status='QUEUED'").fetchall():
        try:
            deliveries[request_id] = deliver(service, access, request_id, origin=origin, sender=sender, send=send)
        except (ValueError, RuntimeError):
            deliveries[request_id] = 'NEEDS_ATTENTION'
    jobs = process_jobs(service.conn, invoices)
    return dict(deliveries=deliveries, jobs=jobs)
