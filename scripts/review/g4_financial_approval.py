"""Append-only human approval for an already materialized internal G4 CSV.

This module deliberately has no AppFolio client and does not publish a CSV.
"""
import json
import uuid
import hashlib
from pathlib import Path

from scripts.persistence.ledger import Ledger
from scripts.review.service import digest, encoded, text, utcnow


def approve(conn, batch_id, *, approved_by, reason, status='APPROVED'):
    """Record an explicit decision bound to the immutable materialization hash."""
    text(batch_id, 'batch_id')
    text(approved_by, 'approved_by')
    text(reason, 'reason', 4000)
    if status not in ('APPROVED', 'REJECTED'):
        raise ValueError('Invalid approval status')
    with Ledger(conn)._atomic():
        row = conn.execute('''SELECT csv_sha256,transaction_set_hash,selection_snapshot_hash,
                                     selection_snapshot_json,rule_set_version,batch_total_cents,
                                     generated_at_utc,file_path,materialization_hash
                              FROM g4_csv_materializations WHERE batch_id=?''', (batch_id,)).fetchone()
        if not row:
            raise ValueError('CSV must be materialized before financial approval')
        csv_sha256, transaction_set_hash, snapshot_hash, snapshot_json, rule_version, total, generated_at, path, materialization_hash = row
        # Re-hash persisted facts before approving; a modified snapshot cannot be approved.
        snapshot = json.loads(snapshot_json)
        if digest(encoded(snapshot)) != snapshot_hash:
            raise ValueError('Materialized selection snapshot integrity failure')
        try:
            file_hash = hashlib.sha256(Path(path).read_bytes()).hexdigest()
        except OSError as error:
            raise ValueError('Materialized CSV is unavailable for approval') from error
        if file_hash != csv_sha256:
            raise ValueError('Materialized CSV bytes changed after generation')
        evidence = dict(schema_version=1, approval_id=uuid.uuid4().hex, batch_id=batch_id,
                        csv_sha256=csv_sha256, transaction_set_hash=transaction_set_hash,
                        selection_snapshot_hash=snapshot_hash, batch_total_cents=total,
                        rule_set_version=rule_version, approved_by=approved_by,
                        approved_at_utc=utcnow(), approval_status=status, reason=reason,
                        materialization_hash=materialization_hash, generated_at_utc=generated_at,
                        file_path=path, appfolio_import_authorized=False)
        evidence_hash = digest(encoded(evidence))
        conn.execute('''INSERT INTO g4_financial_approval_events VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)''',
                     (evidence['approval_id'],batch_id,csv_sha256,transaction_set_hash,snapshot_hash,total,
                      rule_version,approved_by,evidence['approved_at_utc'],status,reason,encoded(evidence),evidence_hash))
        # The state is derived only from immutable facts and is updated only by a new event.
        conn.execute('''INSERT INTO g4_financial_approval_state VALUES (?,?,?,?,?)
                        ON CONFLICT(batch_id) DO UPDATE SET approval_id=excluded.approval_id,
                        approval_status=excluded.approval_status,materialization_hash=excluded.materialization_hash,
                        derived_at_utc=excluded.derived_at_utc''',
                     (batch_id,evidence['approval_id'],status,materialization_hash,evidence['approved_at_utc']))
        Ledger(conn)._audit('G4_FINANCIAL_APPROVAL_RECORDED', dict(batch_id=batch_id, approval_id=evidence['approval_id'],
                                                                     status=status, csv_sha256=csv_sha256,
                                                                     appfolio_import_authorized=False))
        return dict(approval_id=evidence['approval_id'], batch_id=batch_id, approval_status=status,
                    csv_sha256=csv_sha256, transaction_set_hash=transaction_set_hash,
                    selection_snapshot_hash=snapshot_hash, batch_total_cents=total,
                    rule_set_version=rule_version, appfolio_import_authorized=False)
