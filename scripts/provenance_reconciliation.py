"""Append-only provenance reconciliation for interrupted approved AMEX runs.

This module deliberately owns only the run registry.  It never rewrites the
historical confirmation file and it has no access to accounting classifications.
"""
import hashlib
import json
from datetime import datetime, timezone


STATES = ("PENDING", "RECONCILED", "OBSOLETE")


def _now():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _decision_id(amount_cents, provenance_hash):
    payload = json.dumps([int(amount_cents), provenance_hash], separators=(",", ":"))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def initialize_registry(conn):
    """Install registry-only tables and immutable event history.

    This is intentionally separate from the financial-ledger migrations because
    ``runs.db`` is a registry, not an accounting database.
    """
    conn.execute("""CREATE TABLE IF NOT EXISTS provenance_reconciliations (
        event_id INTEGER PRIMARY KEY,
        fingerprint TEXT NOT NULL REFERENCES runs(fingerprint),
        historical_decision TEXT NOT NULL,
        historical_provenance_hash TEXT NOT NULL CHECK(length(historical_provenance_hash)=64),
        amount_cents INTEGER NOT NULL CHECK(typeof(amount_cents)='integer'),
        source_file_hash TEXT,
        current_row INTEGER,
        current_provenance_hash TEXT CHECK(current_provenance_hash IS NULL OR length(current_provenance_hash)=64),
        status TEXT NOT NULL CHECK(status IN ('PENDING','RECONCILED','OBSOLETE')),
        responsible TEXT NOT NULL,
        decided_at TEXT NOT NULL,
        reason TEXT NOT NULL,
        evidence_hash TEXT NOT NULL CHECK(length(evidence_hash)=64),
        CHECK((status='PENDING' AND source_file_hash IS NULL AND current_row IS NULL AND current_provenance_hash IS NULL)
           OR (status='OBSOLETE' AND current_row IS NULL AND current_provenance_hash IS NULL)
           OR (status='RECONCILED' AND length(source_file_hash)=64 AND current_row > 1 AND current_provenance_hash IS NOT NULL)
    )
    )""")
    conn.execute("""CREATE UNIQUE INDEX IF NOT EXISTS one_pending_reconciliation
        ON provenance_reconciliations(fingerprint,historical_decision) WHERE status='PENDING'""")
    conn.execute("""CREATE TABLE IF NOT EXISTS run_recovery_events (
        event_id INTEGER PRIMARY KEY,
        fingerprint TEXT NOT NULL REFERENCES runs(fingerprint),
        state TEXT NOT NULL CHECK(state IN ('INCOMPLETE','REQUIRES_RECONCILIATION','READY_FOR_RERUN','COMPLETED')),
        responsible TEXT NOT NULL,
        occurred_at TEXT NOT NULL,
        reason TEXT NOT NULL,
        evidence_hash TEXT NOT NULL CHECK(length(evidence_hash)=64)
    )""")
    conn.execute("""CREATE TABLE IF NOT EXISTS recovery_validations (
        validation_id INTEGER PRIMARY KEY, fingerprint TEXT NOT NULL REFERENCES runs(fingerprint),
        root TEXT NOT NULL, result TEXT NOT NULL CHECK(result IN ('VALIDATION_PASSED','VALIDATION_REJECTED')),
        evidence_json TEXT NOT NULL, evidence_hash TEXT NOT NULL UNIQUE, responsible TEXT NOT NULL,
        context TEXT NOT NULL, validated_at TEXT NOT NULL
    )""")
    conn.execute("""CREATE TRIGGER IF NOT EXISTS provenance_reconciliation_no_update
        BEFORE UPDATE ON provenance_reconciliations BEGIN SELECT RAISE(ABORT,'Reconciliation evidence is immutable'); END""")
    conn.execute("""CREATE TRIGGER IF NOT EXISTS provenance_reconciliation_no_delete
        BEFORE DELETE ON provenance_reconciliations BEGIN SELECT RAISE(ABORT,'Reconciliation evidence is immutable'); END""")
    conn.execute("""CREATE TRIGGER IF NOT EXISTS run_recovery_event_no_update
        BEFORE UPDATE ON run_recovery_events BEGIN SELECT RAISE(ABORT,'Run recovery history is immutable'); END""")
    conn.execute("""CREATE TRIGGER IF NOT EXISTS run_recovery_event_no_delete
        BEFORE DELETE ON run_recovery_events BEGIN SELECT RAISE(ABORT,'Run recovery history is immutable'); END""")
    conn.execute("""CREATE TRIGGER IF NOT EXISTS recovery_validation_no_update
        BEFORE UPDATE ON recovery_validations BEGIN SELECT RAISE(ABORT,'Validation evidence is immutable'); END""")
    conn.execute("""CREATE TRIGGER IF NOT EXISTS recovery_validation_no_delete
        BEFORE DELETE ON recovery_validations BEGIN SELECT RAISE(ABORT,'Validation evidence is immutable'); END""")


def seed_pending(conn, fingerprint, confirmations, *, evidence_hash, responsible='system'):
    """Record the original decisions as pending without changing their source."""
    if len(evidence_hash) != 64:
        raise ValueError('Invalid historical evidence hash')
    for amount, provenance in confirmations.items():
        identifier = _decision_id(amount, provenance)
        exists = conn.execute("SELECT 1 FROM provenance_reconciliations WHERE fingerprint=? AND historical_decision=?",
                              (fingerprint, identifier)).fetchone()
        if exists:
            continue
        conn.execute("""INSERT INTO provenance_reconciliations
            (fingerprint,historical_decision,historical_provenance_hash,amount_cents,status,responsible,decided_at,reason,evidence_hash)
            VALUES (?,?,?,?, 'PENDING',?,?,?,?)""",
            (fingerprint, identifier, provenance, int(amount), responsible, _now(),
             'Historical confirmation requires explicit provenance reconciliation', evidence_hash))


def record_resolution(conn, fingerprint, *, amount_cents, historical_provenance_hash,
                      status, responsible, reason, evidence_hash,
                      source_file_hash=None, current_row=None, current_provenance_hash=None):
    """Append a human-approved resolution; identifiers are the only mutable scope."""
    if status not in ('RECONCILED', 'OBSOLETE'):
        raise ValueError('Resolution must be RECONCILED or OBSOLETE')
    if not responsible.strip() or not reason.strip() or len(evidence_hash) != 64:
        raise ValueError('Responsible, reason and evidence hash are required')
    identifier = _decision_id(amount_cents, historical_provenance_hash)
    pending = conn.execute("""SELECT 1 FROM provenance_reconciliations
        WHERE fingerprint=? AND historical_decision=? AND status='PENDING'""", (fingerprint, identifier)).fetchone()
    final = conn.execute("""SELECT 1 FROM provenance_reconciliations
        WHERE fingerprint=? AND historical_decision=? AND status IN ('RECONCILED','OBSOLETE')""", (fingerprint, identifier)).fetchone()
    if not pending or final:
        raise ValueError('Historical decision is not pending')
    if status == 'RECONCILED' and (not isinstance(current_row, int) or current_row <= 1 or
                                   not isinstance(source_file_hash, str) or len(source_file_hash) != 64 or
                                   not isinstance(current_provenance_hash, str) or len(current_provenance_hash) != 64):
        raise ValueError('Complete current evidence is required for reconciliation')
    if status == 'OBSOLETE' and any(x is not None for x in (source_file_hash, current_row, current_provenance_hash)):
        raise ValueError('Obsolete decisions cannot point to current evidence')
    conn.execute("""INSERT INTO provenance_reconciliations
        (fingerprint,historical_decision,historical_provenance_hash,amount_cents,source_file_hash,current_row,current_provenance_hash,status,responsible,decided_at,reason,evidence_hash)
        VALUES (?,?,?,?,?,?,?,?,?,?,?,?)""",
        (fingerprint, identifier, historical_provenance_hash, int(amount_cents), source_file_hash, current_row,
         current_provenance_hash, status, responsible, _now(), reason, evidence_hash))


def ready_for_rerun(conn, fingerprint, *, responsible='system'):
    """Gate recovery and append state transitions; safely repeatable."""
    rows = conn.execute("""SELECT historical_decision, status FROM provenance_reconciliations
        WHERE fingerprint=? ORDER BY event_id""", (fingerprint,)).fetchall()
    latest = {decision: status for decision, status in rows}
    if not latest or 'PENDING' in latest.values():
        _append_state(conn, fingerprint, 'REQUIRES_RECONCILIATION', responsible,
                      'One or more historical decisions remain pending')
        return False
    _append_state(conn, fingerprint, 'READY_FOR_RERUN', responsible,
                  'Every historical decision has an explicit terminal resolution')
    return True


def _append_state(conn, fingerprint, state, responsible, reason):
    last = conn.execute("SELECT state FROM run_recovery_events WHERE fingerprint=? ORDER BY event_id DESC LIMIT 1",
                        (fingerprint,)).fetchone()
    if last == (state,):
        return
    evidence = hashlib.sha256(json.dumps([fingerprint, state, reason], separators=(",", ":")).encode()).hexdigest()
    conn.execute("INSERT INTO run_recovery_events(fingerprint,state,responsible,occurred_at,reason,evidence_hash) VALUES (?,?,?,?,?,?)",
                 (fingerprint, state, responsible, _now(), reason, evidence))


def recover_run(conn, fingerprint, rerun, *, responsible='system'):
    """Execute one isolated rerun only after the append-only gate is ready."""
    row = conn.execute('SELECT root,report FROM runs WHERE fingerprint=?', (fingerprint,)).fetchone()
    if not row:
        raise ValueError('Run does not exist')
    if row[1] is not None:
        return json.loads(row[1])
    last = conn.execute('SELECT state FROM run_recovery_events WHERE fingerprint=? ORDER BY event_id DESC LIMIT 1', (fingerprint,)).fetchone()
    if last != ('READY_FOR_RERUN',):
        raise ValueError('Run is not ready for recovery')
    # The callback is run before the single registry commit: a failure leaves the
    # run incomplete and retryable, while a successful result is persisted once.
    result = rerun(row[0])
    encoded = json.dumps(result, sort_keys=True, ensure_ascii=False)
    conn.execute('UPDATE runs SET report=? WHERE fingerprint=? AND report IS NULL', (encoded, fingerprint))
    _append_state(conn, fingerprint, 'COMPLETED', responsible, 'Recovered existing incomplete run')
    return result


def validate_recovery_ready(conn, fingerprint, *, responsible, context):
    """Persist preparation evidence only; never invokes financial recovery."""

    run = conn.execute(
        'SELECT root, report FROM runs WHERE fingerprint=?',
        (fingerprint,),
    ).fetchone()

    if not run:
        return _record_validation(
            conn,
            fingerprint,
            '',
            'VALIDATION_REJECTED',
            [],
            responsible,
            context,
            'Run does not exist',
        )

    root, report = run

    if report is not None:
        return _record_validation(
            conn,
            fingerprint,
            root,
            'VALIDATION_REJECTED',
            [],
            responsible,
            context,
            'Run already has a financial report',
        )

    last = conn.execute(
        '''SELECT state
           FROM run_recovery_events
           WHERE fingerprint=?
           ORDER BY event_id DESC
           LIMIT 1''',
        (fingerprint,),
    ).fetchone()

    if last != ('READY_FOR_RERUN',):
        return _record_validation(
            conn,
            fingerprint,
            root,
            'VALIDATION_REJECTED',
            [],
            responsible,
            context,
            'Run is not READY_FOR_RERUN',
        )

    latest = {}

    rows = conn.execute(
        '''SELECT historical_decision,
                  status,
                  current_provenance_hash,
                  source_file_hash,
                  current_row
           FROM provenance_reconciliations
           WHERE fingerprint=?
           ORDER BY event_id''',
        (fingerprint,),
    )

    for decision, status, provenance, source_hash, row in rows:
        latest[decision] = {
            'status': status,
            'current_provenance_hash': provenance,
            'source_file_hash': source_hash,
            'row': row,
        }

    reconciliations = [
        dict(decision=decision, **values)
        for decision, values in sorted(latest.items())
    ]

    incomplete = (
        not latest
        or any(
            values['status'] != 'RECONCILED'
            or not values['current_provenance_hash']
            or not values['source_file_hash']
            or not isinstance(values['row'], int)
            or values['row'] <= 1
            for values in latest.values()
        )
    )

    if incomplete:
        return _record_validation(
            conn,
            fingerprint,
            root,
            'VALIDATION_REJECTED',
            reconciliations,
            responsible,
            context,
            'Effective reconciliations are incomplete',
        )

    return _record_validation(
        conn,
        fingerprint,
        root,
        'VALIDATION_PASSED',
        reconciliations,
        responsible,
        context,
        '',
    )


def _record_validation(
    conn,
    fingerprint,
    root,
    result,
    reconciliations,
    responsible,
    context,
    reason,
):
    evidence = {
        'fingerprint': fingerprint,
        'root': root,
        'result': result,
        'reconciliations': reconciliations,
        'reason': reason,
    }

    encoded = json.dumps(
        evidence,
        sort_keys=True,
        separators=(',', ':'),
    )
    digest = hashlib.sha256(encoded.encode()).hexdigest()

    old = conn.execute(
        '''SELECT result, evidence_json
           FROM recovery_validations
           WHERE evidence_hash=?''',
        (digest,),
    ).fetchone()

    if old:
        return json.loads(old[1])

    conn.execute(
        '''INSERT INTO recovery_validations(
               fingerprint,
               root,
               result,
               evidence_json,
               evidence_hash,
               responsible,
               context,
               validated_at
           )
           VALUES (?, ?, ?, ?, ?, ?, ?, ?)''',
        (
            fingerprint,
            root,
            result,
            encoded,
            digest,
            responsible,
            context,
            _now(),
        ),
    )

    return evidence

def submit_controlled_resolution(conn, fingerprint, payload, *, source_path, forensic_report_path):
    """Validate a human JSON resolution against frozen forensic evidence.

    It intentionally accepts no accounting fields and delegates the sole write to
    ``record_resolution``.
    """
    if not isinstance(payload, dict):
        raise TypeError('Resolution must be a JSON object')
    decision = payload.get('decision')
    required = {'request_id', 'decision', 'responsible', 'reason'}
    evidence = payload.get('approved_current_evidence')
    if decision == 'RECONCILED':
        if set(payload) != required | {'approved_current_evidence'} or not isinstance(evidence, dict) or set(evidence) != {'source_file_hash', 'row', 'current_provenance_hash'}:
            raise ValueError('RECONCILED requires exactly one complete current evidence object')
    elif decision == 'OBSOLETE':
        if set(payload) != required:
            raise ValueError('OBSOLETE cannot include current evidence')
    else:
        raise ValueError('Unsupported resolution decision')
    pending = conn.execute("""SELECT historical_provenance_hash,amount_cents FROM provenance_reconciliations
        WHERE fingerprint=? AND historical_decision=? AND status='PENDING'""", (fingerprint, payload['request_id'])).fetchone()
    if not pending:
        raise ValueError('Request is not pending for this run')
    report = json.loads(open(forensic_report_path, encoding='utf-8').read())
    expected = next((x for x in report.get('confirmations', [])
                     if x['historical_provenance'] == pending[0] and x['amount_cents'] == pending[1]), None)
    if not expected:
        raise ValueError('Historical decision is absent from forensic evidence')
    evidence_hash = hashlib.sha256(json.dumps(expected, sort_keys=True, separators=(',', ':')).encode()).hexdigest()
    if decision == 'RECONCILED':
        from pathlib import Path
        from scripts.ingestion.amex_ledger_adapter import read_annotated_amex_csv
        raw_bytes = Path(source_path).read_bytes()
        actual_file_hash = hashlib.sha256(raw_bytes).hexdigest()
        if evidence['source_file_hash'] != actual_file_hash:
            raise ValueError('Source file hash does not match frozen input')
        if report.get('source_audit', {}).get('file_hash') != actual_file_hash:
            raise ValueError('Source file differs from forensic audit input')
        raw = read_annotated_amex_csv(source_path, account_ref='AMEX', currency='USD')
        row = next((r for r in raw['records'] if r['row_number'] == evidence['row']), None)
        if not row or row['provenance_hash'] != evidence['current_provenance_hash']:
            raise ValueError('Current row or provenance does not match source')
        if expected['source_row'] != evidence['row'] or expected['current_provenance'] != evidence['current_provenance_hash']:
            raise ValueError('Current evidence does not match forensic audit')
        record_resolution(conn, fingerprint, amount_cents=pending[1], historical_provenance_hash=pending[0],
                          status=decision, responsible=payload['responsible'], reason=payload['reason'], evidence_hash=evidence_hash,
                          source_file_hash=actual_file_hash, current_row=evidence['row'], current_provenance_hash=row['provenance_hash'])
    else:
        record_resolution(conn, fingerprint, amount_cents=pending[1], historical_provenance_hash=pending[0],
                          status=decision, responsible=payload['responsible'], reason=payload['reason'], evidence_hash=evidence_hash)
