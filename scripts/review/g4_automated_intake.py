"""Deterministic terminal intake for a new AMEX activity statement.

This is the automatic, fail-closed entry point for the G4 flow.  It validates
the two immutable input snapshots and can register AMEX transactions, but it
does not invent property/company/GL decisions, create candidates, materialize a
CSV, or call AppFolio.
"""
import hashlib
import json
import os
from datetime import datetime, timezone
from pathlib import Path

from scripts.ingestion.amex_ledger_adapter import AMEX_CURRENCY, read_amex_activity_csv
from scripts.persistence.ledger import Ledger, connect
from scripts.persistence.migrate import migrate
from scripts.reconciliation.appfolio_adapter import read_appfolio_ledger
from scripts.review.g4_company_reconciliation_report import create as create_company_report


def _canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':'))


def _digest(value):
    return hashlib.sha256(_canonical(value).encode('utf-8')).hexdigest()


def _write_once(path, value):
    path = Path(path)
    if path.exists():
        raise FileExistsError('Refusing to overwrite intake evidence')
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('x', encoding='utf-8', newline='\n') as stream:
        stream.write(json.dumps(value, ensure_ascii=False, indent=2) + '\n')


def _read_verified_json(path, hash_field):
    """Read one immutable evidence artifact and verify its canonical hash."""
    try:
        value = json.loads(Path(path).read_text(encoding='utf-8'))
    except (OSError, json.JSONDecodeError) as error:
        raise FileExistsError('Existing intake evidence is unreadable') from error
    if not isinstance(value, dict):
        raise FileExistsError('Existing intake evidence has an invalid envelope')
    reported = value.get(hash_field)
    body = dict(value)
    body.pop(hash_field, None)
    if not isinstance(reported, str) or _digest(body) != reported:
        raise FileExistsError('Existing intake evidence hash does not verify')
    return value


def _reusable_evidence(evidence_path, company_report_path, exception_report_path, *, execution_id,
                       statement_hash, appfolio_hash, apply):
    """Allow a retry only when its pre-existing immutable evidence is identical in scope."""
    # Validate-only runs have no exception workflow/report.  Apply retries must
    # carry all three artifacts, so a partial package always remains fail-closed.
    paths = ((evidence_path, company_report_path, exception_report_path)
             if apply else (evidence_path, company_report_path))
    existing = tuple(Path(path).exists() for path in paths)
    if not any(existing):
        return None
    if not all(existing):
        raise FileExistsError('Refusing retry with an incomplete immutable evidence package')
    intake = _read_verified_json(evidence_path, 'evidence_sha256')
    exception_report = (_read_verified_json(exception_report_path, 'report_sha256')
                        if apply else None)
    company_report = _read_verified_json(company_report_path, 'report_sha256')
    if (intake.get('event_type') != 'G4_AUTOMATED_ACTIVITY_INTAKE' or
            intake.get('execution_id') != execution_id or
            intake.get('mode') != ('APPLY' if apply else 'VALIDATE_ONLY') or
            intake.get('statement_audit', {}).get('file_hash') != statement_hash or
            intake.get('appfolio_audit', {}).get('file_hash') != appfolio_hash or
            (apply and (exception_report.get('execution_id') != execution_id or
                        exception_report.get('statement_sha256') != statement_hash or
                        exception_report.get('appfolio_sha256') != appfolio_hash)) or
            company_report.get('execution_id') != execution_id):
        raise FileExistsError('Refusing retry against evidence for different inputs')
    return dict(intake=intake, exception_report=exception_report, company_report=company_report)


def _company_report_path(evidence_path):
    evidence_path = Path(evidence_path)
    return evidence_path.with_name(evidence_path.stem + '_company_reconciliation.json')


def _exception_report_path(evidence_path):
    evidence_path = Path(evidence_path)
    return evidence_path.with_name(evidence_path.stem + '_exception_report.json')


def preflight(statement_path, appfolio_path):
    """Validate immutable AMEX and AppFolio inputs without SQLite writes."""
    statement = read_amex_activity_csv(statement_path)
    if statement['audit']['currency'] != AMEX_CURRENCY:
        raise ValueError('AMEX intake currency policy was not applied')
    if statement['exceptions'] or not statement['audit']['complete_amount_control']:
        raise ValueError('AMEX activity input has rejected or unparseable transaction rows')
    appfolio = read_appfolio_ledger(appfolio_path, currency=AMEX_CURRENCY)
    if appfolio['invalid_rows']:
        raise ValueError('AppFolio snapshot has invalid rows')
    return statement, appfolio


def _table_counts(conn, tables):
    return {name: conn.execute(f'SELECT count(*) FROM {name}').fetchone()[0] for name in tables}


def run(database, statement_path, appfolio_path, evidence_path, *, apply=False, now=None,
        notify_exceptions=False, exception_sender=None, exception_publisher=None):
    """Capture non-overwriting intake evidence and optionally register records.

    ``apply`` is the only mutating option.  Registration creates the canonical
    transaction and its default REVIEW_REQUIRED allocation, exactly as the
    ledger contract requires.  Missing approved financial mappings stay in the
    deterministic automation queue; this function has no path to export.
    """
    evidence_path = Path(evidence_path)
    company_report_path = _company_report_path(evidence_path)
    exception_report_path = _exception_report_path(evidence_path)
    statement, appfolio = preflight(statement_path, appfolio_path)
    execution_id = _digest(dict(statement_sha256=statement['audit']['file_hash'],
                                appfolio_sha256=appfolio['audit']['file_hash'],
                                period=max(record['original_date'] for record in statement['records'])[:7]))[:24]
    reusable = _reusable_evidence(evidence_path, company_report_path, exception_report_path,
                                  execution_id=execution_id, statement_hash=statement['audit']['file_hash'],
                                  appfolio_hash=appfolio['audit']['file_hash'], apply=apply)
    run_at = now or datetime.now(timezone.utc).isoformat(timespec='seconds').replace('+00:00', 'Z')
    result = dict(
        schema_version=1,
        event_type='G4_AUTOMATED_ACTIVITY_INTAKE',
        execution_id=execution_id,
        recorded_at=run_at,
        mode='APPLY' if apply else 'VALIDATE_ONLY',
        statement_audit=statement['audit'],
        statement_annotations=[dict(row_number=x['row_number'], reason=x['reason'], amount_cents=x['amount_cents'])
                               for x in statement['annotations']],
        appfolio_audit=appfolio['audit'],
        appfolio_invoices=dict(amex_invoices=len(appfolio['invoices']), other_account_invoices=len(appfolio['other_accounts'])),
        controls=dict(appfolio_called=False, csv_exported=False, export_batches_created=0,
                      export_items_created=0, financial_gate_results_created=0),
    )
    transaction_ids_by_provenance = None
    assignment_evaluations_by_provenance = None
    exception_workflow = None
    exception_detection = None
    if apply:
        database = Path(database)
        # The terminal command may target a fresh isolated run directory.  Create
        # only that explicit parent before SQLite opens the new database.
        database.parent.mkdir(parents=True, exist_ok=True)
        migrations = migrate(database)
        conn = connect(database)
        try:
            protected = ('export_batches', 'export_items', 'g4_internal_export_batches',
                         'g4_internal_export_items', 'g4_internal_export_events', 'g4_financial_gate_results')
            before = _table_counts(conn, protected)
            registration = Ledger(conn).register_transactions(statement['records'])
            after = _table_counts(conn, protected)
            transaction_ids_by_provenance = dict(conn.execute('SELECT provenance_hash,transaction_id FROM transaction_provenance'))
            # Approved rules are evaluated automatically after canonical
            # registration.  The evaluator writes immutable evidence only; it
            # cannot modify allocations, candidates, gates, or exports.
            from scripts.review.g4_accounting_assignment_catalog import evaluate_statement
            assignment_run = evaluate_statement(conn, statement_path, evaluated_at_utc=run_at)
            assignment_evaluations_by_provenance = {item['provenance_hash']: item for item in assignment_run['results']}
            from scripts.review.g4_exception_workflow import create_workflow, detect, dispatch
            exception_detection = detect(conn, statement_path, appfolio_path, detected_at_utc=run_at)
            if notify_exceptions:
                recipient = os.environ.get('RENTIFY_G4_EXCEPTION_RECIPIENT')
                form_url = os.environ.get('RENTIFY_G4_EXCEPTION_FORM_URL')
                sender_address = os.environ.get('RENTIFY_REVIEW_SENDER')
                if not recipient or not form_url or not sender_address:
                    raise ValueError('Exception notification requires externally configured recipient, sender, and Apps Script form URL')
                if exception_sender is None:
                    from scripts.review.gmail import configured_sender
                    exception_sender = configured_sender()
                if exception_detection['cases']:
                    workflow_id = create_workflow(conn, exception_detection, recipient=recipient, form_url=form_url,
                                                  created_at_utc=run_at)
                    # The signed Apps Script authority must be confirmed before
                    # the email exposes its workflow link.  A failed/ambiguous
                    # publication therefore sends no notification; a later run
                    # can safely republish the immutable manifest idempotently.
                    if exception_publisher is not None:
                        exception_publisher(conn, workflow_id)
                    else:
                        receiver_url = os.environ.get('RENTIFY_G4_EXCEPTION_RECEIVER_URL')
                        publish_secret = os.environ.get('RENTIFY_G4_EXCEPTION_PUBLISH_HMAC_SECRET')
                        if not receiver_url or not publish_secret:
                            raise ValueError('Exception notification requires configured Apps Script receiver URL and publication HMAC secret')
                        from scripts.review.g4_exception_apps_script import publish
                        publish(conn, workflow_id, endpoint_url=receiver_url, secret=publish_secret)
                    exception_workflow = dispatch(conn, workflow_id, sender=sender_address, send=exception_sender, now=run_at)
                else:
                    exception_workflow = dict(status='NOT_REQUIRED')
        finally:
            conn.close()
        if before != after:
            raise RuntimeError('Automated intake changed a prohibited export or gate table')
        result['ledger'] = dict(database=str(database.resolve()), migrations=migrations,
                                registration=registration, protected_tables_before=before,
                                protected_tables_after=after)
        result['accounting_rule_evaluation'] = dict(catalog_hash=assignment_run['catalog_hash'],
                                                    automatic=assignment_run['automatic'],
                                                    review_required=assignment_run['review_required'])
        result['exception_workflow'] = exception_workflow or dict(status='NOT_REQUESTED')
        if reusable is None:
            report_body = dict(schema_version=1, report_type='G4_EXCEPTION_REPORT', execution_id=execution_id,
                               generated_at=run_at, statement_sha256=exception_detection['statement_sha256'],
                               appfolio_sha256=exception_detection['appfolio_sha256'], catalog_hash=exception_detection['catalog_hash'],
                               cases=exception_detection['cases'], notification=result['exception_workflow'])
            report_body['report_sha256'] = _digest(report_body)
            _write_once(exception_report_path, report_body)
            result['exception_report'] = dict(path=str(exception_report_path), report_sha256=report_body['report_sha256'],
                                              case_count=len(exception_detection['cases']))
        else:
            result['exception_report'] = dict(path=str(exception_report_path),
                                              report_sha256=reusable['exception_report']['report_sha256'],
                                              case_count=len(reusable['exception_report']['cases']), reused=True)
        result['next_state'] = ('AUTOMATIC_CLASSIFICATION_EVIDENCE_RECORDED'
                                if assignment_run['automatic'] else
                                'AWAITING_APPROVED_PROPERTY_COMPANY_GL_AUTOMATION_CATALOG')
    else:
        result['next_state'] = 'VALIDATED_NO_LEDGER_WRITE'
    if reusable is None:
        company_report = create_company_report(statement_path, appfolio_path, company_report_path,
                                               execution_id=execution_id,
                                               transaction_ids_by_provenance=transaction_ids_by_provenance,
                                               assignment_evaluations_by_provenance=assignment_evaluations_by_provenance,
                                               now=run_at)
        result['company_reconciliation_report'] = dict(path=str(company_report_path),
                                                        report_sha256=company_report['report_sha256'])
    else:
        result['company_reconciliation_report'] = dict(path=str(company_report_path),
                                                        report_sha256=reusable['company_report']['report_sha256'], reused=True)
        result['evidence_reused'] = True
    body = dict(result)
    if reusable is None:
        result['evidence_sha256'] = _digest(body)
        _write_once(evidence_path, result)
    else:
        result['evidence_sha256'] = reusable['intake']['evidence_sha256']
    return result
