"""Administrative entry point; web submissions use scripts.review.web.create_app."""
import argparse
import json
import os
from pathlib import Path

from scripts.persistence.ledger import connect
from scripts.persistence.migrate import migrate
from scripts.review.delivery import deliver
from scripts.review.gmail import configured_sender
from scripts.review.security import ReviewAccess
from scripts.review.service import ReviewService


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--database', type=Path, required=True)
    actions = parser.add_subparsers(dest='action', required=True)
    actions.add_parser('migrate')
    actions.add_parser('status')
    process = actions.add_parser('process')
    process.add_argument('--appfolio', type=Path, required=True, help='Verified complete AppFolio ledger CSV')
    worker = actions.add_parser('work-once', help='Deliver queued links and process submissions; never publishes batches')
    worker.add_argument('--appfolio', type=Path, required=True)
    authorize_batch = actions.add_parser('authorize-incremental-batch', help='Explicitly publish one authorized internal incremental batch')
    authorize_batch.add_argument('gate_id')
    authorize_batch.add_argument('--responsible', required=True)
    authorize_batch.add_argument('--reason', required=True)
    auth = actions.add_parser('gmail-authorize')
    auth.add_argument('--credentials', type=Path, required=True)
    auth.add_argument('--token', type=Path, required=True)
    catalog = actions.add_parser('catalog-inspect')
    catalog.add_argument('--workbook', type=Path, required=True)
    catalog_import = actions.add_parser('catalog-import')
    catalog_import.add_argument('--workbook', type=Path, default=Path('data/master/mapping_rules.xlsx'))
    catalog_import.add_argument('--company', choices=['RAS'], default='RAS')
    revoke = actions.add_parser('revoke')
    revoke.add_argument('request_id')
    send = actions.add_parser('send')
    send.add_argument('request_id')
    send.add_argument('--retry-uncertain', action='store_true')
    send.add_argument('--pilot-override', help='One-time audited pilot override ID')
    send.add_argument('--pilot-recovery', help='One-time audited recovery ID')
    send.add_argument('--pilot-second-recovery', help='One-time audited second recovery ID')
    intake = actions.add_parser('intake-drive-receipt', help='Verify one persisted Apps Script Drive receipt; never processes jobs')
    intake.add_argument('--receipt', type=Path, required=True)
    intake.add_argument('--manifest', type=Path, required=True)
    exception_receipt = actions.add_parser('g4-intake-exception-receipt', help='Verify one signed G4 exception receipt; evidence only')
    exception_receipt.add_argument('--receipt', type=Path, required=True)
    g4_freeze = actions.add_parser('g4-freeze', help='Create non-overwriting G4.1 evidence using SQLite read-only mode')
    g4_freeze.add_argument('--g3-manifest', type=Path, required=True)
    g4_freeze.add_argument('--output', type=Path, required=True)
    g4_freeze.add_argument('--csv-root', type=Path, required=True)
    g4_freeze.add_argument('--expected-count', type=int, default=29)
    g4_freeze.add_argument('--control-transaction-id', type=int, default=62)
    g4_freeze.add_argument('--frozen-at', help='UTC timestamp for reproducible evidence')
    g4_submit = actions.add_parser('g4-submit', help='Persist G4.2 human resolutions; never runs the financial gate')
    g4_submit.add_argument('--freeze', type=Path, required=True)
    g4_submit.add_argument('--payload', type=Path, required=True)
    g4_submit.add_argument('--operator', required=True)
    g4_candidate = actions.add_parser('g4-build-candidate', help='Build one G4.3.1 candidate; never runs a financial gate')
    g4_candidate.add_argument('--freeze', type=Path, required=True)
    g4_candidate.add_argument('--decision-id', required=True)
    g4_gate = actions.add_parser('g4-financial-gate', help='Evaluate one candidate; evidence only, no export')
    g4_gate.add_argument('--candidate-id', required=True)
    g4_scope = actions.add_parser('g4-register-statement-scope', help='Register complete frozen-statement evidence for a permitted G4 exclusion')
    g4_scope.add_argument('--scope', type=Path, required=True, help='Canonical JSON scope evidence; never an ad-hoc exclusion')
    g4_scope.add_argument('--operator', required=True, help='Authorized Accounting Rentify operator')
    g4_export = actions.add_parser('g4-export-internal', help='Materialize a controlled G4 CSV from explicit READY candidates only')
    g4_export.add_argument('--candidate-id', action='append', required=True)
    g4_export.add_argument('--output', type=Path, required=True)
    g4_export.add_argument('--responsible', required=True)
    g4_export.add_argument('--reason', required=True)
    g4_export.add_argument('--confirm-internal-export', action='store_true', help='Required: records one local G4.4 materialization only')
    g4_approve = actions.add_parser('g4-financial-approve', help='Record one human approval/rejection for a materialized G4 CSV; never imports AppFolio')
    g4_approve.add_argument('--batch-id', required=True)
    g4_approve.add_argument('--approved-by', required=True)
    g4_approve.add_argument('--reason', required=True)
    g4_approve.add_argument('--status', choices=['APPROVED', 'REJECTED'], default='APPROVED')
    g4_intake = actions.add_parser('g4-automated-intake', help='Validate and optionally register a new AMEX activity statement; never exports')
    g4_intake.add_argument('--statement', type=Path, required=True)
    g4_intake.add_argument('--appfolio', type=Path, required=True)
    g4_intake.add_argument('--evidence', type=Path, required=True)
    g4_intake.add_argument('--apply', action='store_true', help='Register valid AMEX rows after preflight; without it the command is read-only')
    g4_intake.add_argument('--notify-exceptions', action='store_true', help='In the same apply cycle, send the configured exception workflow email')
    g4_rule_register = actions.add_parser('g4-register-accounting-rule', help='Register one approved immutable company/property/GL rule')
    g4_rule_register.add_argument('--rule', type=Path, required=True)
    g4_rule_withdraw = actions.add_parser('g4-withdraw-accounting-rule', help='Append an approved withdrawal for one accounting rule version')
    g4_rule_withdraw.add_argument('--withdrawal', type=Path, required=True)
    g4_rule_evaluate = actions.add_parser('g4-evaluate-accounting-rules', help='Evaluate one registered AMEX statement; evidence only')
    g4_rule_evaluate.add_argument('--statement', type=Path, required=True)
    actions.add_parser('incremental-credential-status', help='Check Windows Credential Manager readiness without revealing a secret')
    credential = actions.add_parser('provision-incremental-credential', help='Prompt without echo and store the HMAC in Windows Credential Manager')
    credential.add_argument('--confirm-write', action='store_true', help='Required to persist a credential')
    args = parser.parse_args()
    if args.action == 'catalog-inspect':
        from scripts.review.catalog import inspect_mapping_rules
        print(json.dumps(inspect_mapping_rules(args.workbook), ensure_ascii=True))
        return
    if args.action == 'gmail-authorize':
        from scripts.review.gmail import authorize
        authorize(args.credentials, args.token)
        print('Gmail send authorization saved')
        return
    if args.action == 'incremental-credential-status':
        from scripts.review.windows_credentials import credential_status
        print(json.dumps(credential_status()))
        return
    if args.action == 'provision-incremental-credential':
        if not args.confirm_write:
            parser.error('provision-incremental-credential requires --confirm-write')
        from scripts.review.windows_credentials import prompt_and_write_incremental_hmac_secret
        print(json.dumps(prompt_and_write_incremental_hmac_secret()))
        return
    if args.action == 'migrate':
        print(json.dumps({'migrations': migrate(args.database)}))
        return
    if args.action == 'g4-freeze':
        from scripts.review.g4_freeze import freeze
        print(json.dumps(freeze(args.database, args.g3_manifest, args.output, args.csv_root,
                                 expected_count=args.expected_count, control_transaction_id=args.control_transaction_id,
                                 frozen_at=args.frozen_at), ensure_ascii=False))
        return
    if args.action == 'g4-automated-intake':
        from scripts.review.g4_automated_intake import run
        print(json.dumps(run(args.database, args.statement, args.appfolio, args.evidence,
                             apply=args.apply, notify_exceptions=args.notify_exceptions), ensure_ascii=False))
        return
    if not args.database.is_file():
        parser.error('Database does not exist')
    conn = connect(args.database)
    try:
        service = ReviewService(conn)
        if args.action == 'catalog-import':
            from scripts.review.catalog import sync_catalog
            result = sync_catalog(service, args.workbook, company=args.company)
            print(json.dumps(result, ensure_ascii=True))
        elif args.action == 'g4-submit':
            from scripts.review.g4_resolution import submit
            print(json.dumps(submit(conn, args.freeze, json.loads(args.payload.read_text(encoding='utf-8')), operator=args.operator)))
        elif args.action == 'g4-build-candidate':
            from scripts.review.g4_candidates import build
            print(json.dumps(build(conn, args.freeze, args.decision_id)))
        elif args.action == 'g4-financial-gate':
            from scripts.review.g4_financial_gate import evaluate
            print(json.dumps(evaluate(conn, args.candidate_id)))
        elif args.action == 'g4-register-statement-scope':
            from scripts.review.g4_exclusions import register_complete_statement_scope
            print(json.dumps(register_complete_statement_scope(
                conn, json.loads(args.scope.read_text(encoding='utf-8')), registered_by=args.operator)))
        elif args.action == 'g4-register-accounting-rule':
            from scripts.review.g4_accounting_assignment_catalog import register_rule
            print(json.dumps(register_rule(conn, json.loads(args.rule.read_text(encoding='utf-8'))), ensure_ascii=False))
        elif args.action == 'g4-withdraw-accounting-rule':
            from scripts.review.g4_accounting_assignment_catalog import withdraw_rule
            print(json.dumps(withdraw_rule(conn, json.loads(args.withdrawal.read_text(encoding='utf-8'))), ensure_ascii=False))
        elif args.action == 'g4-evaluate-accounting-rules':
            from scripts.review.g4_accounting_assignment_catalog import evaluate_statement
            print(json.dumps(evaluate_statement(conn, args.statement), ensure_ascii=False))
        elif args.action == 'g4-export-internal':
            if not args.confirm_internal_export:
                parser.error('g4-export-internal requires --confirm-internal-export')
            from scripts.review.g4_internal_export import export
            print(json.dumps(export(conn, args.candidate_id, args.output,
                                    responsible=args.responsible, reason=args.reason)))
        elif args.action == 'g4-financial-approve':
            from scripts.review.g4_financial_approval import approve
            print(json.dumps(approve(conn, args.batch_id, approved_by=args.approved_by,
                                     reason=args.reason, status=args.status)))
        elif args.action == 'status':
            requests = [dict(request_id=rid, status=status, count=count, total_cents=total) for rid, status, count, total in conn.execute('SELECT request_id,status,transaction_count,total_cents FROM review_requests')]
            jobs = [dict(submission_id=sid, status=status, attempts=attempts, error=error) for sid, status, attempts, error in conn.execute('SELECT submission_id,status,attempts,last_error FROM review_jobs')]
            print(json.dumps(dict(requests=requests, jobs=jobs)))
        elif args.action == 'intake-drive-receipt':
            from scripts.review.drive_intake import consume_drive_receipt
            receipt = json.loads(args.receipt.read_text(encoding='utf-8'))
            manifest = json.loads(args.manifest.read_text(encoding='utf-8'))
            print(json.dumps(consume_drive_receipt(service, receipt, manifest)))
        elif args.action == 'g4-intake-exception-receipt':
            secret = os.environ.get('RENTIFY_G4_EXCEPTION_RECEIPT_HMAC_SECRET')
            if not secret:
                parser.error('g4-intake-exception-receipt requires RENTIFY_G4_EXCEPTION_RECEIPT_HMAC_SECRET')
            from scripts.review.g4_exception_apps_script import verify_and_persist
            receipt = json.loads(args.receipt.read_text(encoding='utf-8'))
            print(json.dumps(verify_and_persist(conn, receipt, secret=secret)))
        elif args.action == 'revoke':
            service.revoke(args.request_id)
            print('REVOKED')
        elif args.action == 'authorize-incremental-batch':
            from scripts.review.batch_authorization import authorize_incremental_batch
            result = authorize_incremental_batch(conn, args.gate_id, responsible=args.responsible,
                                                  reason=args.reason, output_dir=args.database.parent / 'exports')
            print(json.dumps(result))
        elif args.action in ('process', 'work-once'):
            from scripts.reconciliation.appfolio_adapter import read_appfolio_ledger
            from scripts.review.worker import process_jobs
            appfolio = read_appfolio_ledger(args.appfolio)
            if appfolio['invalid_rows']:
                raise ValueError('AppFolio contains invalid rows; no jobs processed')
            invoices = appfolio['invoices'] + appfolio['other_accounts']
            if args.action == 'work-once':
                from scripts.review.runner import run_once
                access = ReviewAccess(service, os.environ['RENTIFY_REVIEW_SECRET'])
                sender = configured_sender()
                result = run_once(service, access, origin=os.environ['RENTIFY_REVIEW_ORIGIN'], sender=os.environ['RENTIFY_REVIEW_SENDER'],
                                  send=sender, invoices=invoices, output_dir=args.database.parent / 'exports')
            else:
                results = process_jobs(conn, invoices)
                result = dict(jobs=results)
            print(json.dumps(result))
            if any(job['status'] == 'FAILED' for job in result['jobs'].values()) or 'NEEDS_ATTENTION' in result.get('deliveries', {}).values():
                raise SystemExit(1)
        elif args.action == 'send':
            access = ReviewAccess(service, os.environ['RENTIFY_REVIEW_SECRET'])
            sender = configured_sender()
            print(deliver(service, access, args.request_id,
                          origin=None if (args.pilot_override or args.pilot_recovery or args.pilot_second_recovery) else os.environ['RENTIFY_REVIEW_ORIGIN'],
                          sender=os.environ['RENTIFY_REVIEW_SENDER'], send=sender,
                          retry_uncertain=args.retry_uncertain, pilot_override_id=args.pilot_override,
                          pilot_recovery_id=args.pilot_recovery,
                          pilot_second_recovery_id=args.pilot_second_recovery))
    finally:
        conn.close()


if __name__ == '__main__':
    main()
