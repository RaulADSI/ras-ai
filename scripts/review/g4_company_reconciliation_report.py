"""Automatic, read-only AMEX company reconciliation report."""
import argparse
import hashlib
import json
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

from scripts.ingestion.amex_ledger_adapter import AMEX_CURRENCY, read_amex_activity_csv
from scripts.persistence.ledger import parse_to_cents
from scripts.reconciliation.appfolio_adapter import read_appfolio_ledger
from scripts.review.g4_appfolio_match_report import DATE_POLICY, WINDOW_DAYS, _candidates, _distribution_conflicts, _status


UNASSIGNED = 'UNASSIGNED'
APPFOLIO_SCOPE_VERSION = 'ras-legacy-scope-v1'


def _appfolio_scope(context, company):
    """Apply the existing approved RAS population rule without inferring scope."""
    holder = context['account_holder'].upper().strip()
    source_company = context['company'].upper().strip()
    gl_hint = context['gl_hint'].upper().strip()
    is_ras = 'RAS' in source_company or 'REITER' in source_company or 'RAS' in gl_hint or 'REITER' in gl_hint
    if 'RICHARD LIBUTTI' in holder and 'HAPPY TRAILERS' in source_company:
        return 'OUT_OF_SCOPE_APPFOLIO', 'RICHARD_HAPPY_TRAILERS_EXCLUSION'
    if is_ras:
        return 'IN_SCOPE_APPFOLIO', 'RAS_OR_REITER_SOURCE_RULE'
    if 'ARMANDO ARMAS' in holder:
        return 'IN_SCOPE_APPFOLIO', 'ARMANDO_RAS_SCOPE_RULE'
    if 'RICHARD LIBUTTI' in holder:
        return 'IN_SCOPE_APPFOLIO', 'RICHARD_RAS_SCOPE_RULE'
    if company in ('HTR', 'RR'):
        return 'OUT_OF_SCOPE_APPFOLIO', 'HTR_RR_OUT_OF_SCOPE'
    return 'REVIEW_REQUIRED_SCOPE', 'UNRESOLVED_SCOPE'


def _canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':'))


def _digest(value):
    return hashlib.sha256(_canonical(value).encode('utf-8')).hexdigest()


def _write_once(path, value):
    path = Path(path)
    if path.exists():
        raise FileExistsError('Refusing to overwrite company reconciliation evidence')
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('x', encoding='utf-8', newline='\n') as stream:
        stream.write(json.dumps(value, ensure_ascii=False, indent=2) + '\n')


def _period(records):
    if not records:
        raise ValueError('Statement has no accepted transactions')
    # The newest transaction date identifies the activity statement's reporting
    # month without relying on a mutable filename convention.
    return max(record['original_date'] for record in records)[:7]


def _review_reason(company, match_status, assignment_evaluation=None):
    if company == UNASSIGNED and assignment_evaluation and assignment_evaluation['outcome'] == 'REVIEW_REQUIRED':
        return assignment_evaluation['reason_codes'][0]
    if company == UNASSIGNED:
        return 'MISSING_COMPANY_ASSIGNMENT'
    if match_status == 'DATE_DISCREPANCY':
        return 'APPFOLIO_DATE_DISCREPANCY'
    if match_status == 'AMBIGUOUS':
        return 'AMBIGUOUS_APPFOLIO_MATCH'
    return None


def build(statement_path, appfolio_path, *, execution_id=None, transaction_ids_by_provenance=None,
          assignment_evaluations_by_provenance=None, coverage_evidence_reference=None, now=None):
    """Build the report in memory. It performs no SQLite or external writes."""
    statement = read_amex_activity_csv(statement_path)
    if statement['audit']['currency'] != AMEX_CURRENCY or statement['exceptions']:
        raise ValueError('AMEX input is not eligible for company reconciliation')
    appfolio = read_appfolio_ledger(appfolio_path, currency=AMEX_CURRENCY)
    if appfolio['invalid_rows']:
        raise ValueError('AppFolio snapshot has invalid rows')
    if execution_id is None:
        execution_id = _digest(dict(statement_sha256=statement['audit']['file_hash'],
                                    appfolio_sha256=appfolio['audit']['file_hash'],
                                    period=_period(statement['records'])))[:24]
    contexts = {item['provenance_hash']: item for item in statement['contexts']}
    rows = []
    for record in statement['records']:
        context = contexts[record['provenance_hash']]
        source_company = context['company'].strip()
        evaluation = (assignment_evaluations_by_provenance or {}).get(record['provenance_hash'])
        automatic = bool(evaluation and evaluation['outcome'] == 'AUTO_CLASSIFIED')
        company = evaluation['assignment']['company'] if automatic else (source_company or UNASSIGNED)
        scope, scope_reason = _appfolio_scope(context, company)
        if scope == 'IN_SCOPE_APPFOLIO':
            candidates = _candidates(record, context, appfolio['invoices'], appfolio['unreferenced_distribution_pools'])
            match_status = _status(candidates)
        else:
            candidates = []
            match_status = scope
        rows.append(dict(transaction_id=(transaction_ids_by_provenance or {}).get(record['provenance_hash']),
                         stable_transaction_id='amex:' + record['provenance_hash'],
                         provenance_hash=record['provenance_hash'], source_row=record['row_number'],
                         original_date=record['original_date'], amount_cents=parse_to_cents(record['amount_str']),
                         currency=record['currency'], merchant=context['merchant'], cardholder=context['account_holder'],
                         account_ref=context['source_account_ref'], source_company=source_company or UNASSIGNED,
                         company=company,
                         company_evidence=('APPROVED_ACCOUNTING_RULE' if automatic else
                                           ('SOURCE_ANNOTATION' if company != UNASSIGNED else 'MISSING_SOURCE_ANNOTATION')),
                         applied_rule_versions=([dict(rule_id=evaluation['rule_id'], rule_version=evaluation['rule_version'])]
                                                if automatic else []),
                         accounting_rule_outcome=(evaluation['outcome'] if evaluation else 'NOT_EVALUATED'),
                         appfolio_scope=scope, appfolio_scope_reason=scope_reason,
                         appfolio_match_status=match_status, appfolio_candidates=candidates,
                         review_reason=_review_reason(company, match_status, evaluation)))
    group_rows = {}
    distribution_conflicts = _distribution_conflicts([
        (row['provenance_hash'], row['appfolio_candidates']) for row in rows
        if row['appfolio_scope'] == 'IN_SCOPE_APPFOLIO'
    ])
    for row in rows:
        if row['provenance_hash'] in distribution_conflicts:
            row['appfolio_match_status'] = _status(row['appfolio_candidates'], overlapping_distribution=True)
            row['review_reason'] = 'AMBIGUOUS_APPFOLIO_MATCH'
            row['distribution_source_line_conflict'] = True
        else:
            row['distribution_source_line_conflict'] = False
    for row in rows:
        group_rows.setdefault(row['company'], []).append(row)
    groups = [dict(company=company, transaction_count=len(items), amount_cents=sum(item['amount_cents'] for item in items),
                   classification_state='UNASSIGNED' if company == UNASSIGNED else 'SOURCE_IDENTIFIED')
              for company, items in sorted(group_rows.items())]
    group_amounts = {item['company']: item['amount_cents'] for item in groups}
    accepted = statement['audit']['accepted_total_cents']
    company_total = sum(group_amounts.values())
    ras_control = None
    if 'RAS' in group_amounts:
        # This is a reconciliation control only.  It must never be interpreted
        # as a company assignment rule for the UNASSIGNED population.
        scoped = [row for row in rows if row['appfolio_scope'] == 'IN_SCOPE_APPFOLIO']
        ras_control = dict(company='RAS', explicit_ras_cents=group_amounts['RAS'],
                           unassigned_cents=group_amounts.get(UNASSIGNED, 0),
                           rule_scoped_transaction_count=len(scoped),
                           rule_scoped_total_cents=sum(row['amount_cents'] for row in scoped),
                           expected_total_cents=sum(row['amount_cents'] for row in scoped),
                           classification_approved=False,
                           basis='RAS_LEGACY_SCOPE_RULES_V1')
    report = dict(schema_version=1, report_type='AMEX_COMPANY_RECONCILIATION_REPORT',
                  execution_id=execution_id, generated_at=now or datetime.now(timezone.utc).isoformat(timespec='seconds').replace('+00:00', 'Z'),
                  period=_period(statement['records']), currency=AMEX_CURRENCY,
                  statement_audit=statement['audit'], appfolio_audit=appfolio['audit'],
                  company_groups=groups, ras_reconciliation_control=ras_control,
                  appfolio_scope_contract=dict(version=APPFOLIO_SCOPE_VERSION,
                                                include=['RAS_OR_REITER_SOURCE_RULE','ARMANDO_RAS_SCOPE_RULE','RICHARD_RAS_SCOPE_RULE'],
                                                exclude=['RICHARD_HAPPY_TRAILERS_EXCLUSION','HTR_RR_OUT_OF_SCOPE'],
                                                unresolved='REVIEW_REQUIRED_SCOPE'),
                  appfolio_match_contract=dict(vendor_comparison='normalized_exact', amount_comparison='exact_cents',
                                               date_policy=DATE_POLICY, date_window_days=WINDOW_DAYS,
                                               date_role='recorded_evidence_not_eligibility_filter'),
                  snapshot_coverage_evidence_reference=coverage_evidence_reference,
                  match_status_totals=dict(Counter(row['appfolio_match_status'] for row in rows)),
                  detail_rows=rows,
                  controls=dict(
                      accepted_transaction_total_cents=accepted,
                      company_group_total_cents=company_total,
                      company_totals_reconciled=accepted == company_total,
                      source_amount_control=statement['audit']['totals_reconciled'],
                      non_transaction_rows=statement['audit']['annotation_rows'],
                      rejected_transaction_rows=statement['audit']['rejected_rows'],
                      unassigned_transaction_count=len(group_rows.get(UNASSIGNED, [])),
                      unassigned_amount_cents=group_amounts.get(UNASSIGNED, 0),
                      detail_transaction_ids_resolved=(transaction_ids_by_provenance is not None and
                                                       all(row['transaction_id'] is not None for row in rows)),
                      applied_accounting_rule_versions=sorted({(rule['rule_id'], rule['rule_version'])
                                                               for row in rows for rule in row['applied_rule_versions']}),
                      financial_gate_invoked=False, export_invoked=False, appfolio_called=False),
                  notes=['A reconciled monetary total does not approve a company assignment.',
                         'UNASSIGNED rows remain unassigned until an approved Accounting Rentify rule or decision supplies evidence.'])
    report['report_sha256'] = _digest(report)
    return report


def create(statement_path, appfolio_path, output, *, execution_id=None, transaction_ids_by_provenance=None,
           assignment_evaluations_by_provenance=None, coverage_evidence_reference=None, now=None):
    report = build(statement_path, appfolio_path, execution_id=execution_id,
                   transaction_ids_by_provenance=transaction_ids_by_provenance,
                   assignment_evaluations_by_provenance=assignment_evaluations_by_provenance,
                   coverage_evidence_reference=coverage_evidence_reference, now=now)
    _write_once(output, report)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--statement', type=Path, required=True)
    parser.add_argument('--appfolio', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    report = create(args.statement, args.appfolio, args.output)
    print(json.dumps(dict(output=str(args.output), execution_id=report['execution_id'], period=report['period'],
                          company_groups=report['company_groups'], controls=report['controls'],
                          report_sha256=report['report_sha256']), ensure_ascii=False))


if __name__ == '__main__':
    main()
