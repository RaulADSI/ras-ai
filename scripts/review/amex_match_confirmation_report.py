"""Independently confirm AppFolio candidates from a read-only AMEX match report.

This module deliberately does not decide that a no-match transaction is missing,
does not alter a ledger, and does not generate a CSV, email, batch, gate, or
AppFolio request.  It only turns sufficiently evidenced *candidates* into a
``MATCHED_EXISTING`` conclusion.
"""
import argparse
import hashlib
import json
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path

from scripts.reconciliation.appfolio_adapter import read_appfolio_ledger
from scripts.review.g4_appfolio_match_report import _vendor_key


AMEX_ACCOUNT = 'AMEX'
REPORT_TYPE = 'AMEX_COMPANY_RECONCILIATION_REPORT'
SCHEMA_VERSION = 1


def _canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':'))


def _digest(value):
    return hashlib.sha256(_canonical(value).encode('utf-8')).hexdigest()


def _write_once(path, value):
    path = Path(path)
    if path.exists():
        raise FileExistsError('Refusing to overwrite AMEX match confirmation evidence')
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('x', encoding='utf-8', newline='\n') as stream:
        stream.write(json.dumps(value, ensure_ascii=False, indent=2) + '\n')


def _normal_account(value):
    return ' '.join(str(value or '').upper().split())


def _sign(value):
    if value > 0:
        return 'POSITIVE'
    if value < 0:
        return 'NEGATIVE'
    return 'ZERO'


def _require_report_contract(report, appfolio):
    if report.get('report_type') != REPORT_TYPE:
        raise ValueError('Confirmation requires an AMEX company reconciliation report')
    report_without_hash = {key: value for key, value in report.items() if key != 'report_sha256'}
    if not report.get('report_sha256') or _digest(report_without_hash) != report['report_sha256']:
        raise ValueError('Match report integrity hash is invalid')
    if report.get('appfolio_match_contract', {}).get('date_role') != 'recorded_evidence_not_eligibility_filter':
        raise ValueError('Match report does not declare the date-evidence-only contract')
    expected_hash = report.get('appfolio_audit', {}).get('file_hash')
    actual_hash = appfolio['audit']['file_hash']
    if not expected_hash or expected_hash != actual_hash:
        raise ValueError('AppFolio source hash does not match the candidate report')
    if appfolio['invalid_rows']:
        raise ValueError('AppFolio source has invalid rows')


def _candidate_claims(rows):
    """Return all claims, including alternatives in ambiguous rows.

    A candidate cannot be confirmed if an alternative elsewhere uses the same
    invoice or source-line evidence.  Treating all alternatives as claims is
    deliberately conservative and is what makes exclusivity global.
    """
    invoices = defaultdict(set)
    lines = defaultdict(set)
    for row in rows:
        row_key = row['stable_transaction_id']
        for candidate in row.get('appfolio_candidates', []):
            invoices[candidate.get('invoice_id')].add(row_key)
            source_hash = candidate.get('source_file_hash')
            for line in candidate.get('source_lines', []):
                lines[(source_hash, line)].add(row_key)
    return invoices, lines


def confirm_group_candidate(candidate, members, appfolio, *, evidence=None, competing_claims=(), reservations=()):
    """Evaluate one group using explicit accounting evidence and global claims.

    The caller is responsible for supplying the complete set of alternative
    claims and for authenticating the accounting evidence. No reservation or
    other state is written by this function.
    """
    ids = sorted(item['stable_transaction_id'] for item in members)
    invoice = candidate['invoice']
    invoice_id, source_hash = invoice.get('invoice_id'), invoice.get('source_file_hash')
    source_lines = set(invoice.get('source_lines', []))
    source_ok, _, _ = _source_candidate(invoice,
        {item['invoice_id']: item for item in appfolio['invoices']},
        {item['pool_id']: item for item in appfolio['unreferenced_distribution_pools']})
    evidence = evidence or {}
    evidence_ok = (evidence.get('approved') is True and evidence.get('kind') in ('INVOICE_DETAIL', 'ACCOUNTING_REVIEW')
                   and bool(str(evidence.get('reference') or '').strip())
                   and bool(str(evidence.get('reviewer') or '').strip())
                   and evidence.get('invoice_id') == invoice_id
                   and evidence.get('snapshot_sha256') == source_hash
                   and sorted(evidence.get('member_ids', [])) == ids)
    conflicts = []
    for claim in list(competing_claims) + list(reservations):
        shared_lines = sorted(source_lines.intersection(claim.get('source_lines', []))) if claim.get('source_file_hash') == source_hash else []
        shared_members = sorted(set(ids).intersection(claim.get('member_ids', [])))
        if claim.get('invoice_id') == invoice_id or shared_lines or shared_members:
            conflicts.append(dict(claim_id=claim.get('claim_id'), invoice_conflict=claim.get('invoice_id') == invoice_id,
                                  source_lines=shared_lines, member_ids=shared_members))
    checks = dict(
        multiple_distinct_members=len(ids) >= 2 and len(ids) == len(set(ids)),
        candidate_members_match=sorted(candidate.get('member_ids', [])) == ids,
        exact_group_amount=all(type(item.get('amount_cents')) is int for item in members)
                           and sum(item['amount_cents'] for item in members) == invoice.get('amount_cents'),
        account=_normal_account(invoice.get('bank_account')) == AMEX_ACCOUNT,
        currency=all(item.get('currency') == invoice.get('currency') for item in members),
        vendor=all(_vendor_key(item.get('merchant')) == _vendor_key(invoice.get('vendor_name')) for item in members),
        source=source_ok and source_hash == appfolio['audit']['file_hash'],
        invoice_membership_evidence=evidence_ok,
        global_exclusivity=not conflicts,
    )
    return dict(status='MATCHED_EXISTING' if all(checks.values()) else 'REVIEW_REQUIRED',
                checks=checks, conflicts=conflicts, member_ids=ids, invoice_id=invoice_id,
                source_lines=sorted(source_lines), reservation_created=False)


def _source_candidate(candidate, invoice_by_id, pool_by_id):
    """Verify that a reported candidate faithfully describes AppFolio evidence."""
    identity_type = candidate.get('identity_type')
    if identity_type == 'unreferenced_distribution_subset':
        pool = pool_by_id.get(candidate.get('distribution_pool_id'))
        claimed_lines = tuple(sorted(candidate.get('source_lines', [])))
        if not pool or len(claimed_lines) < 2:
            return False, None, 'DISTRIBUTION_SOURCE_NOT_FOUND'
        selected = [item for item in pool['line_items'] if item['line'] in set(claimed_lines)]
        if tuple(sorted(item['line'] for item in selected)) != claimed_lines:
            return False, None, 'DISTRIBUTION_LINES_NOT_FOUND'
        expected_id = 'appfolio_distribution_' + _digest(dict(pool_id=pool['pool_id'], source_lines=list(claimed_lines)))
        expected = dict(
            invoice_id=expected_id,
            amount_cents=sum(item['amount_cents'] for item in selected),
            paid_cents=sum(item['paid_cents'] for item in selected),
            unpaid_cents=sum(item['unpaid_cents'] for item in selected),
            currency=pool['currency'],
            bank_account=pool['bank_account'],
            vendor_name=pool['vendor_name'],
            source_file_hash=pool['source_file_hash'],
            source_lines=list(claimed_lines),
            bill_date=pool['bill_date'],
        )
        fields = ('invoice_id', 'amount_cents', 'paid_cents', 'unpaid_cents', 'currency', 'bank_account',
                  'vendor_name', 'source_file_hash', 'source_lines', 'bill_date')
        return all(candidate.get(field) == expected[field] for field in fields), expected, 'DISTRIBUTION_EVIDENCE_MISMATCH'

    source = invoice_by_id.get(candidate.get('invoice_id'))
    if not source:
        return False, None, 'INVOICE_SOURCE_NOT_FOUND'
    fields = ('invoice_id', 'amount_cents', 'paid_cents', 'unpaid_cents', 'currency', 'bank_account',
              'vendor_name', 'source_file_hash', 'source_lines', 'bill_date', 'identity_type')
    return all(candidate.get(field) == source.get(field) for field in fields), source, 'INVOICE_EVIDENCE_MISMATCH'


def _confirmation(row, candidate, *, invoice_by_id, pool_by_id, invoice_claims, line_claims, appfolio_hash):
    source_ok, source, source_reason = _source_candidate(candidate, invoice_by_id, pool_by_id)
    row_amount = row['amount_cents']
    candidate_amount = candidate.get('amount_cents')
    invoice_owners = invoice_claims.get(candidate.get('invoice_id'), set())
    line_owners = set()
    for line in candidate.get('source_lines', []):
        line_owners.update(line_claims.get((candidate.get('source_file_hash'), line), set()))
    account_valid = _normal_account(candidate.get('bank_account')) == AMEX_ACCOUNT
    currency_valid = candidate.get('currency') == row.get('currency')
    vendor_valid = _vendor_key(candidate.get('vendor_name')) == _vendor_key(row.get('merchant'))
    exact_amount_valid = candidate_amount == row_amount and candidate.get('amount_difference_cents') == 0
    sign_valid = candidate_amount is not None and _sign(candidate_amount) == _sign(row_amount)
    source_hash_valid = candidate.get('source_file_hash') == appfolio_hash
    globally_exclusive = invoice_owners == {row['stable_transaction_id']} and line_owners == {row['stable_transaction_id']}
    checks = dict(
        amex_account=dict(expected='Amex', actual=candidate.get('bank_account'), valid=account_valid),
        currency=dict(expected=row.get('currency'), actual=candidate.get('currency'), valid=currency_valid),
        vendor=dict(expected_merchant=row.get('merchant'), actual_vendor=candidate.get('vendor_name'),
                    comparison='approved_normalized_exact', valid=vendor_valid),
        amount=dict(expected_cents=row_amount, actual_cents=candidate_amount,
                    difference_cents=(None if candidate_amount is None else candidate_amount - row_amount),
                    valid=exact_amount_valid),
        sign=dict(expected=_sign(row_amount), actual=(None if candidate_amount is None else _sign(candidate_amount)),
                  valid=sign_valid),
        invoice_or_distribution=dict(identity_type=candidate.get('identity_type'), valid=source_ok,
                                     source_reason=None if source_ok else source_reason),
        source_hash=dict(expected=appfolio_hash, actual=candidate.get('source_file_hash'), valid=source_hash_valid),
        global_exclusivity=dict(invoice_owners=sorted(invoice_owners), source_line_owners=sorted(line_owners),
                                valid=globally_exclusive),
        # A date distance is evidence for the reviewer, not a condition that can
        # silently discard an otherwise confirmed invoice/distribution.
        date_evidence=dict(original_date=row.get('original_date'), matching_date=candidate.get('matching_date'),
                           matching_date_basis=candidate.get('matching_date_basis'), bill_date=candidate.get('bill_date'),
                           paid_or_effective_date=candidate.get('date'), date_basis=candidate.get('date_basis'),
                           days_difference=candidate.get('days_difference'),
                           # A non-zero date difference is retained as useful
                           # evidence, but is not an unresolved review state:
                           # all confirmation checks are evaluated independently.
                           informational_difference=bool(candidate.get('days_difference_requires_review')),
                           review_required_to_confirm=False,
                           affects_eligibility=False),
    )
    valid = all(checks[name]['valid'] for name in (
        'amex_account', 'currency', 'vendor', 'amount', 'sign', 'invoice_or_distribution', 'source_hash',
        'global_exclusivity'))
    reason_codes = [name.upper() + '_FAILED' for name in (
        'amex_account', 'currency', 'vendor', 'amount', 'sign', 'invoice_or_distribution', 'source_hash',
        'global_exclusivity')
        if not checks[name]['valid']]
    return dict(
        stable_transaction_id=row['stable_transaction_id'], provenance_hash=row['provenance_hash'],
        source_row=row['source_row'], original_date=row['original_date'], merchant=row['merchant'],
        cardholder=row['cardholder'], amount_cents=row_amount, currency=row['currency'],
        candidate_found=True, candidate=candidate, checks=checks,
        confirmation_status='MATCHED_EXISTING' if valid else 'CANDIDATE_REVIEW_REQUIRED',
        reason_codes=reason_codes,
    )


def _ambiguous_reason(row):
    if row.get('distribution_source_line_conflict'):
        return 'DISTRIBUTION_SOURCE_LINE_CONFLICT'
    if len(row.get('appfolio_candidates', [])) > 1:
        return 'MULTIPLE_APPFOLIO_CANDIDATES'
    return 'APPFOLIO_CANDIDATE_AMBIGUITY'


def build(match_report, appfolio, *, now=None):
    """Produce confirmation evidence from already-captured, read-only inputs."""
    _require_report_contract(match_report, appfolio)
    rows = [row for row in match_report.get('detail_rows', []) if row.get('appfolio_scope') == 'IN_SCOPE_APPFOLIO']
    statuses = {'MATCHED_CANDIDATE', 'AMBIGUOUS', 'NO_MATCH'}
    if any(row.get('appfolio_match_status') not in statuses for row in rows):
        raise ValueError('In-scope row has an unsupported match status')
    if any(not row.get('stable_transaction_id') for row in rows):
        raise ValueError('Every in-scope row requires a stable transaction identity')
    invoice_by_id = {item['invoice_id']: item for item in appfolio['invoices']}
    pool_by_id = {item['pool_id']: item for item in appfolio['unreferenced_distribution_pools']}
    invoice_claims, line_claims = _candidate_claims(rows)
    candidates = [row for row in rows if row['appfolio_match_status'] == 'MATCHED_CANDIDATE']
    if any(len(row.get('appfolio_candidates', [])) != 1 for row in candidates):
        raise ValueError('MATCHED_CANDIDATE requires exactly one candidate')
    confirmations = [
        _confirmation(row, row['appfolio_candidates'][0], invoice_by_id=invoice_by_id, pool_by_id=pool_by_id,
                      invoice_claims=invoice_claims, line_claims=line_claims,
                      appfolio_hash=appfolio['audit']['file_hash'])
        for row in candidates
    ]
    technical_totals = {}
    for status in ('MATCHED_CANDIDATE', 'AMBIGUOUS', 'NO_MATCH'):
        subset = [row for row in rows if row['appfolio_match_status'] == status]
        technical_totals[status] = dict(transaction_count=len(subset), amount_cents=sum(row['amount_cents'] for row in subset))
    ambiguous = [dict(stable_transaction_id=row['stable_transaction_id'], provenance_hash=row['provenance_hash'],
                      source_row=row['source_row'], amount_cents=row['amount_cents'], currency=row['currency'],
                      candidate_count=len(row.get('appfolio_candidates', [])), disposition='REVIEW_REQUIRED',
                      reason=_ambiguous_reason(row), candidates=row['appfolio_candidates'])
                 for row in rows if row['appfolio_match_status'] == 'AMBIGUOUS']
    no_match = [dict(stable_transaction_id=row['stable_transaction_id'], provenance_hash=row['provenance_hash'],
                     source_row=row['source_row'], amount_cents=row['amount_cents'], currency=row['currency'],
                     candidate_found=False, disposition='NOT_MISSING_CONFIRMED',
                     reason='SNAPSHOT_COVERAGE_AND_INDIVIDUAL_GROUPED_SEARCH_REMAIN_REQUIRED')
                for row in rows if row['appfolio_match_status'] == 'NO_MATCH']
    report = dict(
        schema_version=SCHEMA_VERSION,
        report_type='AMEX_MATCH_CONFIRMATION_REPORT',
        generated_at=now or datetime.now(timezone.utc).isoformat(timespec='seconds').replace('+00:00', 'Z'),
        source_match_report_sha256=match_report.get('report_sha256'),
        appfolio_snapshot_sha256=appfolio['audit']['file_hash'],
        scope='IN_SCOPE_APPFOLIO_ONLY',
        contract=dict(
            candidate_is_not_confirmation=True,
            confirmation_requires=['Amex account', 'currency', 'approved normalized-exact vendor', 'exact signed amount', 'invoice/distribution coherence',
                                   'AppFolio source hash', 'global invoice and source-line exclusivity'],
            date_role='evidence_only_not_eligibility_filter',
            no_match_disposition='NOT_MISSING_CONFIRMED',
            external_effects='none',
        ),
        technical_outcome_totals=technical_totals,
        technical_outcome_total_cents=sum(item['amount_cents'] for item in technical_totals.values()),
        candidate_confirmations=confirmations,
        confirmation_totals=dict(Counter(item['confirmation_status'] for item in confirmations)),
        ambiguous_review_required=ambiguous,
        no_match_not_missing_confirmed=no_match,
        controls=dict(financial_gate_invoked=False, export_invoked=False, csv_created=False,
                      dispatch_invoked=False, appfolio_called=False, ledger_modified=False),
    )
    report['report_sha256'] = _digest(report)
    return report


def create(match_report_path, appfolio_path, output, *, now=None):
    match_report = json.loads(Path(match_report_path).read_text(encoding='utf-8'))
    appfolio = read_appfolio_ledger(appfolio_path)
    report = build(match_report, appfolio, now=now)
    _write_once(output, report)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--matching-report', type=Path, required=True)
    parser.add_argument('--appfolio', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    report = create(args.matching_report, args.appfolio, args.output)
    print(json.dumps(dict(output=str(args.output), report_sha256=report['report_sha256'],
                          technical_outcome_totals=report['technical_outcome_totals'],
                          confirmation_totals=report['confirmation_totals']), ensure_ascii=False))


if __name__ == '__main__':
    main()
