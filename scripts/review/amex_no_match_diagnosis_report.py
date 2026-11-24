"""Produce a read-only, vendor-batched diagnostic for unresolved AMEX rows.

The report deliberately preserves ``NOT_MISSING_CONFIRMED``.  It records which
existing searches can be evidenced from the candidate matrix and which further
searches are appropriate; it does not fabricate historical invoice groups or
turn an empty candidate list into an absence conclusion.
"""
import argparse
import hashlib
import json
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path

from scripts.review.g4_appfolio_match_report import _vendor_key


REPORT_TYPE = 'AMEX_NO_MATCH_SEARCH_DIAGNOSIS_REPORT'
SCHEMA_VERSION = 1


def _canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':'))


def _digest(value):
    return hashlib.sha256(_canonical(value).encode('utf-8')).hexdigest()


def _read(path):
    with Path(path).open(encoding='utf-8') as stream:
        return json.load(stream)


def _write_once(path, value):
    path = Path(path)
    if path.exists():
        raise FileExistsError('Refusing to overwrite no-match diagnosis evidence')
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('x', encoding='utf-8', newline='\n') as stream:
        json.dump(value, stream, ensure_ascii=False, indent=2)
        stream.write('\n')


def _special_case(vendor_key):
    if vendor_key.startswith('WCI*6440-MIAMI') or vendor_key.startswith('WASTE CONNECTIONS'):
        return 'WASTE_ACCOUNT_AND_AVAILABLE_INVOICE_REVIEW'
    if vendor_key.startswith('AFFORDABLEHOUSING'):
        return 'AFFORDABLEHOUSING_RECURRING_INVOICE_REVIEW'
    return None


def _searches(row, resolution, special_case):
    attempted = [
        'SNAPSHOT_AMEX_ACCOUNT_PAID_AND_PENDING_INCLUDED',
        'NORMALIZED_VENDOR_AND_EXACT_SIGNED_AMOUNT',
        'REFERENCED_INVOICE_SEARCH',
        'APPFOLIO_UNREFERENCED_DISTRIBUTION_EXACT_SUBSET_SEARCH',
    ]
    next_searches = ['INDIVIDUAL_INVOICE_REVIEW']
    # A missing/ambiguous destination is never silently used to form a group.
    if resolution['resolution_status'] == 'RESOLVED':
        next_searches.append('APPROVED_VENDOR_PROPERTY_WORK_MONTH_GROUP_RECONSTRUCTION')
    else:
        next_searches.append('PROPERTY_OR_UNIT_EVIDENCE_REQUIRED_BEFORE_PROPERTY_GROUP_SEARCH')
    if special_case:
        next_searches.append(special_case)
    return attempted, next_searches


def _action(resolution, special_case):
    if resolution['resolution_status'] != 'RESOLVED':
        return 'HOLDER_EVIDENCE_REQUEST', 'Property/unit evidence required; do not infer a destination.'
    if special_case:
        return 'ANALYST_SNAPSHOT_REVIEW', 'Review the available account and recurring-vendor invoice evidence first.'
    return 'ANALYST_GROUPED_SEARCH', 'Search only approved vendor/property assignments within the documented work month.'


def build(candidate_report_path, confirmation_report_path, resolution_report_path, *, now=None):
    """Build diagnosis data from immutable reports, without reading or changing AppFolio."""
    candidate = _read(candidate_report_path)
    confirmation = _read(confirmation_report_path)
    resolution = _read(resolution_report_path)
    if candidate.get('report_type') != 'AMEX_COMPANY_RECONCILIATION_REPORT':
        raise ValueError('Candidate report type is invalid')
    if confirmation.get('report_type') != 'AMEX_MATCH_CONFIRMATION_REPORT':
        raise ValueError('Confirmation report type is invalid')
    if resolution.get('report_type') != 'RAS_PROPERTY_DESTINATION_RESOLUTION_REPORT':
        raise ValueError('Resolution report type is invalid')
    if confirmation.get('source_match_report_sha256') != candidate.get('report_sha256'):
        raise ValueError('Confirmation report does not attest to candidate report')

    by_hash = {item['provenance_hash']: item for item in resolution['detail_rows']}
    confirmed = {item['provenance_hash'] for item in confirmation['candidate_confirmations']}
    reserved_lines = sorted({
        (candidate_item['source_file_hash'], source_line)
        for item in confirmation['candidate_confirmations']
        for candidate_item in [item['candidate']]
        for source_line in candidate_item['source_lines']
    })
    no_matches = [item for item in candidate['detail_rows']
                  if item['appfolio_scope'] == 'IN_SCOPE_APPFOLIO'
                  and item['appfolio_match_status'] == 'NO_MATCH']
    confirmation_hashes = {item['provenance_hash'] for item in confirmation['no_match_not_missing_confirmed']}
    if {item['provenance_hash'] for item in no_matches} != confirmation_hashes:
        raise ValueError('No-match population differs from confirmation report')

    rows = []
    for item in no_matches:
        provenance_hash = item['provenance_hash']
        property_resolution = by_hash.get(provenance_hash)
        if property_resolution is None:
            raise ValueError('No-match row has no property resolution evidence')
        vendor_key = _vendor_key(item['merchant'])
        special_case = _special_case(vendor_key)
        attempted, next_searches = _searches(item, property_resolution, special_case)
        owner, action = _action(property_resolution, special_case)
        rows.append(dict(
            stable_transaction_id=item['stable_transaction_id'], provenance_hash=provenance_hash,
            source_row=item['source_row'], transaction=dict(date=item['original_date'], merchant=item['merchant'],
            normalized_vendor=vendor_key, amount_cents=item['amount_cents'], currency=item['currency'],
            cardholder=item['cardholder']),
            property_resolution=dict(status=property_resolution['resolution_status'],
                                     destinations=property_resolution['destinations'],
                                     pending_reason=property_resolution['review_reason']),
            searches_attempted=attempted, searches_remaining=next_searches,
            evidence=dict(candidate_report_sha256=candidate['report_sha256'],
                          confirmation_report_sha256=confirmation['report_sha256'],
                          snapshot_sha256=candidate['appfolio_audit']['file_hash'],
                          snapshot_population='AMEX account; paid and pending; coverage attestation required'),
            result='NOT_MISSING_CONFIRMED',
            no_match_reason='NO_EXACT_CANDIDATE_IN_CURRENT_SNAPSHOT_SEARCH; COVERAGE_AND_COMPLETED_WORK_MONTH_SEARCH_REQUIRED',
            information_missing=(property_resolution['review_reason'] if property_resolution['resolution_status'] != 'RESOLVED'
                                 else 'NONE_AT_PROPERTY_RESOLUTION_STAGE'),
            responsible=owner, next_action=action, special_case=special_case))

    vendor_batches = []
    grouped = defaultdict(list)
    for row in rows:
        grouped[row['transaction']['normalized_vendor']].append(row)
    for vendor, items in sorted(grouped.items()):
        vendor_batches.append(dict(normalized_vendor=vendor, transaction_count=len(items),
                                   amount_cents=sum(item['transaction']['amount_cents'] for item in items),
                                   source_rows=sorted(item['source_row'] for item in items),
                                   special_case=next((item['special_case'] for item in items if item['special_case']), None),
                                   resolved_property_count=sum(item['property_resolution']['status'] == 'RESOLVED' for item in items),
                                   pending_property_count=sum(item['property_resolution']['status'] != 'RESOLVED' for item in items)))
    report = dict(schema_version=SCHEMA_VERSION, report_type=REPORT_TYPE,
                  generated_at=now or datetime.now(timezone.utc).isoformat(timespec='seconds').replace('+00:00', 'Z'),
                  source_reports=dict(candidate_report_sha256=candidate['report_sha256'],
                                      confirmation_report_sha256=confirmation['report_sha256'],
                                      resolution_report_sha256=resolution['report_sha256']),
                  coverage_status='ATTESTED_IN_SOURCE_EVIDENCE_NOT_INDEPENDENTLY_REPROVEN_BY_THIS_REPORT',
                  grouping_policy='vendor + approved property destination + documented work month; no arbitrary amount combinations',
                  reserved_confirmed_source_lines=dict(confirmed_transaction_count=len(confirmed),
                                                       source_line_count=len(reserved_lines), lines=reserved_lines),
                  totals=dict(transaction_count=len(rows), amount_cents=sum(row['transaction']['amount_cents'] for row in rows),
                              by_property_resolution=dict(Counter(row['property_resolution']['status'] for row in rows))),
                  vendor_batches=vendor_batches, rows=rows,
                  controls=dict(appfolio_called=False, financial_state_mutated=False, classifications_changed=False,
                                missing_confirmed_count=0, bulk_generated=False, email_dispatched=False,
                                confirmed_lines_reserved=True))
    report['report_sha256'] = _digest(report)
    return report


def create(candidate_report_path, confirmation_report_path, resolution_report_path, output, *, now=None):
    report = build(candidate_report_path, confirmation_report_path, resolution_report_path, now=now)
    _write_once(output, report)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--candidate-report', type=Path, required=True)
    parser.add_argument('--confirmation-report', type=Path, required=True)
    parser.add_argument('--resolution-report', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    report = create(args.candidate_report, args.confirmation_report, args.resolution_report, args.output)
    print(json.dumps(dict(output=str(args.output), totals=report['totals'], report_sha256=report['report_sha256']), ensure_ascii=False))


if __name__ == '__main__':
    main()
