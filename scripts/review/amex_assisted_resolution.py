"""Compile auditable, human-assisted resolutions for AMEX no-match rows.

This is deliberately a read-only evidence artifact.  Property is retained as a
search aid, never as a restriction on historical invoices: every reviewer must
attest that invoices and distributions assigned to *other* properties were in
scope.  A ``MISSING_CONFIRMED`` conclusion is evidence of reviewed absence,
not authorization to create or bulk-import anything.
"""
import argparse
import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path


REPORT_TYPE = 'AMEX_ASSISTED_RESOLUTION_REPORT'
SCHEMA_VERSION = 1
OUTCOMES = {'MATCHED_EXISTING', 'MISSING_CONFIRMED', 'REVIEW_REQUIRED'}


def _canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':'))


def _digest(value):
    return hashlib.sha256(_canonical(value).encode('utf-8')).hexdigest()


def _read(path):
    with Path(path).open(encoding='utf-8') as stream:
        return json.load(stream)


def _required(mapping, keys, label):
    if not isinstance(mapping, dict) or set(mapping) != set(keys):
        raise ValueError(f'{label} must contain exactly: {", ".join(keys)}')


def _coverage(value, snapshot_sha256):
    keys = ('snapshot_sha256', 'account', 'included_statuses', 'filters',
            'extraction_reference', 'attested_by')
    _required(value, keys, 'coverage')
    if value['snapshot_sha256'] != snapshot_sha256:
        raise ValueError('Coverage evidence does not attest to the reviewed snapshot')
    if not isinstance(value['account'], str) or not value['account'].strip():
        raise ValueError('Coverage account is required')
    if not isinstance(value['included_statuses'], list) or not value['included_statuses']:
        raise ValueError('Coverage must identify included statuses')
    if not isinstance(value['filters'], dict) or not value['filters']:
        raise ValueError('Coverage filters are required')
    if not all(isinstance(value[k], str) and value[k].strip() for k in ('extraction_reference', 'attested_by')):
        raise ValueError('Coverage extraction reference and attester are required')
    return value


def _review(row, decision):
    keys = ('stable_transaction_id', 'outcome', 'reviewer', 'review_reference',
            'invoice_links', 'search_scope', 'absence_review', 'owner', 'next_action', 'notes')
    _required(decision, keys, 'review decision')
    if decision['stable_transaction_id'] != row['stable_transaction_id']:
        raise ValueError('Review decision belongs to a different transaction')
    if decision['outcome'] not in OUTCOMES:
        raise ValueError('Unsupported assisted-resolution outcome')
    if not all(isinstance(decision[k], str) and decision[k].strip()
               for k in ('reviewer', 'review_reference', 'owner', 'next_action')):
        raise ValueError('Reviewer, reference, owner, and next action are required')
    if not isinstance(decision['invoice_links'], list):
        raise ValueError('invoice_links must be a list')
    scope = decision['search_scope']
    _required(scope, ('vendor', 'historical_invoices_all_properties',
                      'historical_distributions_all_properties', 'property_used_as_hint_only'), 'search_scope')
    if not isinstance(scope['vendor'], str) or not scope['vendor'].strip():
        raise ValueError('Search scope requires a vendor')
    if not all(scope[key] is True for key in ('historical_invoices_all_properties',
                                               'historical_distributions_all_properties',
                                               'property_used_as_hint_only')):
        raise ValueError('Property cannot exclude historical invoices or distributions from the review')
    if not isinstance(decision['absence_review'], bool) or not isinstance(decision['notes'], str):
        raise ValueError('Invalid absence review or notes')
    if decision['outcome'] == 'MATCHED_EXISTING' and not decision['invoice_links']:
        raise ValueError('MATCHED_EXISTING requires a linked invoice or distribution')
    if decision['outcome'] == 'MISSING_CONFIRMED':
        if not decision['absence_review']:
            raise ValueError('MISSING_CONFIRMED requires an explicit absence review')
        if decision['invoice_links']:
            raise ValueError('MISSING_CONFIRMED cannot also link an existing invoice')
    if decision['outcome'] == 'REVIEW_REQUIRED' and not decision['next_action'].strip():
        raise ValueError('REVIEW_REQUIRED requires a next action')
    return dict(transaction=row['transaction'], property_resolution=row['property_resolution'],
                decision=decision,
                reprocessing=dict(eligible=True, decision_reference=decision['review_reference'],
                                  instruction='Apply this human decision on reprocessing; do not re-run an exception algorithm.'),
                bulk_eligibility='NOT_EVALUATED_SEPARATELY')


def build(diagnosis_path, coverage, decisions, *, now=None):
    diagnosis = _read(diagnosis_path) if not isinstance(diagnosis_path, dict) else diagnosis_path
    if diagnosis.get('report_type') != 'AMEX_NO_MATCH_SEARCH_DIAGNOSIS_REPORT':
        raise ValueError('Assisted resolution requires a no-match diagnosis report')
    expected = {row['stable_transaction_id']: row for row in diagnosis.get('rows', [])}
    by_id = {item.get('stable_transaction_id'): item for item in decisions}
    if len(by_id) != len(decisions) or set(by_id) != set(expected):
        raise ValueError('Exactly one decision is required for every diagnosed no-match row')
    snapshot_sha256 = next(iter(expected.values()))['evidence']['snapshot_sha256'] if expected else diagnosis['source_reports']['candidate_report_sha256']
    coverage = _coverage(coverage, snapshot_sha256)
    rows = [_review(expected[key], by_id[key]) for key in sorted(expected)]
    result = dict(schema_version=SCHEMA_VERSION, report_type=REPORT_TYPE,
                  generated_at=now or datetime.now(timezone.utc).isoformat(timespec='seconds').replace('+00:00', 'Z'),
                  source_diagnosis_sha256=diagnosis['report_sha256'], snapshot_coverage=coverage,
                  property_search_policy='Property is a search aid only; invoices and distributions at all properties are reviewed.',
                  rows=rows,
                  totals={outcome: sum(row['decision']['outcome'] == outcome for row in rows) for outcome in sorted(OUTCOMES)},
                  controls=dict(read_only=True, accounting_mutated=False, bulk_generated=False,
                                missing_requires_separate_completeness_and_approval=True,
                                human_decisions_reusable_on_reprocessing=True))
    result['report_sha256'] = _digest(result)
    return result


def create(diagnosis_path, coverage_path, decisions_path, output, *, now=None):
    report = build(diagnosis_path, _read(coverage_path), _read(decisions_path), now=now)
    output = Path(output)
    if output.exists():
        raise FileExistsError('Refusing to overwrite assisted-resolution evidence')
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(report, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--diagnosis', type=Path, required=True)
    parser.add_argument('--coverage', type=Path, required=True)
    parser.add_argument('--decisions', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    report = create(args.diagnosis, args.coverage, args.decisions, args.output)
    print(json.dumps(dict(output=str(args.output), totals=report['totals'], report_sha256=report['report_sha256']), ensure_ascii=False))


if __name__ == '__main__':
    main()
