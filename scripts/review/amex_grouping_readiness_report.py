"""Read-only readiness report; never infers approved work-month populations."""
import argparse
import hashlib
import json
from pathlib import Path

from scripts.reconciliation.appfolio_adapter import read_appfolio_ledger
from scripts.review.amex_match_confirmation_report import build as confirm
from scripts.review.g4_company_reconciliation_report import build as match


def _read(path):
    return json.loads(Path(path).read_text(encoding='utf-8'))


def _hash(report):
    data = json.dumps(report, ensure_ascii=False, sort_keys=True, separators=(',', ':')).encode('utf-8')
    return hashlib.sha256(data).hexdigest()


def _verify(report):
    return report.get('report_sha256') == _hash({k: v for k, v in report.items() if k != 'report_sha256'})


def _rows(match_rows, resolutions):
    by_hash = {r['provenance_hash']: r for r in resolutions}
    result = []
    for row in match_rows:
        resolution = by_hash.get(row['provenance_hash'])
        if row['appfolio_scope'] != 'IN_SCOPE_APPFOLIO' or row['appfolio_match_status'] != 'NO_MATCH':
            continue
        if not resolution or resolution['resolution_status'] != 'RESOLVED':
            continue
        result.append(dict(source_row=row['source_row'], stable_transaction_id=row['stable_transaction_id'],
                           merchant=row['merchant'], amount_cents=row['amount_cents'],
                           destinations=resolution['destinations'],
                           individual_candidates=row['appfolio_candidates'],
                           individual_result='NOT_MISSING_CONFIRMED',
                           grouped_search='NOT_EXECUTED', group_members=[], group_amount_cents=None,
                           candidate_invoices=[], conflicts=[], confirmation_result='NOT_SUBMITTED',
                           pending=['APPROVED_WORK_MONTH_AND_POPULATION_MEMBERSHIP',
                                    'GROUP_IDENTITY_EVIDENCE_AND_GROUP_CONFIRMATION_INTEGRATION']))
    return sorted(result, key=lambda r: r['stable_transaction_id'])


def build(statement, appfolio_path, prior_confirmation_path, resolution_path):
    prior, resolution = _read(prior_confirmation_path), _read(resolution_path)
    if not _verify(prior) or not _verify(resolution):
        raise ValueError('Prior evidence hash is invalid')
    snapshot = read_appfolio_ledger(appfolio_path)
    report = match(statement, appfolio_path, now='diagnostic')
    if report['statement_audit']['file_hash'] != resolution['statement_audit']['file_hash']:
        raise ValueError('Property report does not apply to statement')
    if snapshot['audit']['file_hash'] != prior['appfolio_snapshot_sha256']:
        raise ValueError('Snapshot differs from prior confirmation')
    confirmation = confirm(report, snapshot, now='diagnostic')
    old = {x['stable_transaction_id']: x['candidate'] for x in prior['candidate_confirmations'] if x['confirmation_status'] == 'MATCHED_EXISTING'}
    new = {x['stable_transaction_id']: x['candidate'] for x in confirmation['candidate_confirmations'] if x['confirmation_status'] == 'MATCHED_EXISTING'}
    if old != new or len(old) != 27:
        raise ValueError('Previously confirmed matches were not reproduced')
    reservations = [(c['source_file_hash'], line) for c in old.values() for line in c['source_lines']]
    if len(reservations) != 105 or len(set(reservations)) != 105:
        raise ValueError('Expected unique reserved source lines not reproduced')
    scope = [r for r in report['detail_rows'] if r['appfolio_scope'] == 'IN_SCOPE_APPFOLIO']
    if len(scope) != 74 or sum(r['amount_cents'] for r in scope) != 1569069:
        raise ValueError('RAS population control failed')
    rows = _rows(scope, resolution['detail_rows'])
    if len(rows) != 40 or len({r['stable_transaction_id'] for r in rows}) != 40:
        raise ValueError('Expected 40 distinct property-resolved no-match rows')
    result = dict(report_type='AMEX_GROUPING_READINESS_REPORT', status='BLOCKED_PENDING_APPROVED_MEMBERSHIP',
                  statement_sha256=report['statement_audit']['file_hash'], snapshot_sha256=snapshot['audit']['file_hash'],
                  prior_confirmation_sha256=prior['report_sha256'], property_resolution_sha256=resolution['report_sha256'],
                  ras_transaction_count=len(scope), ras_amount_cents=sum(r['amount_cents'] for r in scope),
                  matched_existing_count=len(old), reserved_source_line_count=len(reservations),
                  selected_count=len(rows), selected_amount_cents=sum(r['amount_cents'] for r in rows),
                  order_invariance_of_readiness_rows=rows == _rows(list(reversed(scope)), list(reversed(resolution['detail_rows']))),
                  selected_rows=rows, grouped_candidates_generated=0, grouped_confirmation_invoked=False,
                  limitation='No approved work-month memberships supplied. No grouped search or grouped confirmation was executed.',
                  effects=dict(ledger_modified=False, export_invoked=False, email_dispatched=False, appfolio_called=False))
    result['report_sha256'] = _hash(result)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for option in ('statement', 'appfolio', 'prior-confirmation', 'resolution', 'output'):
        parser.add_argument('--' + option, required=True, type=Path)
    args = parser.parse_args()
    result = build(args.statement, args.appfolio, args.prior_confirmation, args.resolution)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open('x', encoding='utf-8', newline='\n') as stream:
        json.dump(result, stream, ensure_ascii=False, indent=2)
        stream.write('\n')
    print(json.dumps({k: result[k] for k in ('status', 'selected_count', 'selected_amount_cents', 'order_invariance_of_readiness_rows', 'report_sha256')}))


if __name__ == '__main__':
    main()
