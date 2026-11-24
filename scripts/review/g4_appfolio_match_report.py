"""Create read-only AppFolio match evidence for AMEX rows missing a company."""
import argparse
import hashlib
import json
import re
import unicodedata
from collections import Counter
from datetime import date, datetime, timezone
from pathlib import Path

from scripts.ingestion.amex_ledger_adapter import AMEX_CURRENCY, read_amex_activity_csv
from scripts.persistence.ledger import parse_to_cents
from scripts.reconciliation.appfolio_adapter import read_appfolio_ledger
from scripts.reconciliation.engine import normalize_vendor as _vendor_alias_key


WINDOW_DAYS = 5
MAX_EXACT_SUBSETS = 2
DATE_POLICY = 'evidence_only_v1'


def _vendor_key(value):
    """Apply an explicit, deterministic merchant-family rule, never fuzzy similarity."""
    alias_key = _vendor_alias_key(value)
    folded = unicodedata.normalize('NFKD', str(value or '')).encode('ascii', 'ignore').decode('ascii').upper()
    tokens = re.sub(r'[^A-Z0-9]+', ' ', folded).split()
    if 'HOME' in tokens and 'DEPOT' in tokens:
        # The legacy mapping workbook explicitly maps AMEX Home Depot variants
        # to this AppFolio vendor.  Location/terminal text is not evidence of a
        # different vendor.
        return 'THE HOME DEPOT'
    if tokens in (['CMM', 'PRINTING'], ['CMM', 'PRINTING', 'MIAMI', 'FL']):
        # The statement's terminal location is an explicit variant of the
        # AppFolio payee, not a new vendor identity.
        return 'CMM PRINTING'
    return alias_key


def _canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':'))


def _digest(value):
    return hashlib.sha256(_canonical(value).encode('utf-8')).hexdigest()


def _write_once(path, value):
    path = Path(path)
    if path.exists():
        raise FileExistsError('Refusing to overwrite AppFolio match evidence')
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('x', encoding='utf-8', newline='\n') as stream:
        stream.write(json.dumps(value, ensure_ascii=False, indent=2) + '\n')


def _exact_distribution_subsets(line_items, amount_cents):
    """Return at most two exact same-sign line subsets, in stable order.

    Two solutions are sufficient: a second solution is evidence that the
    unreferenced distribution cannot identify one invoice safely.
    """
    if amount_cents == 0:
        return []
    sign = 1 if amount_cents > 0 else -1
    target = abs(amount_cents)
    items = [item for item in line_items if item['amount_cents'] * sign > 0 and abs(item['amount_cents']) <= target]
    states = {0: [()]}
    for item in items:
        magnitude = abs(item['amount_cents'])
        additions = {}
        for total, paths in states.items():
            next_total = total + magnitude
            if next_total > target:
                continue
            target_paths = additions.setdefault(next_total, [])
            for path in paths:
                if len(target_paths) < MAX_EXACT_SUBSETS:
                    target_paths.append(path + (item,))
        for total, paths in additions.items():
            current = states.setdefault(total, [])
            for path in paths:
                if len(current) < MAX_EXACT_SUBSETS:
                    current.append(path)
    return states.get(target, [])[:MAX_EXACT_SUBSETS]


def _distribution_candidates(record, context, pools):
    amount_cents = parse_to_cents(record['amount_str'])
    transaction_date = date.fromisoformat(record['original_date'])
    normalized_merchant = _vendor_key(context['merchant'])
    candidates = []
    for pool in pools:
        if pool['currency'] != record['currency'] or _vendor_key(pool['vendor_name']) != normalized_merchant:
            continue
        date_options = [(pool['date'], pool['date_basis']), (pool['bill_date'], 'Bill Date')]
        matching_date, matching_date_basis = min(date_options, key=lambda item: abs((date.fromisoformat(item[0]) - transaction_date).days))
        subsets = _exact_distribution_subsets(pool['line_items'], amount_cents)
        for subset in subsets:
            # A one-line orphan is already represented by the normal invoice
            # candidate above.  Distribution evidence adds value only when it
            # reconstructs a genuine split bill.
            if len(subset) < 2:
                continue
            source_lines = sorted(item['line'] for item in subset)
            invoice_id = 'appfolio_distribution_' + _digest(dict(pool_id=pool['pool_id'], source_lines=source_lines))
            candidates.append(dict(invoice_id=invoice_id, reference='', vendor_name=pool['vendor_name'],
                                   date=pool['date'], bill_date=pool['bill_date'], date_basis=pool['date_basis'],
                                   matching_date=matching_date, matching_date_basis=matching_date_basis,
                                   days_difference=abs((date.fromisoformat(matching_date) - transaction_date).days),
                                   amount_cents=sum(item['amount_cents'] for item in subset),
                                   amount_difference_cents=sum(item['amount_cents'] for item in subset) - amount_cents,
                                   paid_cents=sum(item['paid_cents'] for item in subset),
                                   unpaid_cents=sum(item['unpaid_cents'] for item in subset),
                                   days_difference_requires_review=abs((date.fromisoformat(matching_date) - transaction_date).days) > 0,
                                   properties=[item['property'] for item in subset],
                                   source_file_hash=pool['source_file_hash'], source_lines=source_lines,
                                   identity_type='unreferenced_distribution_subset',
                                   # These are emitted so that a later confirmation
                                   # layer can independently prove that the candidate
                                   # belongs to the AMEX account and currency.  They do
                                   # not themselves confirm a financial match.
                                   currency=pool['currency'], bank_account=pool['bank_account'],
                                   distribution_pool_id=pool['pool_id'], due_date=pool['due_date'],
                                   gl_account=pool['gl_account'], check_number=pool['check_number']))
    return candidates


def _candidates(record, context, invoices, distribution_pools=()):
    amount_cents = parse_to_cents(record['amount_str'])
    transaction_date = date.fromisoformat(record['original_date'])
    normalized_merchant = _vendor_key(context['merchant'])
    candidates = []
    for invoice in invoices:
        if invoice['amount_cents'] != amount_cents or invoice['currency'] != record['currency']:
            continue
        if _vendor_key(invoice['vendor_name']) != normalized_merchant:
            continue
        date_options = [(invoice['date'], invoice['date_basis']), (invoice['bill_date'], 'Bill Date')]
        matching_date, matching_date_basis = min(date_options, key=lambda item: abs((date.fromisoformat(item[0]) - transaction_date).days))
        days = abs((date.fromisoformat(matching_date) - transaction_date).days)
        candidates.append(dict(invoice_id=invoice['invoice_id'], reference=invoice['reference'],
                               vendor_name=invoice['vendor_name'], date=invoice['date'],
                               bill_date=invoice['bill_date'], date_basis=invoice['date_basis'],
                               matching_date=matching_date, matching_date_basis=matching_date_basis,
                               days_difference=days, amount_cents=invoice['amount_cents'],
                               amount_difference_cents=invoice['amount_cents']-amount_cents,
                               paid_cents=invoice['paid_cents'], unpaid_cents=invoice['unpaid_cents'],
                               days_difference_requires_review=days > 0,
                               properties=invoice['properties'],
                               source_file_hash=invoice['source_file_hash'], source_lines=invoice['source_lines'],
                               identity_type=invoice['identity_type'], currency=invoice['currency'],
                               bank_account=invoice['bank_account']))
    return candidates + _distribution_candidates(record, context, distribution_pools)


def _distribution_conflicts(candidate_rows):
    """Return rows whose distribution candidates reuse a source line.

    AppFolio's blank-reference rows have no independent invoice identifier.
    Reusing even one source line would make both transaction matches unsafe.
    """
    owners = {}
    for row_key, candidates in candidate_rows:
        for candidate in candidates:
            if candidate.get('identity_type') != 'unreferenced_distribution_subset':
                continue
            for line in candidate['source_lines']:
                key = (candidate['source_file_hash'], line)
                owners.setdefault(key, set()).add(row_key)
    conflicts = set()
    for row_keys in owners.values():
        if len(row_keys) > 1:
            conflicts.update(row_keys)
    return conflicts


def _status(candidates, *, overlapping_distribution=False):
    if overlapping_distribution:
        return 'AMBIGUOUS'
    if not candidates:
        return 'NO_MATCH'
    if len(candidates) == 1:
        return 'MATCHED_CANDIDATE'
    return 'AMBIGUOUS'


def build(statement_path, appfolio_path, *, now=None):
    """Build canonical report data. This function has no SQLite or external effects."""
    statement = read_amex_activity_csv(statement_path)
    if statement['audit']['currency'] != AMEX_CURRENCY or statement['exceptions']:
        raise ValueError('AMEX input is not eligible for a match report')
    appfolio = read_appfolio_ledger(appfolio_path, currency=AMEX_CURRENCY)
    if appfolio['invalid_rows']:
        raise ValueError('AppFolio snapshot has invalid rows')
    contexts = {item['provenance_hash']: item for item in statement['contexts']}
    prepared = []
    for record in statement['records']:
        context = contexts[record['provenance_hash']]
        if context['company'].strip():
            continue
        candidates = _candidates(record, context, appfolio['invoices'], appfolio['unreferenced_distribution_pools'])
        prepared.append((record, context, candidates))
    conflicts = _distribution_conflicts([(record['provenance_hash'], candidates) for record, _, candidates in prepared])
    rows = []
    for record, context, candidates in prepared:
        rows.append(dict(transaction_id=None, provenance_hash=record['provenance_hash'], source_row=record['row_number'],
                         original_date=record['original_date'], amount_cents=parse_to_cents(record['amount_str']),
                         currency=record['currency'], merchant=context['merchant'], cardholder=context['account_holder'],
                         account_ref=context['source_account_ref'], source_company='',
                         status=_status(candidates, overlapping_distribution=record['provenance_hash'] in conflicts),
                         distribution_source_line_conflict=record['provenance_hash'] in conflicts,
                         candidates=candidates))
    totals = {}
    for status in ('MATCHED_CANDIDATE', 'AMBIGUOUS', 'NO_MATCH'):
        subset = [row for row in rows if row['status'] == status]
        totals[status] = dict(transaction_count=len(subset), amount_cents=sum(row['amount_cents'] for row in subset))
    report = dict(schema_version=1, report_type='G4_APPFOLIO_MATCH_REPORT', generated_at=now or datetime.now(timezone.utc).isoformat(timespec='seconds').replace('+00:00', 'Z'),
                  match_contract=dict(currency=AMEX_CURRENCY, vendor_comparison='normalized_exact', amount_comparison='exact_cents',
                                      date_policy=DATE_POLICY, date_window_days=WINDOW_DAYS,
                                      date_role='recorded_evidence_not_eligibility_filter', external_effects='none'),
                  statement_audit=statement['audit'], appfolio_audit=appfolio['audit'],
                  selected_population=dict(criteria='AMEX records with an empty source company field', transaction_count=len(rows),
                                           amount_cents=sum(row['amount_cents'] for row in rows)),
                  totals_by_status=totals, rows=rows,
                  controls=dict(sqlite_written=False, appfolio_called=False, allocations_modified=0, gate_results_created=0,
                                batches_created=0, export_items_created=0, csv_created=False))
    report['report_sha256'] = _digest(report)
    return report


def create(statement_path, appfolio_path, output, *, now=None):
    report = build(statement_path, appfolio_path, now=now)
    _write_once(output, report)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--statement', type=Path, required=True)
    parser.add_argument('--appfolio', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    report = create(args.statement, args.appfolio, args.output)
    print(json.dumps(dict(output=str(args.output), report_sha256=report['report_sha256'],
                          selected_population=report['selected_population'], totals_by_status=report['totals_by_status']),
                     ensure_ascii=False))


if __name__ == '__main__':
    main()
