"""Read-only comparison of AMEX, historical evidence and the frozen HTML form.

This report does not merge transactions, rewrite confirmations or import decisions.
Rows align only for this explicit comparison; they are not canonical identity.
"""
import argparse
import hashlib
import json
from collections import Counter
from html.parser import HTMLParser
from pathlib import Path

from scripts.ingestion.amex_ledger_adapter import read_annotated_amex_csv
from scripts.ingestion.legacy_business_adapter import apply_legacy_business_rules
from scripts.rules_manager import RulesManager


class FormRows(HTMLParser):
    def __init__(self):
        super().__init__()
        self.rows = []
        self.row = None
        self.cell = None
        self.small = False

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        if tag == 'tr' and 'data-id' in attrs:
            self.row = dict(provenance_hash=attrs['data-id'], amount_cents=int(attrs['data-cents']), cells=[])
        elif tag == 'td' and self.row is not None:
            self.cell = ''
        elif tag == 'small':
            self.small = True

    def handle_data(self, data):
        if self.cell is not None and not self.small:
            self.cell += data

    def handle_endtag(self, tag):
        if tag == 'small':
            self.small = False
        elif tag == 'td' and self.cell is not None:
            self.row['cells'].append(self.cell.strip())
            self.cell = None
        elif tag == 'tr' and self.row is not None:
            self.row['source_row'] = int(self.row['cells'][0])
            self.rows.append(self.row)
            self.row = None


def sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def audit(source, historical_plan, confirmations, form):
    previous = json.loads(Path(historical_plan).read_text(encoding='utf-8'))
    approved = json.loads(Path(confirmations).read_text(encoding='utf-8'))
    raw = read_annotated_amex_csv(source, account_ref='AMEX', currency='USD')
    current = apply_legacy_business_rules(raw, RulesManager())
    old_records = previous['records'] + [x['record'] for x in previous['excluded']]
    old = {r['row_number']: r for r in old_records}
    new = {r['row_number']: r for r in raw['records']}
    old_details = {r['row_number']: r for r in previous['details']}
    new_details = {r['row_number']: r for r in current['details']}
    contexts = {r['row_number']: r for r in raw['contexts']}
    changes = []
    for row in sorted(old.keys() | new.keys()):
        if row not in old or row not in new:
            changes.append(dict(row=row, category='MISSING_OR_ADDED'))
            continue
        keys = ('bank_id', 'account_ref', 'bank_reference', 'currency', 'original_date', 'amount_str')
        delta = {k: [old[row].get(k), new[row].get(k)] for k in keys if old[row].get(k) != new[row].get(k)}
        if delta:
            changes.append(dict(row=row, category='TRANSACTION_CHANGED', fields=delta))
    detail_keys = ('date', 'amount_cents', 'merchant_original', 'vendor_name', 'property_hint',
                   'property_resolved', 'gl_account', 'cash_account', 'flags', 'fractions')
    for row in sorted(old_details.keys() | new_details.keys()):
        a, b = old_details.get(row, {}), new_details.get(row, {})
        delta = {k: [a.get(k), b.get(k)] for k in detail_keys if a.get(k) != b.get(k)}
        if delta:
            changes.append(dict(row=row, category='CLASSIFICATION_CHANGED', fields=delta))
    context_keys = ('merchant', 'account_holder', 'company', 'gl_hint', 'additional_fields', 'original_date', 'original_amount')
    for excluded in previous['excluded']:
        a = excluded['context']
        b = contexts.get(a['row_number'], {})
        delta = {k: [a.get(k), b.get(k)] for k in context_keys if a.get(k) != b.get(k)}
        if delta:
            changes.append(dict(row=a['row_number'], category='EXCLUDED_CONTEXT_CHANGED', fields=delta))
    parser = FormRows()
    parser.feed(Path(form).read_text(encoding='utf-8'))
    form_rows = []
    for item in parser.rows:
        row = item['source_row']
        a, b = old_details.get(row, {}), new_details.get(row, {})
        expected_date = '/'.join(reversed(str(b.get('date', '')).split('-')))
        checks = dict(historical_provenance=item['provenance_hash'] == a.get('provenance_hash'),
                      amount=item['amount_cents'] == b.get('amount_cents'),
                      date=item['cells'][1] == expected_date,
                      original_merchant=a.get('merchant_original') == b.get('merchant_original'),
                      company=contexts.get(row, {}).get('company') == 'RAS')
        form_rows.append(dict(source_row=row, historical_provenance=item['provenance_hash'],
                             current_provenance=b.get('provenance_hash'), amount_cents=item['amount_cents'],
                             date=b.get('date'), merchant=b.get('merchant_original'), checks=checks,
                             historical_state=a.get('eligibility_state'), current_flags=b.get('flags'),
                             property_hint=b.get('property_hint'), status='EVIDENCE_MATCH' if all(checks.values()) else 'REJECTED'))
    confirmed = []
    for amount, provenance in approved.items():
        matches = [r for r in previous['details'] if r['provenance_hash'] == provenance and r['amount_cents'] == int(amount)]
        b = new_details.get(matches[0]['row_number'], {}) if len(matches) == 1 else {}
        same = len(matches) == 1 and all(matches[0].get(k) == b.get(k) for k in detail_keys)
        confirmed.append(dict(amount_cents=int(amount), historical_provenance=provenance,
                              current_provenance=b.get('provenance_hash'), source_row=b.get('row_number'),
                              status='EVIDENCE_MATCH' if same else 'REJECTED'))
    duplicates = Counter((r['original_date'], r['amount_str'], contexts[r['row_number']]['merchant'],
                          contexts[r['row_number']]['account_holder']) for r in raw['records'])
    return dict(status='COMPARISON_COMPLETE', source_audit=raw['audit'], current_summary=current['summary'],
                source_files={str(Path(p).resolve()): sha(p) for p in (source, historical_plan, confirmations, form)},
                historical_file_hashes=sorted({r['file_hash'] for r in old_records}),
                compared_transactions=len(old_records), changes=changes,
                provenance_changed=sum(old[k]['provenance_hash'] != new[k]['provenance_hash'] for k in old.keys() & new.keys()),
                form_count=len(form_rows), form_total_cents=sum(r['amount_cents'] for r in form_rows),
                form_rows=form_rows, confirmations=confirmed,
                similar_events=[dict(date=k[0], amount=k[1], merchant=k[2], account_holder=k[3], count=n)
                                for k, n in duplicates.items() if n > 1],
                limitations=['Historical CSV bytes are not available; exact byte-level edit is not established.',
                             'Historical included rows omit raw account holder, company and ancillary cells; those raw fields cannot be fully compared.',
                             'Evidence matches are explicit comparison candidates, not automatic identity merges.',
                             'No real client responses yet; 29/4 is not an observed result.',
                             'No confirmation, source file, ledger, decision or export was modified.'])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source', required=True)
    parser.add_argument('--historical-plan', required=True)
    parser.add_argument('--confirmations', required=True)
    parser.add_argument('--form', required=True)
    parser.add_argument('--output', required=True)
    args = parser.parse_args()
    result = audit(args.source, args.historical_plan, args.confirmations, args.form)
    output = Path(args.output)
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open('x', encoding='utf-8') as stream:
        json.dump(result, stream, indent=2, ensure_ascii=False)
    print(json.dumps({k: result[k] for k in ('compared_transactions', 'changes', 'provenance_changed', 'form_count', 'form_total_cents')}, ensure_ascii=False))


if __name__ == '__main__':
    main()
