"""Read-only grouped candidate diagnostics for the selected AMEX statement."""
import argparse
import json
from collections import defaultdict
from pathlib import Path

from scripts.reconciliation.appfolio_adapter import read_appfolio_ledger
from scripts.review.amex_grouping_readiness_report import _hash, _read, _verify, build as readiness
from scripts.review.amex_match_confirmation_report import confirm_group_candidate
from scripts.review.g4_appfolio_match_report import _vendor_key
from scripts.review.g4_company_reconciliation_report import build as match
from scripts.review.grouped_purchase_match import MAX_GROUP_SEARCH_TRANSACTIONS, evaluate_grouped_invoice


def build(statement, appfolio_path, prior_confirmation_path, resolution_path):
    base = readiness(statement, appfolio_path, prior_confirmation_path, resolution_path)
    resolution, prior = _read(resolution_path), _read(prior_confirmation_path)
    if not _verify(resolution) or not _verify(prior):
        raise ValueError('Evidence hash invalid')
    snapshot = read_appfolio_ledger(appfolio_path)
    current = match(statement, appfolio_path, now='diagnostic')
    selected = {r['stable_transaction_id'] for r in base['selected_rows']}
    by_hash = {r['provenance_hash']: r for r in resolution['detail_rows']}
    populations, rows = defaultdict(list), {}
    for row in current['detail_rows']:
        if row['appfolio_scope'] != 'IN_SCOPE_APPFOLIO':
            continue
        rows[row['stable_transaction_id']] = row
        dest = by_hash.get(row['provenance_hash'], {})
        if dest.get('resolution_status') != 'RESOLVED' or len(dest['destinations']) != 1:
            continue
        prop = dest['destinations'][0]['property_name']
        populations[(_vendor_key(row['merchant']), prop)].append(row)

    reservations = [dict(claim_id='confirmed:' + c['stable_transaction_id'], invoice_id=c['candidate']['invoice_id'],
                         source_file_hash=c['candidate']['source_file_hash'], source_lines=c['candidate']['source_lines'],
                         member_ids=[c['stable_transaction_id']]) for c in prior['candidate_confirmations']
                    if c['confirmation_status'] == 'MATCHED_EXISTING']
    claims = list(reservations)
    for row in rows.values():
        if row['stable_transaction_id'] in {c['member_ids'][0] for c in reservations}:
            continue
        for candidate in row['appfolio_candidates']:
            claims.append(dict(claim_id='individual:' + row['stable_transaction_id'] + ':' + candidate['invoice_id'],
                               invoice_id=candidate['invoice_id'], source_file_hash=candidate['source_file_hash'],
                               source_lines=candidate['source_lines'], member_ids=[row['stable_transaction_id']]))
    groups, limits, seen_selected, population_summaries = [], [], set(), []
    for (vendor, prop), population in sorted(populations.items()):
        population.sort(key=lambda r: r['stable_transaction_id'])
        selected_in_population = sorted(selected.intersection(r['stable_transaction_id'] for r in population))
        if not selected_in_population:
            continue
        seen_selected.update(selected_in_population)
        if len(population) > MAX_GROUP_SEARCH_TRANSACTIONS:
            limits.append(dict(vendor=vendor, property=prop, population_count=len(population), selected_ids=selected_in_population,
                               status='REVIEW_REQUIRED', reason='GROUP_SEARCH_SIZE_LIMIT'))
            continue
        membership = dict(vendor=vendor, property=prop, statement_sha256=base['statement_sha256'], mapping_sha256=resolution['mapping_rules_sha256'])
        transactions = [dict(id=r['stable_transaction_id'], amount_cents=r['amount_cents']) for r in population]
        eligible_invoices = [invoice for invoice in snapshot['invoices']
                             if _vendor_key(invoice['vendor_name']) == vendor and prop in invoice['properties']]
        population_summaries.append(dict(vendor=vendor, property=prop, population_count=len(population),
                                         selected_ids=selected_in_population, eligible_invoice_count=len(eligible_invoices)))
        for invoice in eligible_invoices:
            if _vendor_key(invoice['vendor_name']) != vendor or prop not in invoice['properties']:
                continue
            outcome = evaluate_grouped_invoice(transactions, dict(id=invoice['invoice_id'], amount_cents=invoice['amount_cents'],
                                                                 source_lines=invoice['source_lines']), membership=membership)
            for members in outcome['candidates']:
                if len(members) < 2 or not selected.intersection(members):
                    continue
                identity = _hash(dict(invoice_id=invoice['invoice_id'], member_ids=members))
                groups.append(dict(group_id=identity, member_ids=list(members), invoice=invoice,
                                   search_population=membership, population_size=len(population)))
    if seen_selected != selected:
        raise ValueError('Some selected rows cannot be represented by one resolved property')
    groups.sort(key=lambda g: g['group_id'])
    group_claims = [dict(claim_id=g['group_id'], invoice_id=g['invoice']['invoice_id'],
                         source_file_hash=g['invoice']['source_file_hash'], source_lines=g['invoice']['source_lines'],
                         member_ids=g['member_ids']) for g in groups]
    for group in groups:
        others = claims + [c for c in group_claims if c['claim_id'] != group['group_id']]
        group['confirmation'] = confirm_group_candidate(group, [rows[i] for i in group['member_ids']], snapshot,
                                                        competing_claims=others)
        group['group_amount_cents'] = sum(rows[i]['amount_cents'] for i in group['member_ids'])
        group['members'] = [dict(source_row=rows[i]['source_row'], stable_transaction_id=i, amount_cents=rows[i]['amount_cents']) for i in group['member_ids']]
    selected_rows = []
    for item in base['selected_rows']:
        item = dict(item)
        applicable = [group['group_id'] for group in groups if item['stable_transaction_id'] in group['member_ids']]
        is_limited = any(item['stable_transaction_id'] in limit['selected_ids'] for limit in limits)
        item.update(grouped_search='REVIEW_REQUIRED_SIZE_LIMIT' if is_limited else 'EXECUTED_FOR_INDIVIDUAL_SNAPSHOT_INVOICES',
                    group_candidate_ids=applicable,
                    confirmation_result='REVIEW_REQUIRED' if applicable or is_limited else 'NO_GROUP_CANDIDATE',
                    pending=['HISTORICAL_INVOICE_MEMBERSHIP_EVIDENCE', 'OTHER_CYCLE_AND_DISTRIBUTION_REVIEW'])
        selected_rows.append(item)
    result = dict(report_type='AMEX_GROUPED_DIAGNOSTIC_REPORT', statement_sha256=base['statement_sha256'],
                  snapshot_sha256=base['snapshot_sha256'], mapping_sha256=resolution['mapping_rules_sha256'],
                  ras_transaction_count=base['ras_transaction_count'], ras_amount_cents=base['ras_amount_cents'],
                  confirmed_existing_count=base['matched_existing_count'], reserved_source_line_count=base['reserved_source_line_count'],
                  selected_count=len(selected), selected_amount_cents=base['selected_amount_cents'],
                  selected_rows=selected_rows, groups=groups, search_populations=population_summaries, size_limit_populations=limits,
                  limitations=['Arithmetic candidate is not invoice membership evidence.',
                               'Purchases outside this statement may be included in historical invoices; absence cannot be concluded.',
                               'Unreferenced distribution pools are not reconstructed into multi-purchase invoices by this diagnostic.'],
                  controls=dict(no_group_confirmed_without_evidence=all(g['confirmation']['status'] == 'REVIEW_REQUIRED' for g in groups),
                                no_ledger_mutation=True, no_export=True, no_email=True))
    result['report_sha256'] = _hash(result)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for option in ('statement', 'appfolio', 'prior-confirmation', 'resolution', 'output'):
        parser.add_argument('--' + option, type=Path, required=True)
    args = parser.parse_args()
    report = build(args.statement, args.appfolio, args.prior_confirmation, args.resolution)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open('x', encoding='utf-8', newline='\n') as stream:
        json.dump(report, stream, ensure_ascii=False, indent=2)
        stream.write('\n')
    print(json.dumps(dict(selected_count=report['selected_count'], group_count=len(report['groups']),
                          size_limit_count=len(report['size_limit_populations']), report_sha256=report['report_sha256'])))


if __name__ == '__main__':
    main()
