from scripts.reconciliation.statement_matcher import _block_subsets, match_statement


def _detail(row, date, amount, vendor='The Home Depot'):
    return dict(provenance_hash=f'p{row}'.ljust(64, '0'), row_number=row, date=date, amount_cents=amount,
                merchant_original='THE HOME DEPOT 209 HIALEAH FL', vendor_name=vendor, fractions=[])


def _pool(date, lines, start=100):
    items = [dict(line=start + n, amount_cents=a, property=p) for n, (a, p) in enumerate(lines)]
    return dict(pool_id='pool-' + date, vendor_name='The Home Depot', bill_date=date, date=date, line_items=items)


def test_block_subsets_find_consecutive_equal_split():
    items = [dict(line=1, amount_cents=10188, property='A'), dict(line=2, amount_cents=10187, property='B'),
             dict(line=3, amount_cents=1779, property='C'), dict(line=4, amount_cents=1779, property='D')]
    assert [[i['line'] for i in b] for b in _block_subsets(items, 20375)] == [[1, 2]]
    assert _block_subsets(items, 10188 + 1779) == []


def test_charges_recorded_in_one_distribution_link_by_building_block():
    lines = [(10188, 'W1'), (10187, 'W2'), (1889, 'S1'), (1888, 'S2'), (13020, 'C1'), (13020, 'C2'), (13020, 'C3')]
    app = dict(invoices=[], unreferenced_distribution_pools=[_pool('2026-09-17', lines)])
    details = [_detail(21, '2026-09-17', 20375), _detail(26, '2026-09-17', 3777), _detail(27, '2026-09-17', 39060)]
    results, used = match_statement(details, app, period=('2026-09-09', '2026-10-16'))
    got = {d['row_number']: results[d['provenance_hash']]['document']['lines'] for d in details}
    assert got == {21: (100, 101), 26: (102, 103), 27: (104, 105, 106)}


def test_same_day_return_and_repurchase_recorded_net():
    app = dict(invoices=[], unreferenced_distribution_pools=[_pool('2026-09-30', [(4105, 'S1'), (4105, 'S2'), (87, 'P8')])])
    details = [_detail(116, '2026-09-30', -13286), _detail(117, '2026-09-30', 13373), _detail(113, '2026-09-30', 8210)]
    results, _ = match_statement(details, app, period=('2026-09-09', '2026-10-16'))
    by = {d['row_number']: results[d['provenance_hash']] for d in details}
    assert by[116]['method'] == by[117]['method'] == 'net_purchase_credit'
    assert by[116]['document']['lines'] == (102,) and by[113]['document']['lines'] == (100, 101)
    # Sin el mismo día no se vincula por el neto.
    details[0]['date'] = '2026-09-29'
    results, _ = match_statement(details, app, period=('2026-09-09', '2026-10-16'))
    assert results[details[1]['provenance_hash']]['status'] != 'MATCHED'


def test_equal_count_same_day_charges_and_credits_compensate():
    app = dict(invoices=[], unreferenced_distribution_pools=[])
    details = [_detail(180, '2026-10-21', -20000, 'LRC'), _detail(181, '2026-10-21', -20000, 'LRC'),
               _detail(184, '2026-10-21', 20000, 'LRC'), _detail(185, '2026-10-21', 20000, 'LRC'),
               _detail(186, '2026-10-21', 20000, 'Other')]
    results, _ = match_statement(details, app, period=('2026-10-15', '2026-11-15'))
    status = {d['row_number']: results[d['provenance_hash']]['status'] for d in details}
    assert status == {180: 'COMPENSATED', 181: 'COMPENSATED', 184: 'COMPENSATED', 185: 'COMPENSATED', 186: 'NO_MATCH'}
