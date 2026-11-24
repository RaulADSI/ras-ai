import json
from copy import deepcopy
from pathlib import Path

import pytest

from scripts.review.grouped_purchase_match import MAX_GROUP_SEARCH_TRANSACTIONS, evaluate_grouped_invoice


@pytest.fixture(scope='module')
def fixture():
    return json.loads((Path(__file__).parent / 'fixtures' / 'grouped_purchase_match_cases.json').read_text(encoding='utf-8'))


@pytest.mark.parametrize('case_id', ['unique_group', 'ambiguous_group', 'individual_vs_group', 'reserved_invoice', 'reserved_line'])
def test_grouped_purchase_fixture(case_id, fixture):
    case = next(item for item in fixture['cases'] if item['id'] == case_id)
    before = deepcopy(case)
    actual = evaluate_grouped_invoice(case['amex_transactions'], case['appfolio_invoice'],
                                      membership=fixture['approved_membership'],
                                      existing_reservations=case.get('existing_reservations', ()))
    assert case == before
    assert actual['status'] == case['expected']['status']
    assert actual.get('reason') == case['expected'].get('reason')
    assert actual['candidates'] == [tuple(group) for group in case['expected'].get('candidates', [])]


def test_order_is_invariant():
    invoice = {'id': 'i', 'amount_cents': 10000, 'source_lines': [1]}
    membership = {'vendor': 'v', 'property': 'p', 'statement_sha256': 's', 'mapping_sha256': 'm'}
    first = evaluate_grouped_invoice([{'id': 'b', 'amount_cents': 7000}, {'id': 'a', 'amount_cents': 3000}], invoice, membership=membership)
    second = evaluate_grouped_invoice([{'id': 'a', 'amount_cents': 3000}, {'id': 'b', 'amount_cents': 7000}], invoice, membership=membership)
    assert first == second


@pytest.mark.parametrize('transactions,invoice', [
    ([{'id': 'a', 'amount_cents': True}], {'id': 'i', 'amount_cents': 100, 'source_lines': [1]}),
    ([{'id': 'a', 'amount_cents': 100}], {'id': 'i', 'amount_cents': False, 'source_lines': [1]}),
    ([{'id': 'a', 'amount_cents': 100}], {'id': 'i', 'amount_cents': 100, 'source_lines': [1, 1]}),
])
def test_invalid_amounts_and_duplicate_lines_are_rejected(transactions, invoice):
    with pytest.raises(ValueError):
        evaluate_grouped_invoice(transactions, invoice, membership={'vendor': 'v', 'property': 'p', 'statement_sha256': 's', 'mapping_sha256': 'm'})


def test_size_limit_returns_review_not_no_match():
    transactions = [{'id': f'a{index:02}', 'amount_cents': 1} for index in range(MAX_GROUP_SEARCH_TRANSACTIONS + 1)]
    actual = evaluate_grouped_invoice(transactions, {'id': 'i', 'amount_cents': 999, 'source_lines': [1]},
                                      membership={'vendor': 'v', 'property': 'p', 'statement_sha256': 's', 'mapping_sha256': 'm'})
    assert actual == {'status': 'REVIEW_REQUIRED', 'reason': 'GROUP_SEARCH_SIZE_LIMIT', 'candidates': []}
