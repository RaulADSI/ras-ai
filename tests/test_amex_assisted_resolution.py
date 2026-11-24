import pytest

from scripts.review.amex_assisted_resolution import build


def diagnosis():
    return {'report_type': 'AMEX_NO_MATCH_SEARCH_DIAGNOSIS_REPORT', 'report_sha256': 'diagnosis',
            'source_reports': {'candidate_report_sha256': 'candidate'},
            'rows': [{'stable_transaction_id': 'a', 'transaction': {'amount_cents': 100},
                      'property_resolution': {'status': 'RESOLVED'},
                      'evidence': {'snapshot_sha256': 'snapshot'}},
                     {'stable_transaction_id': 'b', 'transaction': {'amount_cents': 200},
                      'property_resolution': {'status': 'REVIEW_REQUIRED'},
                      'evidence': {'snapshot_sha256': 'snapshot'}}]}


def coverage():
    return {'snapshot_sha256': 'snapshot', 'account': 'AMEX', 'included_statuses': ['Paid', 'Pending'],
            'filters': {'company': 'RAS'}, 'extraction_reference': 'export-44', 'attested_by': 'accounting'}


def decision(transaction_id, outcome, *, links=None, absence=False):
    return {'stable_transaction_id': transaction_id, 'outcome': outcome, 'reviewer': 'Ana',
            'review_reference': 'review-' + transaction_id, 'invoice_links': links or [],
            'search_scope': {'vendor': 'Vendor', 'historical_invoices_all_properties': True,
                             'historical_distributions_all_properties': True, 'property_used_as_hint_only': True},
            'absence_review': absence, 'owner': 'Accounting', 'next_action': 'Follow up', 'notes': ''}


def test_assisted_resolution_records_all_three_outcomes():
    report = build(diagnosis(), coverage(), [decision('a', 'MATCHED_EXISTING', links=[{'invoice_id': 'i'}]),
                                             decision('b', 'REVIEW_REQUIRED')], now='2026-11-24T00:00:00Z')
    assert report['totals'] == {'MATCHED_EXISTING': 1, 'MISSING_CONFIRMED': 0, 'REVIEW_REQUIRED': 1}
    assert report['rows'][0]['reprocessing']['eligible'] is True
    assert report['controls']['bulk_generated'] is False


def test_missing_requires_absence_and_all_property_history_reviewed():
    with pytest.raises(ValueError, match='absence review'):
        build(diagnosis(), coverage(), [decision('a', 'MISSING_CONFIRMED'), decision('b', 'REVIEW_REQUIRED')])
    bad = decision('a', 'MISSING_CONFIRMED', absence=True)
    bad['search_scope']['historical_distributions_all_properties'] = False
    with pytest.raises(ValueError, match='Property cannot exclude'):
        build(diagnosis(), coverage(), [bad, decision('b', 'REVIEW_REQUIRED')])


def test_requires_one_decision_for_every_diagnosed_row():
    with pytest.raises(ValueError, match='Exactly one decision'):
        build(diagnosis(), coverage(), [decision('a', 'MISSING_CONFIRMED', absence=True)])
