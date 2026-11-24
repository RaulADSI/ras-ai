import csv
from copy import deepcopy

from scripts.reconciliation.appfolio_adapter import read_appfolio_ledger
from scripts.review.amex_match_confirmation_report import confirm_group_candidate
from scripts.review.grouped_purchase_match import evaluate_grouped_invoice


def test_candidate_to_confirmation_requires_evidence_and_global_exclusivity(tmp_path):
    path = tmp_path / 'snapshot.csv'
    with path.open('w', encoding='utf-8', newline='') as stream:
        writer = csv.writer(stream)
        writer.writerow(['Reference', 'Bill Date', 'Payee Name', 'Paid', 'Unpaid', 'Cash Account', 'Property'])
        writer.writerow(['INV-1', '09/01/2026', 'Fixture Supplies', '100.00', '0', 'Amex', 'P1'])
    snapshot = read_appfolio_ledger(path)
    invoice = snapshot['invoices'][0]
    members = [dict(stable_transaction_id='a30', amount_cents=3000, currency='USD', merchant='Fixture Supplies'),
               dict(stable_transaction_id='a70', amount_cents=7000, currency='USD', merchant='Fixture Supplies')]
    membership = dict(vendor='Fixture Supplies', property='P1', statement_sha256='s', mapping_sha256='m')
    generated = evaluate_grouped_invoice([dict(id=r['stable_transaction_id'], amount_cents=r['amount_cents']) for r in members],
        dict(id=invoice['invoice_id'], amount_cents=invoice['amount_cents'], source_lines=invoice['source_lines']), membership=membership)
    assert generated['status'] == 'MATCHED_CANDIDATE'
    candidate = dict(invoice=invoice, member_ids=list(generated['candidates'][0]))
    before = deepcopy((candidate, members, snapshot))
    no_evidence = confirm_group_candidate(candidate, members, snapshot)
    assert no_evidence['status'] == 'REVIEW_REQUIRED'
    assert not no_evidence['checks']['invoice_membership_evidence']
    evidence = dict(approved=True, kind='ACCOUNTING_REVIEW', reference='review-1', reviewer='Reviewer',
                    invoice_id=invoice['invoice_id'], snapshot_sha256=snapshot['audit']['file_hash'], member_ids=['a70', 'a30'])
    confirmed = confirm_group_candidate(candidate, members, snapshot, evidence=evidence)
    assert confirmed['status'] == 'MATCHED_EXISTING'
    assert confirmed['reservation_created'] is False
    conflict = dict(claim_id='other', invoice_id='other-invoice', source_file_hash=snapshot['audit']['file_hash'], source_lines=invoice['source_lines'], member_ids=[])
    blocked = confirm_group_candidate(candidate, members, snapshot, evidence=evidence, reservations=[conflict])
    assert blocked['status'] == 'REVIEW_REQUIRED'
    assert blocked['conflicts'][0]['source_lines'] == invoice['source_lines']
    assert (candidate, members, snapshot) == before


def test_group_confirmation_detects_transaction_and_invoice_competition(tmp_path):
    path = tmp_path / 'snapshot.csv'
    path.write_text('Reference,Bill Date,Payee Name,Paid,Unpaid,Cash Account,Property\nINV,09/01/2026,V,100.00,0,Amex,P\n', encoding='utf-8')
    snapshot = read_appfolio_ledger(path)
    invoice = snapshot['invoices'][0]
    members = [dict(stable_transaction_id='a', amount_cents=3000, currency='USD', merchant='V'), dict(stable_transaction_id='b', amount_cents=7000, currency='USD', merchant='V')]
    evidence = dict(approved=True, kind='INVOICE_DETAIL', reference='detail', reviewer='Reviewer', invoice_id=invoice['invoice_id'], snapshot_sha256=snapshot['audit']['file_hash'], member_ids=['a', 'b'])
    claims = [dict(claim_id='alternative', invoice_id=invoice['invoice_id'], source_file_hash=snapshot['audit']['file_hash'], source_lines=invoice['source_lines'], member_ids=['a', 'c'])]
    result = confirm_group_candidate(dict(invoice=invoice, member_ids=['a', 'b']), members, snapshot, evidence=evidence, competing_claims=claims)
    assert result['status'] == 'REVIEW_REQUIRED'
    assert result['conflicts'][0]['invoice_conflict'] is True
    assert result['conflicts'][0]['member_ids'] == ['a']
