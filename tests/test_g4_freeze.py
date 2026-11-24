import hashlib
import json

import pytest

from scripts.persistence.ledger import Ledger
from scripts.review.g4_freeze import freeze
from scripts.review.service import ReviewService


def _hash(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _g3_manifest(conn, request_id):
    rows = conn.execute('''SELECT i.transaction_id,i.item_id,p.provenance_hash,p.row_number,t.amount_cents
                           FROM review_items i JOIN transaction_provenance p ON p.transaction_id=i.transaction_id
                           JOIN transactions t ON t.id=i.transaction_id
                           WHERE i.request_id=? ORDER BY i.transaction_id''', (request_id,)).fetchall()
    return dict(schema_version=1, request_id=request_id, items=[dict(transaction_id=tx, item_id=item_id,
                historical_provenance=provenance, source_row=row, amount_cents=amount, company='RAS')
                for tx, item_id, provenance, row, amount in rows])


def _request_of_29_including_62(conn):
    Ledger(conn).register_transactions([dict(bank_id='AMEX', account_ref='AMEX', bank_reference=f'G4-{number}',
        amount_str='1.00', currency='USD', original_date='2026-10-14', file_hash='b' * 64,
        sheet_name='CSV', row_number=number) for number in range(1, 63)])
    service = ReviewService(conn)
    ids = [row[0] for row in conn.execute('SELECT id FROM transactions WHERE id BETWEEN 34 AND 62 ORDER BY id')]
    request_id = service.create(creation_key='g4-freeze-29', company='RAS', currency='USD', recipient='test@example.test',
        expires_at='2099-01-01T00:00:00+00:00', items=[dict(transaction_id=tx, review_type='UNRESOLVED_PROPERTY',
        context=dict(company='RAS', merchant_original='V', blockers=[],
        classification=dict(property_code='', vendor_name='V', gl_account='G', cash_account='C', description='D')))
        for tx in ids])
    assert len(ids) == 29 and 62 in ids
    return request_id


def test_g4_freeze_creates_complete_read_only_non_overwriting_evidence(temp_db_conn, tmp_path):
    request_id = _request_of_29_including_62(temp_db_conn)
    g3 = tmp_path / 'g3_manifest.json'
    g3.write_text(json.dumps(_g3_manifest(temp_db_conn, request_id)), encoding='utf-8')
    database = tmp_path / 'ledger.db'
    csv_root = tmp_path / 'csv-root'
    csv_root.mkdir()
    (csv_root / 'historic.csv').write_text('header\nvalue\n', encoding='utf-8')
    before_db, before_csv = _hash(database), _hash(csv_root / 'historic.csv')
    output = tmp_path / 'audit' / 'freeze_20261014'

    result = freeze(database, g3, output, csv_root, frozen_at='2026-10-14T00:00:00+00:00')

    assert result['manifest_items'] == 29
    assert result['sqlite_unchanged'] and result['csv_inventory_unchanged']
    assert _hash(database) == before_db and _hash(csv_root / 'historic.csv') == before_csv
    expected = {'g4_manifest.json', 'g3_manifest.json', 'ledger_snapshot.json', 'transaction_snapshot.json',
                'allocation_snapshot.json', 'decision_snapshot.json', 'submission_snapshot.json', 'job_snapshot.json',
                'batch_snapshot.json', 'csv_inventory.json', 'freeze_evidence.json'}
    assert {path.name for path in output.iterdir()} == expected
    manifest = json.loads((output / 'g4_manifest.json').read_text(encoding='utf-8'))
    evidence = json.loads((output / 'freeze_evidence.json').read_text(encoding='utf-8'))
    assert len(manifest['items']) == len({item['transaction_id'] for item in manifest['items']}) == 29
    assert next(item for item in manifest['items'] if item['transaction_id'] == 62)['pending_status_at_freeze'] == 'PENDING'
    assert evidence['checks'] == {'manifest_items': 29, 'unique_transaction_ids': 29, 'pending_items': 29,
                                  'reserved_exported_imported_allocations': 0}
    assert evidence['sqlite_unchanged'] and evidence['csv_inventory_unchanged']
    with pytest.raises(FileExistsError):
        freeze(database, g3, output, csv_root)


def test_g4_freeze_rejects_non_pending_control_transaction_without_evidence(temp_db_conn, tmp_path):
    request_id = _request_of_29_including_62(temp_db_conn)
    temp_db_conn.execute("UPDATE review_items SET status='ACCEPTED' WHERE request_id=? AND transaction_id=62", (request_id,))
    g3 = tmp_path / 'g3_manifest.json'
    g3.write_text(json.dumps(_g3_manifest(temp_db_conn, request_id)), encoding='utf-8')
    csv_root = tmp_path / 'csv-root'
    csv_root.mkdir()
    output = tmp_path / 'audit' / 'freeze'
    with pytest.raises(ValueError, match='PENDING'):
        freeze(tmp_path / 'ledger.db', g3, output, csv_root)
    assert not output.exists()
