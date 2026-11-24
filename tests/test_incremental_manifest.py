import json
import sqlite3

import pytest

from scripts.review.incremental_manifest import create, freeze, verify


def fixture_conn():
    conn = sqlite3.connect(":memory:")
    conn.executescript("""
        CREATE TABLE review_requests (request_id TEXT PRIMARY KEY, company TEXT, currency TEXT, status TEXT, version INTEGER);
        CREATE TABLE review_items (item_id TEXT, request_id TEXT, transaction_id INTEGER, status TEXT, snapshot_json TEXT);
        CREATE TABLE transaction_provenance (transaction_id INTEGER, provenance_hash TEXT);
    """)
    conn.execute("INSERT INTO review_requests VALUES ('r1','RAS','USD','PARTIALLY_SUBMITTED',2)")
    for tx, status in [(1, 'PENDING'), (2, 'PROCESSED'), (3, 'PENDING')]:
        conn.execute("INSERT INTO review_items VALUES (?,?,?,?,?)", (f'i{tx}', 'r1', tx, status, json.dumps({'tx': tx})))
        conn.execute("INSERT INTO transaction_provenance VALUES (?,?)", (tx, f'{tx:064x}'))
    conn.commit()
    return conn


def source_manifest():
    return {'request_id': 'r1', 'items': [
        {'transaction_id': tx, 'historical_provenance': f'{tx:064x}', 'source_row': tx + 10,
         'amount_cents': tx * 100, 'company': 'RAS'} for tx in (1, 2, 3)
    ]}


def test_freeze_only_includes_current_pending_and_seals_hash():
    manifest = freeze(source_manifest(), fixture_conn(), frozen_at='2026-10-08T17:00:00+00:00')
    result = verify(manifest)
    assert result['transaction_ids'] == [1, 3]
    assert manifest['excluded_non_pending'] == [{'transaction_id': 2, 'status_at_freeze': 'PROCESSED'}]
    assert manifest['pending_item_count'] == 2


def test_verify_rejects_tampering():
    manifest = freeze(source_manifest(), fixture_conn(), frozen_at='2026-10-08T17:00:00+00:00')
    manifest['items'][0]['amount_cents'] = 999
    with pytest.raises(ValueError, match='hash mismatch'):
        verify(manifest)


def test_create_never_overwrites_a_frozen_output(tmp_path):
    conn = fixture_conn()
    database = tmp_path / 'ledger.db'
    target = sqlite3.connect(database)
    conn.backup(target)
    target.close()
    source = tmp_path / 'source.json'
    source.write_text(json.dumps(source_manifest()), encoding='utf-8')
    output = tmp_path / 'incremental.json'
    create(database, source, output, frozen_at='2026-10-08T17:00:00+00:00')
    with pytest.raises(FileExistsError):
        create(database, source, output, frozen_at='2026-10-08T17:00:00+00:00')
