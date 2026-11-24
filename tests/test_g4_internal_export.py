import hashlib
import json
from pathlib import Path

import pytest

from scripts.review.g4_candidates import build
from scripts.review.g4_financial_gate import evaluate
from scripts.review.g4_freeze import freeze
from scripts.review.g4_internal_export import export
from scripts.review.g4_financial_approval import approve
from scripts.review.g4_resolution import submit
from scripts.review.service import ReviewService
from tests.test_g4_freeze import _g3_manifest, _request_of_29_including_62


def _ready_candidate(conn, tmp_path, *, blocker=False):
    request_id = _request_of_29_including_62(conn)
    g3 = tmp_path / 'g3.json'
    g3.write_text(json.dumps(_g3_manifest(conn, request_id)), encoding='utf-8')
    csv_root = tmp_path / 'source-csv'; csv_root.mkdir()
    evidence = tmp_path / 'freeze'; freeze(tmp_path / 'ledger.db', g3, evidence, csv_root)
    ReviewService(conn).import_catalog([dict(property_id='A', company='RAS', name='A', accounting_code='A', active=True)])
    submit(conn, evidence / 'g4_manifest.json', dict(submission_id='export-ready', request_id=request_id,
           request_version=1, responses=[dict(transaction_id=34, decision='ASSIGN_PROPERTY', property_id='A')]), operator='Analyst')
    decision = conn.execute('SELECT decision_id FROM g4_resolution_decisions').fetchone()[0]
    candidate = build(conn, evidence / 'g4_manifest.json', decision)['candidate_id']
    if blocker:
        allocation_id = conn.execute('SELECT id FROM allocations WHERE transaction_id=34').fetchone()[0]
        conn.execute("INSERT INTO exceptions(exception_id,allocation_id,status,reason,metadata_json) VALUES ('export-blocker',?,'PENDING','REQUIRES_VENDOR','{}')", (allocation_id,))
    return candidate, evaluate(conn, candidate)


def _operational_state(conn):
    return {table: conn.execute(f'SELECT * FROM {table} ORDER BY 1').fetchall() for table in
            ('allocations', 'export_batches', 'export_items', 'review_incremental_batch_events')}


def test_g4_internal_export_is_deterministic_idempotent_and_operationally_isolated(temp_db_conn, tmp_path):
    candidate, gate = _ready_candidate(temp_db_conn, tmp_path)
    assert gate['outcome'] == 'READY_TO_IMPORT'
    before = _operational_state(temp_db_conn)
    output = tmp_path / 'controlled-output'
    first = export(temp_db_conn, [candidate], output, responsible='Melissa Ramos Barragan', reason='Fixture-only G4.4 validation')
    path = output / (first['batch_id'] + '.csv')
    assert not first['duplicate'] and path.is_file()
    assert hashlib.sha256(path.read_bytes()).hexdigest() == first['csv_sha256']
    assert temp_db_conn.execute('SELECT count(*) FROM g4_internal_export_batches').fetchone()[0] == 1
    assert temp_db_conn.execute('SELECT count(*) FROM g4_internal_export_items').fetchone()[0] == 1
    assert temp_db_conn.execute('SELECT count(*) FROM g4_internal_export_events').fetchone()[0] == 2
    assert _operational_state(temp_db_conn) == before
    second = export(temp_db_conn, [candidate], output, responsible='Melissa Ramos Barragan', reason='Fixture-only G4.4 validation')
    assert second == dict(first, duplicate=True)
    assert temp_db_conn.execute('SELECT count(*) FROM g4_internal_export_events').fetchone()[0] == 2
    assert _operational_state(temp_db_conn) == before
    path.write_bytes(b'tampered fixture csv')
    with pytest.raises(ValueError, match='bytes do not match'):
        export(temp_db_conn, [candidate], output, responsible='Melissa Ramos Barragan', reason='Fixture-only G4.4 validation')
    assert temp_db_conn.execute('SELECT count(*) FROM g4_internal_export_events').fetchone()[0] == 2
    assert _operational_state(temp_db_conn) == before


def test_g4_internal_export_rejects_non_ready_candidate_without_output(temp_db_conn, tmp_path):
    candidate, gate = _ready_candidate(temp_db_conn, tmp_path, blocker=True)
    assert gate['outcome'] == 'REVIEW_REQUIRED'
    output = tmp_path / 'controlled-output'
    with pytest.raises(ValueError, match='READY_TO_IMPORT'):
        export(temp_db_conn, [candidate], output, responsible='Melissa Ramos Barragan', reason='Fixture-only G4.4 validation')
    assert not output.exists()
    assert temp_db_conn.execute('SELECT count(*) FROM g4_internal_export_batches').fetchone()[0] == 0


def test_g4_internal_export_rejects_post_gate_change_and_tampered_csv(temp_db_conn, tmp_path):
    candidate, gate = _ready_candidate(temp_db_conn, tmp_path)
    assert gate['outcome'] == 'READY_TO_IMPORT'
    temp_db_conn.execute("UPDATE allocations SET vendor_name='changed after gate' WHERE transaction_id=34")
    output = tmp_path / 'controlled-output'
    with pytest.raises(ValueError, match='protected facts changed'):
        export(temp_db_conn, [candidate], output, responsible='Melissa Ramos Barragan', reason='Fixture-only G4.4 validation')
    assert temp_db_conn.execute('SELECT count(*) FROM g4_internal_export_batches').fetchone()[0] == 0


def test_financial_approval_requires_materialization_and_binds_immutable_snapshot(temp_db_conn, tmp_path):
    with pytest.raises(ValueError, match='materialized'):
        approve(temp_db_conn, 'unknown', approved_by='Admin', reason='No file')
    candidate, gate = _ready_candidate(temp_db_conn, tmp_path)
    assert gate['outcome'] == 'READY_TO_IMPORT'
    batch = export(temp_db_conn, [candidate], tmp_path / 'controlled', responsible='System', reason='Materialize')
    result = approve(temp_db_conn, batch['batch_id'], approved_by='Admin', reason='Reviewed exact snapshot')
    assert result['approval_status'] == 'APPROVED'
    assert result['csv_sha256'] == batch['csv_sha256']
    assert result['selection_snapshot_hash'] == batch['selection_snapshot_hash']
    assert result['appfolio_import_authorized'] is False
    assert temp_db_conn.execute('SELECT approval_status FROM g4_financial_approval_state').fetchone() == ('APPROVED',)
    with pytest.raises(Exception):
        temp_db_conn.execute("UPDATE g4_financial_approval_events SET reason='changed'")


def test_financial_approval_rejects_tampered_materialized_bytes(temp_db_conn, tmp_path):
    candidate, _ = _ready_candidate(temp_db_conn, tmp_path)
    batch = export(temp_db_conn, [candidate], tmp_path / 'controlled', responsible='System', reason='Materialize')
    Path(batch['output_path']).write_bytes(b'changed')
    with pytest.raises(ValueError, match='bytes changed'):
        approve(temp_db_conn, batch['batch_id'], approved_by='Admin', reason='Attempt approval')
