import json
import sqlite3
import pytest
from scripts import approved_pipeline as pipeline

EMPTY_DECISIONS = '{"schema_version":2,"decisions":[]}'


def _setup(tmp_path, monkeypatch, period=('2026-08-01', '2026-08-31')):
    raw = tmp_path/'raw'; raw.mkdir(exist_ok=True)
    (raw/'amex.csv').write_text('source')
    monkeypatch.setattr(pipeline, 'AMEX_RAW_DIR', raw)
    for name in ('VENDOR_LEDGER', 'MAPPING_RULES', 'ENTITY_DICTIONARY'):
        p = tmp_path/name; p.write_text('data'); monkeypatch.setattr(pipeline, name, p)
    (tmp_path/'confirmed_amex_decisions.v2.json').write_text(EMPTY_DECISIONS)
    monkeypatch.setattr(pipeline, 'MASTER_DIR', tmp_path)
    periods = {'value': period}
    monkeypatch.setattr(pipeline, '_statement_period', lambda path: periods['value'])
    monkeypatch.setattr(pipeline, '_publish', lambda report, root: report)
    monkeypatch.setattr(pipeline, '_precheck', lambda *a: None)
    return raw, periods


def _batches(tmp_path):
    conn = sqlite3.connect(tmp_path/'state'/'runs.db')
    try:
        return conn.execute('SELECT statement_name,status,period_start,history_dir FROM statement_batches ORDER BY created_at, rowid').fetchall()
    finally:
        conn.close()


def test_repeat_reuses_batch_and_changed_decisions_for_same_statement_are_blocked(tmp_path, monkeypatch):
    _setup(tmp_path, monkeypatch)
    calls = []
    def execute(*args, **kwargs):
        calls.append(1)
        # The batch really exported: a same-statement reprocess must stay blocked.
        db = sqlite3.connect(args[0]/'ledger.db')
        db.executescript("CREATE TABLE transactions(id INTEGER, provenance_hash TEXT);"
                         "CREATE TABLE allocations(id INTEGER, transaction_id INTEGER, amount_cents INTEGER);"
                         "CREATE TABLE export_items(id INTEGER, batch_id TEXT, allocation_id INTEGER, delivery_state TEXT, appfolio_reference TEXT);"
                         "INSERT INTO transactions VALUES (1,'p1'); INSERT INTO allocations VALUES (1,1,500);"
                         "INSERT INTO export_items VALUES (1,'same-batch',1,'RESERVED',NULL);")
        db.commit(); db.close()
        (args[0]/'business_plan.json').write_text(json.dumps({'details': [dict(provenance_hash='p1', date='2026-08-05', amount_cents=500,
                                                                               merchant_original='SHOP', account_ref='AMEX')]}))
        return {'export': {'batches': [{'batch_id': 'same-batch'}]}}
    monkeypatch.setattr(pipeline, '_execute', execute)
    first = pipeline.run_approved_pipeline(tmp_path/'state')
    second = pipeline.run_approved_pipeline(tmp_path/'state')
    assert len(calls) == 1
    assert first['export'] == second['export']
    assert second['reused_existing_batch']
    (tmp_path/'confirmed_amex_decisions.v2.json').write_text('{"schema_version":2,"decisions":[],"note":"x"}')
    with pytest.raises(ValueError, match='archivos cambiaron'):
        pipeline.run_approved_pipeline(tmp_path/'state')
    assert len(calls) == 1


def test_new_statement_archives_previous_with_minimal_history(tmp_path, monkeypatch):
    raw, periods = _setup(tmp_path, monkeypatch)
    monkeypatch.setattr(pipeline, '_execute', lambda *a, **k: {'export': {'batches': []}})
    first = pipeline.run_approved_pipeline(tmp_path/'state')
    old_root = next(p for p in (tmp_path/'state').iterdir() if p.is_dir() and p.name != 'history')
    (raw/'amex.csv').write_text('next month statement')
    periods['value'] = ('2026-09-01', '2026-09-30')
    second = pipeline.run_approved_pipeline(tmp_path/'state')
    assert second['superseded_batches'] == [old_root.name]
    assert not old_root.exists()
    rows = _batches(tmp_path)
    assert [r[1] for r in rows] == ['ARCHIVED', 'ACTIVE']
    history = tmp_path/'state'/'history'/old_root.name
    manifest = json.loads((history/'manifest.json').read_text(encoding='utf-8'))
    kept = {k['file'] for k in manifest['kept']}
    assert {'statement_amex.csv', 'confirmed_amex_decisions.v2.json'} <= kept
    assert (history/'statement_amex.csv').read_text() == 'source'
    assert manifest['archived_at']


def test_resending_archived_statement_does_not_regenerate(tmp_path, monkeypatch):
    raw, periods = _setup(tmp_path, monkeypatch)
    calls = []
    def execute(*a, **k):
        calls.append(1)
        return {'export': {'batches': []}}
    monkeypatch.setattr(pipeline, '_execute', execute)
    pipeline.run_approved_pipeline(tmp_path/'state')
    (raw/'amex.csv').write_text('september'); periods['value'] = ('2026-09-01', '2026-09-30')
    pipeline.run_approved_pipeline(tmp_path/'state')
    (raw/'amex.csv').write_text('source'); periods['value'] = ('2026-08-01', '2026-08-31')
    with pytest.raises(ValueError, match='ya fue procesado y archivado'):
        pipeline.run_approved_pipeline(tmp_path/'state')
    assert len(calls) == 2


def test_batch_with_pendings_is_kept_when_new_statement_arrives(tmp_path, monkeypatch):
    raw, periods = _setup(tmp_path, monkeypatch)
    def pending_execute(root, *a, **k):
        (root/'business_plan.json').write_text(json.dumps({'details': []}))
        return {'export': {'batches': []}, 'totals_by_state': {'REVIEW_REQUIRED': 501840}, 'allocations_state': {'REVIEW_REQUIRED': 33}}
    monkeypatch.setattr(pipeline, '_execute', pending_execute)
    pipeline.run_approved_pipeline(tmp_path/'state')
    pending_root = next(p for p in (tmp_path/'state').iterdir() if p.is_dir() and p.name != 'history')
    (raw/'amex.csv').write_text('september'); periods['value'] = ('2026-09-01', '2026-09-30')
    monkeypatch.setattr(pipeline, '_execute', lambda *a, **k: {'export': {'batches': []}})
    pipeline.run_approved_pipeline(tmp_path/'state')
    assert pending_root.exists()
    rows = _batches(tmp_path)
    assert [(r[1]) for r in rows] == ['PENDING', 'ACTIVE']


def test_failed_run_cannot_create_second_batch(tmp_path, monkeypatch):
    _setup(tmp_path, monkeypatch)
    def fail(*args, **kwargs): raise RuntimeError('interrupted')
    monkeypatch.setattr(pipeline, '_execute', fail)
    with pytest.raises(RuntimeError): pipeline.run_approved_pipeline(tmp_path/'state')
    with pytest.raises(ValueError, match='interrumpida'):
        pipeline.run_approved_pipeline(tmp_path/'state')


def test_failed_attempt_without_exports_does_not_block_new_statement(tmp_path, monkeypatch):
    raw, periods = _setup(tmp_path, monkeypatch)
    def fail(*args, **kwargs): raise RuntimeError('interrupted')
    monkeypatch.setattr(pipeline, '_execute', fail)
    with pytest.raises(RuntimeError): pipeline.run_approved_pipeline(tmp_path/'state')
    (raw/'amex.csv').write_text('september'); periods['value'] = ('2026-09-01', '2026-09-30')
    monkeypatch.setattr(pipeline, '_execute', lambda *a, **k: {'export': {'batches': []}})
    pipeline.run_approved_pipeline(tmp_path/'state')
    assert [r[1] for r in _batches(tmp_path)] == ['FAILED', 'ACTIVE']


def test_precheck_block_does_not_leave_interrupted_run(tmp_path, monkeypatch):
    _setup(tmp_path, monkeypatch)
    def blocked(*a): raise ValueError('ya se exportaron')
    monkeypatch.setattr(pipeline, '_precheck', blocked)
    monkeypatch.setattr(pipeline, '_execute', lambda *a, **k: pytest.fail('no debe ejecutar'))
    for _ in range(2):
        with pytest.raises(ValueError, match='ya se exportaron'):
            pipeline.run_approved_pipeline(tmp_path/'state')
    assert _batches(tmp_path) == []
