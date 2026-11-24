import json

from scripts.review.g4_operational_baseline import capture


def test_g4_baseline_includes_internal_export_evidence_tables_when_migrated(temp_db_conn, tmp_path):
    csv_root = tmp_path / 'csv'; csv_root.mkdir()
    (csv_root / 'existing.csv').write_text('x\n', encoding='utf-8')
    output = tmp_path / 'baseline'
    result = capture(tmp_path / 'ledger.db', output, csv_root)
    snapshot = json.loads((output / 'ledger_snapshot.json').read_text(encoding='utf-8'))
    assert result['sqlite_integrity'] == 'ok'
    assert set(('g4_internal_export_batches','g4_internal_export_items','g4_internal_export_events')) <= set(snapshot)
    assert all(snapshot[name] == [] for name in ('g4_internal_export_batches','g4_internal_export_items','g4_internal_export_events'))
