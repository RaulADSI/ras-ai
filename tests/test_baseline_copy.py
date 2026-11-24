"""Contract tests written before stability hardening of the baseline generator."""
import sqlite3
import pytest

from scripts.review import september_exception_baseline as baseline


def _source(path):
    conn = sqlite3.connect(path)
    conn.execute('CREATE TABLE facts(id INTEGER PRIMARY KEY, value TEXT)')
    conn.executemany('INSERT INTO facts(value) VALUES(?)', [('before',), ('unchanged',)])
    conn.commit()
    conn.close()


def _inputs(monkeypatch):
    records = [{'original_date': '2026-09-01'}] * 51
    contexts = [{'company': '', 'provenance_hash': f'{index:064x}'} for index in range(51)]
    monkeypatch.setattr(baseline, 'read_amex_activity_csv', lambda _: {
        'records': records, 'contexts': contexts, 'exceptions': [], 'audit': {'complete_amount_control': True},
    })
    monkeypatch.setattr(baseline, 'read_appfolio_ledger', lambda _: {
        'invoices': [{'bill_date': '2026-09-02'}], 'other_accounts': [], 'invalid_rows': [],
    })


def test_rejects_coordinated_same_count_mutation_during_capture(tmp_path, monkeypatch):
    """A synchronization hook changes one value after source snapshot, before backup."""
    _inputs(monkeypatch)
    prod, isolated = tmp_path / 'prod', tmp_path / 'isolated'
    prod.mkdir(); isolated.mkdir()
    source, statement, appfolio = prod / 'ledger.db', prod / 'amex.csv', prod / 'appfolio.csv'
    _source(source); statement.write_text('statement'); appfolio.write_text('appfolio')
    def checkpoint(stage, _):
        if stage == 'after_source_before_backup':
            writer = sqlite3.connect(source)
            writer.execute("UPDATE facts SET value='mutated' WHERE id=1")
            writer.commit(); writer.close()
    with pytest.raises(ValueError, match='Unstable'):
        baseline.create(source, statement, appfolio, isolated / 'baseline', checkpoint=checkpoint)
    assert not (isolated / 'baseline').exists()
    assert not (isolated / 'baseline.lock').exists()
