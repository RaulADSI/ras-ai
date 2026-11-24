"""WAL capture tests coordinated by generator checkpoints, never sleeps."""
import json
import sqlite3
from pathlib import Path

import pytest

from scripts.review import september_exception_baseline as baseline


def _inputs(monkeypatch):
    monkeypatch.setattr(baseline, 'read_amex_activity_csv', lambda _: {
        'records': [{'original_date': '2026-09-01'}] * 51,
        'contexts': [{'company': '', 'provenance_hash': f'{i:064x}'} for i in range(51)],
        'exceptions': [], 'audit': {'complete_amount_control': True},
    })
    monkeypatch.setattr(baseline, 'read_appfolio_ledger', lambda _: {
        'invoices': [{'bill_date': '2026-09-02'}], 'other_accounts': [], 'invalid_rows': [],
    })


def _wal_source(path):
    writer = sqlite3.connect(path)
    assert writer.execute('PRAGMA journal_mode=WAL').fetchone()[0].lower() == 'wal'
    writer.execute('CREATE TABLE facts(id INTEGER PRIMARY KEY, value TEXT)')
    writer.execute("INSERT INTO facts(value) VALUES ('main')")
    writer.commit()
    writer.execute("UPDATE facts SET value='wal-committed' WHERE id=1")
    writer.commit()
    assert Path(str(path) + '-wal').exists()
    return writer


def test_wal_backup_captures_committed_wal_state(tmp_path, monkeypatch):
    _inputs(monkeypatch)
    prod, isolated = tmp_path / 'prod', tmp_path / 'isolated'
    prod.mkdir(); isolated.mkdir()
    source = prod / 'ledger.db'; writer = _wal_source(source)
    statement, appfolio = prod / 'amex.csv', prod / 'appfolio.csv'
    statement.write_text('amex'); appfolio.write_text('appfolio')
    try:
        baseline.create(source, statement, appfolio, isolated / 'baseline')
    finally:
        writer.close()
    copied = sqlite3.connect(isolated / 'baseline' / 'baseline.db')
    try:
        assert copied.execute('SELECT value FROM facts').fetchone()[0] == 'wal-committed'
        assert copied.execute('PRAGMA integrity_check').fetchone()[0] == 'ok'
    finally:
        copied.close()


def test_wal_mutation_at_checkpoint_rejects_and_cleans_up(tmp_path, monkeypatch):
    _inputs(monkeypatch)
    prod, isolated = tmp_path / 'prod', tmp_path / 'isolated'
    prod.mkdir(); isolated.mkdir()
    source = prod / 'ledger.db'; writer = _wal_source(source)
    statement, appfolio = prod / 'amex.csv', prod / 'appfolio.csv'
    statement.write_text('amex'); appfolio.write_text('appfolio')
    def checkpoint(stage, _):
        if stage == 'after_source_before_backup':
            writer.execute("UPDATE facts SET value='wal-mutated' WHERE id=1")
            writer.commit()
    try:
        with pytest.raises(ValueError, match='Unstable'):
            baseline.create(source, statement, appfolio, isolated / 'baseline', checkpoint=checkpoint)
    finally:
        writer.close()
    assert not (isolated / 'baseline').exists()
    assert not (isolated / 'baseline.lock').exists()
    assert not list(isolated.glob('baseline.*'))
