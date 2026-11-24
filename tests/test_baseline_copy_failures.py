"""Synthetic negative fidelity tests; no financial modules are imported."""
import sqlite3
import pytest
from scripts.review import september_exception_baseline as baseline


def _inputs(monkeypatch):
    monkeypatch.setattr(baseline, 'read_amex_activity_csv', lambda _: {
        'records': [{'original_date': '2026-09-01'}] * 51,
        'contexts': [{'company': '', 'provenance_hash': f'{n:064x}'} for n in range(51)],
        'exceptions': [], 'audit': {'complete_amount_control': True}})
    monkeypatch.setattr(baseline, 'read_appfolio_ledger', lambda _: {
        'invoices': [{'bill_date': '2026-09-02'}], 'other_accounts': [], 'invalid_rows': []})


def _paths(tmp_path):
    prod, isolated = tmp_path/'prod', tmp_path/'isolated'; prod.mkdir(); isolated.mkdir()
    source, statement, appfolio = prod/'source.db', prod/'amex.csv', prod/'appfolio.csv'
    conn = sqlite3.connect(source); conn.execute('create table facts(id integer primary key, value text)'); conn.execute("insert into facts values(1,'x')"); conn.commit(); conn.close()
    statement.write_text('amex'); appfolio.write_text('appfolio')
    return source, statement, appfolio, isolated/'baseline', isolated


def _assert_clean(destination, isolated):
    assert not destination.exists()
    assert not (isolated/(destination.name + '.lock')).exists()
    assert not list(isolated.glob(destination.name + '.*'))


def test_invalid_non_sqlite_source_rejects_without_publication(tmp_path, monkeypatch):
    _inputs(monkeypatch); source, statement, appfolio, destination, isolated = _paths(tmp_path)
    source.write_bytes(b'not sqlite')
    with pytest.raises(sqlite3.DatabaseError):
        baseline.create(source, statement, appfolio, destination)
    _assert_clean(destination, isolated)


def test_schema_difference_in_backup_is_rejected_and_cleaned(tmp_path, monkeypatch):
    _inputs(monkeypatch); source, statement, appfolio, destination, isolated = _paths(tmp_path)
    original, calls = baseline.logical_snapshot, {'n': 0}
    def changed(conn):
        calls['n'] += 1
        if calls['n'] == 3:  # copied database snapshot after source pre/post snapshots
            path = conn.execute('pragma database_list').fetchone()[2]
            writer = sqlite3.connect(path); writer.execute('create index altered on facts(value)'); writer.commit(); writer.close()
        return original(conn)
    monkeypatch.setattr(baseline, 'logical_snapshot', changed)
    with pytest.raises(ValueError, match='Unstable'):
        baseline.create(source, statement, appfolio, destination)
    _assert_clean(destination, isolated)


def test_corrupt_backup_is_rejected_and_cleaned(tmp_path, monkeypatch):
    _inputs(monkeypatch); source, statement, appfolio, destination, isolated = _paths(tmp_path)
    def checkpoint(stage, _):
        if stage == 'after_backup_before_source_after':
            temp = next(path for path in isolated.glob('baseline.*') if path.is_dir() and path.name != 'baseline.lock')
            with (temp/'baseline.db').open('r+b') as stream: stream.write(b'broken sqlite header')
    with pytest.raises(sqlite3.DatabaseError):
        baseline.create(source, statement, appfolio, destination, checkpoint=checkpoint)
    _assert_clean(destination, isolated)
