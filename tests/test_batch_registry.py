import sqlite3
import pytest
from scripts import batch_registry as br


def _d(h, date, cents, merchant):
    return dict(provenance_hash=h, date=date, amount_cents=cents, merchant_original=merchant)


def test_content_key_ignores_file_bytes_and_counts_identical_charges():
    a = [_d('h1', '2026-08-07', 6409, 'THE HOME DEPOT      HIALEAH   FL'), _d('h2', '2026-08-07', 6409, 'THE HOME DEPOT HIALEAH FL')]
    b = [_d('x1', '2026-08-07', 6409, 'the home depot hialeah fl'), _d('x2', '2026-08-07', 6409, 'THE HOME DEPOT HIALEAH FL')]
    ka, kb = br.content_keys(a), br.content_keys(b)
    assert ka['h1'] != ka['h2']
    assert [ka['h1'], ka['h2']] == [kb['x1'], kb['x2']]


def test_guard_blocks_transactions_exported_from_another_statement():
    exported = [_d('old', '2026-08-03', 18000, 'MIAMI INF')]
    history = {br.content_keys(exported)['old']: dict(batch_id='batch_1')}
    with pytest.raises(br.BatchBlocked, match='ya se exportaron'):
        br.guard_duplicates({'details': [_d('new', '2026-08-03', 18000, 'MIAMI  INF'), _d('n2', '2026-08-04', 1, 'X')]}, history)
    br.guard_duplicates({'details': [_d('n2', '2026-08-04', 1, 'X')]}, history)


def test_period_and_overlap_rules(tmp_path):
    conn = sqlite3.connect(':memory:', isolation_level=None)
    conn.execute('CREATE TABLE runs (fingerprint TEXT PRIMARY KEY, root TEXT NOT NULL, report TEXT)')
    br.initialize(conn)
    assert br.statement_period([{'original_date': '2026-09-15'}, {'original_date': '2026-08-16'}]) == ('2026-08-16', '2026-09-15')
    conn.execute("""INSERT INTO statement_batches (fingerprint,statement_sha256,period_start,period_end,root,status,created_at)
                    VALUES ('p','s1','2026-07-01','2026-08-14',?,'PENDING','t')""", (str(tmp_path),))
    br.check_new_statement(conn, fingerprint='n', statement_sha256='s2', period=('2026-08-16', '2026-09-15'))
    with pytest.raises(br.BatchBlocked, match='superpone'):
        br.check_new_statement(conn, fingerprint='n', statement_sha256='s2', period=('2026-08-14', '2026-09-15'))


def test_remove_temporaries_refuses_paths_outside_state(tmp_path):
    outside = tmp_path / 'elsewhere' / 'fp'; outside.mkdir(parents=True)
    with pytest.raises(br.BatchBlocked):
        br.remove_temporaries([{'fingerprint': 'fp', 'temporary_root': str(outside)}], tmp_path / 'state')
    assert outside.exists()


def test_archive_keeps_latest_import_state(tmp_path):
    state = tmp_path / 'state'; root = state / 'fp'; root.mkdir(parents=True)
    led = sqlite3.connect(root / 'ledger.db')
    led.executescript("""CREATE TABLE export_items (batch_id TEXT, allocation_id INTEGER, delivery_state TEXT, appfolio_reference TEXT);
                         INSERT INTO export_items VALUES ('b1', 1, 'IMPORTED', 'AF-77');""")
    led.commit(); led.close()
    conn = sqlite3.connect(':memory:', isolation_level=None)
    conn.execute('CREATE TABLE runs (fingerprint TEXT PRIMARY KEY, root TEXT NOT NULL, report TEXT)')
    br.initialize(conn)
    conn.execute("INSERT INTO runs VALUES ('fp', ?, '{}')", (str(root),))
    conn.execute("INSERT INTO statement_batches (fingerprint,root,status,created_at) VALUES ('fp',?,'ACTIVE','t')", (str(root),))
    conn.execute("INSERT INTO exported_lines VALUES ('fp','b1',1,'k','s','p','2026-08-01',100,'M','EXPORTED',NULL,'t')")
    archived = br.supersede_previous(conn, fingerprint='new', state_dir=state)
    assert conn.execute('SELECT delivery_state, appfolio_reference FROM exported_lines').fetchone() == ('IMPORTED', 'AF-77')
    assert archived[0]['delivery_states'] == {'IMPORTED': 1}
    assert root.exists()
    br.remove_temporaries(archived, state)
    assert not root.exists()
    assert (state / 'history' / 'fp' / 'manifest.json').exists()
