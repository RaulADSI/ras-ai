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


def _plan(*details):
    plan = {'details': [], 'records': [], 'excluded': [], 'netting': [],
            'summary': {'source_total_cents': sum(d['amount_cents'] for d in details)}}
    contexts = {}
    for d in details:
        d = dict(d, row_number=d.get('row_number', 1), fractions=[{'amount_cents': d['amount_cents']}], flags=[])
        plan['details'].append(d)
        plan['records'].append({'provenance_hash': d['provenance_hash'], 'original_date': d['date']})
        contexts[d['provenance_hash']] = {'merchant': d['merchant_original']}
    return plan, contexts


def _pending(*details):
    groups = {}
    for d in details:
        groups.setdefault(br._base_key(d), []).append({'fingerprint': 'julago', 'row_number': 34})
    return groups


def test_same_day_different_purchases_are_not_shared():
    pending = _pending(_d('p1', '2026-08-16', 18500, 'STARLINK INTERNET HAWTHORNE CA'))
    plan, ctx = _plan(_d('s1', '2026-08-16', 6682, 'AMAZON.COM*5A8N26ET1AMZN.COM/BILL WA'))
    assert br.separate_shared(plan, ctx, pending) == []
    assert [d['provenance_hash'] for d in plan['details']] == ['s1'] and plan['excluded'] == []


def test_repeated_transaction_is_set_aside_and_identified():
    pending = _pending(_d('p1', '2026-08-16', 6409, 'THE HOME DEPOT HIALEAH FL'))
    plan, ctx = _plan(_d('s1', '2026-08-16', 6409, 'THE HOME DEPOT      HIALEAH   FL'), _d('s2', '2026-08-20', 1000, 'ACE'))
    affected = br.separate_shared(plan, ctx, pending)
    assert [(a['provenance_hash'], a['reason']) for a in affected] == [('s1', 'SHARED_WITH_PENDING_BATCH')]
    assert [d['provenance_hash'] for d in plan['details']] == ['s2']
    assert plan['excluded'][0]['reason'] == 'SHARED_WITH_PENDING_BATCH' and plan['excluded'][0]['pending_batches'] == ['julago']
    assert plan['summary']['control_valid']


def test_identical_purchase_with_different_counts_is_ambiguous():
    pending = _pending(_d('p1', '2026-08-16', 3999, 'AMAZON.COM'))
    plan, ctx = _plan(_d('s1', '2026-08-16', 3999, 'AMAZON.COM'), _d('s2', '2026-08-16', 3999, 'AMAZON.COM'))
    affected = br.separate_shared(plan, ctx, pending)
    assert {a['provenance_hash'] for a in affected} == {'s1', 's2'}
    assert {a['reason'] for a in affected} == {'AMBIGUOUS_SHARED_WITH_PENDING_BATCH'}
    assert plan['details'] == [] and len(plan['excluded']) == 2 and plan['summary']['control_valid']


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
