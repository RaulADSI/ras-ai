import hashlib
import json
import sqlite3
from pathlib import Path
import pytest

from scripts.ingestion.amex_ledger_adapter import read_annotated_amex_csv
from scripts.pipeline_simulator import initialize_simulation, run_pipeline_simulation
from scripts.provenance_reconciliation import (initialize_registry, seed_pending, record_resolution,
                                               ready_for_rerun, submit_controlled_resolution, recover_run, _append_state)


def digest(value):
    return hashlib.sha256(value.encode()).hexdigest()


@pytest.fixture
def registry():
    conn = sqlite3.connect(':memory:')
    conn.execute('CREATE TABLE runs (fingerprint TEXT PRIMARY KEY, root TEXT NOT NULL, report TEXT)')
    conn.execute("INSERT INTO runs VALUES (?, 'root', NULL)", ('f'*64,))
    initialize_registry(conn)
    seed_pending(conn, 'f'*64, {'18000': 'a'*64, '93911': 'b'*64, '17684': 'c'*64}, evidence_hash=digest('historical'))
    return conn


def reconcile(conn, amount, old, current):
    record_resolution(conn, 'f'*64, amount_cents=amount, historical_provenance_hash=old,
                      status='RECONCILED', responsible='reviewer', reason='Explicit approval',
                      evidence_hash=digest(str(amount)), source_file_hash='d'*64,
                      current_row=current, current_provenance_hash='e'*64)


def test_pending_blocks_recovery_idempotently(registry):
    assert not ready_for_rerun(registry, 'f'*64)
    assert not ready_for_rerun(registry, 'f'*64)
    assert registry.execute("SELECT count(*) FROM run_recovery_events WHERE state='REQUIRES_RECONCILIATION'").fetchone()[0] == 1


def test_only_terminal_resolutions_allow_recovery(registry):
    reconcile(registry, 18000, 'a'*64, 59)
    reconcile(registry, 93911, 'b'*64, 173)
    assert not ready_for_rerun(registry, 'f'*64)
    reconcile(registry, 17684, 'c'*64, 180)
    assert ready_for_rerun(registry, 'f'*64)
    assert ready_for_rerun(registry, 'f'*64)
    assert registry.execute("SELECT count(*) FROM run_recovery_events WHERE state='READY_FOR_RERUN'").fetchone()[0] == 1


def test_reconciliation_is_append_only_and_cannot_encode_financial_changes(registry):
    reconcile(registry, 17684, 'c'*64, 180)
    with pytest.raises(ValueError, match='not pending'):
        reconcile(registry, 17684, 'c'*64, 181)
    with pytest.raises(sqlite3.IntegrityError, match='immutable'):
        registry.execute("UPDATE provenance_reconciliations SET amount_cents=1")
    columns = {row[1] for row in registry.execute('PRAGMA table_info(provenance_reconciliations)')}
    assert not {'date', 'vendor_name', 'gl_account', 'company', 'classification', 'fractions'} & columns


def test_obsolete_has_no_current_identity(registry):
    with pytest.raises(ValueError, match='cannot point'):
        record_resolution(registry, 'f'*64, amount_cents=18000, historical_provenance_hash='a'*64,
                          status='OBSOLETE', responsible='reviewer', reason='Removed', evidence_hash=digest('x'),
                          current_row=59)


def test_ace_date_exception_is_carried_as_immutable_evidence(registry):
    ace_exception = digest('invoice 81716; USD 176.84; accepted seven-day date discrepancy')
    record_resolution(registry, 'f'*64, amount_cents=17684, historical_provenance_hash='c'*64,
                      status='RECONCILED', responsible='reviewer', reason='ACE evidence approved',
                      evidence_hash=ace_exception, source_file_hash='d'*64,
                      current_row=180, current_provenance_hash='e'*64)
    assert registry.execute("SELECT evidence_hash FROM provenance_reconciliations WHERE status='RECONCILED'").fetchone() == (ace_exception,)
    with pytest.raises(sqlite3.IntegrityError, match='immutable'):
        registry.execute("UPDATE provenance_reconciliations SET evidence_hash=?", (digest('recomputed'),))


@pytest.fixture
def controlled_gate(tmp_path):
    source = tmp_path / 'amex.csv'
    source.write_text(',,,,Company,GL,,,\n8/3/2026,MERCHANT A,HOLDER,180,RAS,,,,\n7/28/2026,MERCHANT B,HOLDER,939.11,RAS,,,,\n8/11/2026,MERCHANT C,HOLDER,176.84,RAS,,,,\n', encoding='utf-8')
    raw = read_annotated_amex_csv(source, account_ref='AMEX', currency='USD')
    file_hash = hashlib.sha256(source.read_bytes()).hexdigest()
    historical = [('a'*64, 18000), ('b'*64, 93911), ('c'*64, 17684)]
    report = {'source_audit': {'file_hash': file_hash}, 'confirmations': [
        {'historical_provenance': old, 'amount_cents': amount, 'source_row': rec['row_number'],
         'current_provenance': rec['provenance_hash']} for (old, amount), rec in zip(historical, raw['records'])]}
    forensic = tmp_path / 'forensic.json'; forensic.write_text(json.dumps(report), encoding='utf-8')
    conn = sqlite3.connect(':memory:'); conn.execute('CREATE TABLE runs (fingerprint TEXT PRIMARY KEY, root TEXT NOT NULL, report TEXT)')
    conn.execute('INSERT INTO runs VALUES (?,?,NULL)', ('f'*64, 'fixture-root'))
    conn.execute("INSERT INTO runs VALUES ('f'*64,'root',NULL)"); initialize_registry(conn)
    seed_pending(conn, 'f'*64, {str(amount): old for old, amount in historical}, evidence_hash=digest('history'))
    return conn, source, forensic, file_hash, raw['records']


def _payload(conn, old, source_hash, record):
    request_id = conn.execute("SELECT historical_decision FROM provenance_reconciliations WHERE historical_provenance_hash=?", (old,)).fetchone()[0]
    return {'request_id': request_id, 'decision': 'RECONCILED', 'responsible': 'test reviewer', 'reason': 'verified',
            'approved_current_evidence': {'source_file_hash': source_hash, 'row': record['row_number'],
                                          'current_provenance_hash': record['provenance_hash']}}


def test_controlled_gate_happy_path_is_append_only_and_idempotent(controlled_gate):
    conn, source, forensic, source_hash, records = controlled_gate
    for old, record in zip(('a'*64, 'b'*64, 'c'*64), records):
        submit_controlled_resolution(conn, 'f'*64, _payload(conn, old, source_hash, record), source_path=source, forensic_report_path=forensic)
    assert ready_for_rerun(conn, 'f'*64) and ready_for_rerun(conn, 'f'*64)
    assert conn.execute("SELECT count(*) FROM run_recovery_events WHERE state='READY_FOR_RERUN'").fetchone()[0] == 1
    assert conn.execute("SELECT count(*) FROM provenance_reconciliations WHERE status='PENDING'").fetchone()[0] == 3
    assert conn.execute("SELECT count(*) FROM provenance_reconciliations WHERE status='RECONCILED'").fetchone()[0] == 3


@pytest.mark.parametrize('tamper', ['hash', 'row', 'provenance', 'request', 'contract'])
def test_controlled_gate_rejects_atomically(controlled_gate, tamper):
    conn, source, forensic, source_hash, records = controlled_gate
    payload = _payload(conn, 'a'*64, source_hash, records[0])
    if tamper == 'hash': payload['approved_current_evidence']['source_file_hash'] = '0'*64
    elif tamper == 'row': payload['approved_current_evidence']['row'] = 99
    elif tamper == 'provenance': payload['approved_current_evidence']['current_provenance_hash'] = '0'*64
    elif tamper == 'request': payload['request_id'] = '0'*64
    else: payload['amount_cents'] = 18000
    with pytest.raises((ValueError, TypeError)):
        submit_controlled_resolution(conn, 'f'*64, payload, source_path=source, forensic_report_path=forensic)
    assert conn.execute("SELECT count(*) FROM provenance_reconciliations WHERE status='RECONCILED'").fetchone()[0] == 0
    assert not ready_for_rerun(conn, 'f'*64)


def test_recover_run_is_gated_retryable_and_idempotent(registry):
    calls = []
    with pytest.raises(ValueError, match='not ready'):
        recover_run(registry, 'f'*64, lambda root: calls.append(root))
    _append_state(registry, 'f'*64, 'READY_FOR_RERUN', 'test', 'approved')
    def fail(root):
        calls.append(root); raise RuntimeError('boom')
    with pytest.raises(RuntimeError):
        recover_run(registry, 'f'*64, fail)
    assert registry.execute("SELECT report FROM runs WHERE fingerprint=?", ('f'*64,)).fetchone()[0] is None
    result = recover_run(registry, 'f'*64, lambda root: {'batch': 'one', 'root': root})
    assert result['batch'] == 'one' and result['root'] == 'root'
    assert recover_run(registry, 'f'*64, lambda root: (_ for _ in ()).throw(AssertionError('rerun'))) == result
    assert registry.execute("SELECT count(*) FROM run_recovery_events WHERE state='COMPLETED'").fetchone()[0] == 1


def test_recover_run_missing_does_not_create_state(registry):
    with pytest.raises(ValueError, match='does not exist'):
        recover_run(registry, 'missing', lambda root: {})
    assert registry.execute("SELECT count(*) FROM runs").fetchone()[0] == 1


def test_isolated_amex_rerun_integration_reuses_root_and_batch_once(tmp_path):
    root = initialize_simulation(tmp_path / 'existing-run')
    reg = sqlite3.connect(':memory:')
    reg.execute('CREATE TABLE runs (fingerprint TEXT PRIMARY KEY, root TEXT NOT NULL, report TEXT)')
    reg.execute("INSERT INTO runs VALUES (?,?,NULL)", ('r'*64, str(root))); initialize_registry(reg)
    _append_state(reg, 'r'*64, 'READY_FOR_RERUN', 'test', 'all resolutions terminal')
    source_hash = 'a'*64
    def rerun(received_root):
        assert Path(received_root) == root
        return run_pipeline_simulation(root/'ledger.db',
            [dict(bank_id='AMEX',account_ref='AMEX',bank_reference='',amount_str='50.00',currency='USD',original_date='2026-08-12',file_hash=source_hash,sheet_name='CSV',row_number=2)], [],
            {1:dict(property_code='P1',vendor_name='Vendor',gl_account='6435',cash_account='1170',description='fixture')},
            root/'inbox',root/'processed',root/'failed',root/'exports')
    report = recover_run(reg, 'r'*64, rerun)
    assert report['coverage_audit']['valid']
    assert report['allocations_state']['READY_TO_IMPORT'] == 1
    batch = Path(report['export']['batches'][0]['file_path'])
    assert batch.is_file() and hashlib.sha256(batch.read_bytes()).hexdigest()
    persisted_contract = json.loads(json.dumps(report, sort_keys=True, ensure_ascii=False))
    assert recover_run(reg, 'r'*64, lambda _: pytest.fail('second rerun')) == persisted_contract
    assert len(list((root/'exports').glob('*.csv'))) == 1


def test_full_fixture_resolution_gate_then_recovery(controlled_gate):
    conn, source, forensic, source_hash, records = controlled_gate
    for old, record in zip(('a'*64, 'b'*64, 'c'*64), records):
        submit_controlled_resolution(conn, 'f'*64, _payload(conn, old, source_hash, record), source_path=source, forensic_report_path=forensic)
    latest = dict(conn.execute("SELECT historical_decision,status FROM provenance_reconciliations WHERE fingerprint=? ORDER BY event_id", ('f'*64,)))
    assert set(latest.values()) == {'RECONCILED'}
    assert ready_for_rerun(conn, 'f'*64)
    calls=[]
    def rerun(root): calls.append(root); return {'batch_id':'fixture-batch','coverage':True}
    assert recover_run(conn, 'f'*64, rerun)['coverage']
    assert recover_run(conn, 'f'*64, lambda _: pytest.fail('rerun repeated'))['batch_id'] == 'fixture-batch'
    assert calls == ['fixture-root']
