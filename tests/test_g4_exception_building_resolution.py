from scripts.ingestion.amex_ledger_adapter import read_amex_activity_csv
from scripts.persistence.ledger import Ledger
from scripts.review.g4_exception_building_resolution import catalog_content_hash, equal_distribution, record_resolution, register_catalog
from scripts.review.g4_exception_workflow import create_workflow, detect


def _catalog():
    value = dict(catalog_id='RENTIFY_BUILDINGS', catalog_version=1, status='ACTIVE', effective_from_utc='2026-10-26T00:00:00Z', effective_to_utc=None,
                 properties=[dict(property_id='381-SHARAR', property_name='381 Sharar', buildings=[
                     dict(building_id='381-A', building_name='Building A'), dict(building_id='381-B', building_name='Building B'),
                     dict(building_id='381-C', building_name='Building C'), dict(building_id='381-D', building_name='Building D')])],
                 approval=dict(authority='Accounting Rentify', approved_by='Melissa Ramos Barragan', approved_at_utc='2026-10-26T00:00:00Z',
                               approval_reference='audit/g4.5/buildings-v1.json', approval_evidence_sha256='a' * 64, approved_content_hash=''))
    value['approval']['approved_content_hash'] = catalog_content_hash(value); return value


def _workflow(conn, tmp_path):
    statement = tmp_path / 'activity.csv'; statement.write_text('09/14/2026,VENDOR,CARD,-21062,400.00,,,,,\n', encoding='utf-8')
    appfolio = tmp_path / 'appfolio.csv'; appfolio.write_text('Reference,Bill Date,Payee Name,Paid,Unpaid,Cash Account,Property\n', encoding='utf-8')
    Ledger(conn).register_transactions(read_amex_activity_csv(statement)['records'])
    detection = detect(conn, statement, appfolio, detected_at_utc='2026-10-26T00:00:00Z')
    workflow_id = create_workflow(conn, detection, recipient='accounting@example.test', form_url='https://script.google.com/macros/s/test/exec', created_at_utc='2026-10-26T00:00:00Z')
    return workflow_id, detection['cases'][0]['case_id']


def test_equal_distribution_conserves_cents_for_debits_credits_and_rounding():
    assert equal_distribution(40000, ['381-D', '381-C', '381-B', '381-A']) == [
        {'building_id': '381-A', 'allocated_amount_cents': 10000}, {'building_id': '381-B', 'allocated_amount_cents': 10000},
        {'building_id': '381-C', 'allocated_amount_cents': 10000}, {'building_id': '381-D', 'allocated_amount_cents': 10000}]
    assert sum(row['allocated_amount_cents'] for row in equal_distribution(-1001, ['A', 'B', 'C', 'D'])) == -1001


def test_resolution_is_immutable_idempotent_and_has_no_financial_effect(temp_db_conn, tmp_path):
    register_catalog(temp_db_conn, _catalog()); workflow_id, case_id = _workflow(temp_db_conn, tmp_path)
    request = dict(workflow_id=workflow_id, case_id=case_id, property_id='381-SHARAR', building_id=None,
                   resolution_method='EQUAL_BUILDING_DISTRIBUTION', notes='Building not present in AMEX source')
    first = record_resolution(temp_db_conn, request, recorded_at_utc='2026-10-26T01:00:00Z')
    second = record_resolution(temp_db_conn, request, recorded_at_utc='2026-10-26T01:00:01Z')
    assert first['duplicate'] is False and second == {'resolution_id': first['resolution_id'], 'duplicate': True}
    assert sum(row['allocated_amount_cents'] for row in first['allocations']) == 40000
    assert temp_db_conn.execute('SELECT count(*) FROM g4_exception_building_resolutions').fetchone()[0] == 4
    assert temp_db_conn.execute('SELECT count(*) FROM export_batches').fetchone()[0] == 0
    assert temp_db_conn.execute('SELECT count(*) FROM export_items').fetchone()[0] == 0
    assert temp_db_conn.execute('SELECT count(*) FROM g4_financial_gate_results').fetchone()[0] == 0


def test_invalid_property_building_or_changed_resolution_fails_closed(temp_db_conn, tmp_path):
    register_catalog(temp_db_conn, _catalog()); workflow_id, case_id = _workflow(temp_db_conn, tmp_path)
    request = dict(workflow_id=workflow_id, case_id=case_id, property_id='381-SHARAR', building_id='381-A',
                   resolution_method='BUILDING_SELECTED', notes='Source identifies A')
    import pytest
    with pytest.raises(ValueError, match='valid'):
        record_resolution(temp_db_conn, dict(request, building_id='NOT-A-BUILDING'))
    record_resolution(temp_db_conn, request)
    changed = dict(request, building_id='381-B')
    with pytest.raises(ValueError, match='immutable'):
        record_resolution(temp_db_conn, changed)
