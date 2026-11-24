import copy
import json

import pytest

from scripts.persistence.ledger import connect
from scripts.persistence.migrate import migrate
from scripts.review import catalog
from scripts.review.service import ReviewService


def inspection(codes):
    return dict(candidates=[dict(accounting_code=code, sources=[dict(sheet='Rules',row=index+2)]) for index, code in enumerate(codes)],
                source_sha256='a'*64, ambiguous_aliases={}, has_review_catalog=False)


def test_persisted_ids_survive_restart_and_row_reordering(tmp_path, monkeypatch):
    database = tmp_path/'ledger.db'; migrate(database)
    data = inspection(['Property A','Property B'])
    monkeypatch.setattr(catalog, 'inspect_mapping_rules', lambda path: copy.deepcopy(data))
    conn = connect(database)
    first = catalog.import_mapping_rules(ReviewService(conn), 'mapping_rules.xlsx', company='RAS')
    ids = {p['accounting_code']:p['property_id'] for p in first['properties']}
    conn.close()
    data['candidates'].reverse()
    conn = connect(database)
    try:
        second = catalog.import_mapping_rules(ReviewService(conn), 'mapping_rules.xlsx', company='RAS')
        assert {p['accounting_code']:p['property_id'] for p in second['properties']} == ids
        assert all(p['company']=='RAS' for p in second['properties'])
        assert conn.execute('SELECT count(*) FROM review_properties').fetchone()[0] == 2
        event = json.loads(conn.execute("SELECT payload_json FROM audit_events ORDER BY event_id DESC LIMIT 1").fetchone()[0])
        assert event['membership_basis'] == 'authorized_review_scope_not_legal_ownership'
        with pytest.raises(ValueError, match='restricted'):
            catalog.import_mapping_rules(ReviewService(conn), 'mapping_rules.xlsx', company='OTHER')
    finally:
        conn.close()


def test_retire_and_restore_reuses_id_without_affecting_other_company(temp_db_conn, monkeypatch):
    data = inspection(['A','B'])
    monkeypatch.setattr(catalog, 'inspect_mapping_rules', lambda path: copy.deepcopy(data))
    service = ReviewService(temp_db_conn)
    service.import_catalog([dict(property_id='other',company='OTHER',name='Other',accounting_code='A',active=True)])
    first = catalog.import_mapping_rules(service, 'mapping_rules.xlsx', company='RAS')
    aid = next(p['property_id'] for p in first['properties'] if p['accounting_code']=='A')
    data['candidates'] = inspection(['B'])['candidates']
    catalog.import_mapping_rules(service, 'mapping_rules.xlsx', company='RAS')
    with pytest.raises(ValueError): service.property(aid, 'RAS')
    assert service.property('other','OTHER') == 'A'
    data['candidates'] = inspection(['A','B'])['candidates']
    catalog.import_mapping_rules(service, 'mapping_rules.xlsx', company='RAS')
    assert service.property(aid,'RAS') == 'A'


def test_possible_rename_does_not_mint_replacement_ids(temp_db_conn, monkeypatch):
    data = inspection(['Original'])
    monkeypatch.setattr(catalog, 'inspect_mapping_rules', lambda path: copy.deepcopy(data))
    service = ReviewService(temp_db_conn)
    catalog.import_mapping_rules(service, 'mapping_rules.xlsx', company='RAS')
    old = temp_db_conn.execute('SELECT * FROM review_properties').fetchall()
    data['candidates'] = inspection(['New name'])['candidates']
    with pytest.raises(ValueError, match='renames'):
        catalog.import_mapping_rules(service, 'mapping_rules.xlsx', company='RAS')
    assert temp_db_conn.execute('SELECT * FROM review_properties').fetchall() == old


class Sheet:
    def __init__(self, rows): self.rows=rows
    def iter_rows(self, **kwargs): return iter(self.rows)


class Workbook(dict):
    @property
    def sheetnames(self): return list(self)
    def close(self): pass


def test_source_aliases_resolve_without_fuzzy_merges(tmp_path, monkeypatch):
    import openpyxl
    path = tmp_path/'mapping_rules.xlsx'; path.write_bytes(b'fixture')
    workbook = Workbook(Rules=Sheet([
        ('Category','Raw_Text (Key)','Mapped_Value'),
        ('Property','Office','Cory property'),
        ('Property','Advertising','Office'),
        ('Property','CAST CAPITAL','Building A'),
        ('Property','cast capital','Building B'),
        ('Property','WV','Westview FL'),
        ('Vendor','Vendor','Not a property'),
    ]), Allocations=Sheet([('Group_Name','Property_Code'),('CAST','Building A'),('WV','Westview FL 33167')]))
    monkeypatch.setattr(openpyxl, 'load_workbook', lambda *args, **kwargs: workbook)
    result = catalog.inspect_mapping_rules(path)
    assert {p['accounting_code'] for p in result['candidates']} == {'Cory property','Building A','Building B','Westview FL','Westview FL 33167'}
    assert result['ambiguous_aliases'] == {'cast capital':['Building A','Building B']}
    cory = next(p for p in result['candidates'] if p['accounting_code']=='Cory property')
    assert len(cory['sources']) == 2


@pytest.mark.parametrize('rows', [
    [('Property','A','B'),('Property','B','A')],
    [('Property','A','B'),('Property','a','C'),('Property','D','A')],
    [('Property','A','=B2')],
])
def test_ambiguous_target_cycle_and_formula_fail(tmp_path, monkeypatch, rows):
    import openpyxl
    path=tmp_path/'mapping_rules.xlsx'; path.write_bytes(b'fixture')
    workbook=Workbook(Rules=Sheet([('Category','Raw_Text (Key)','Mapped_Value')]+rows))
    monkeypatch.setattr(openpyxl,'load_workbook',lambda *args,**kwargs:workbook)
    with pytest.raises(ValueError): catalog.inspect_mapping_rules(path)
