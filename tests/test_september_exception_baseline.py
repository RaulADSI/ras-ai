import json, sqlite3
from pathlib import Path
import pytest
from scripts.review import september_exception_baseline as baseline

def _source(path):
 c=sqlite3.connect(path); c.execute('create table facts(id integer primary key, value text)'); c.executemany('insert into facts(value) values(?)',[('x',),('y',)]); c.commit(); c.close()

def _inputs(monkeypatch, n=51, period='2026-09'):
 records=[{'original_date':f'{period}-01'} for _ in range(n)]
 contexts=[{'company':'','provenance_hash':f'{i:064x}'} for i in range(n)]
 monkeypatch.setattr(baseline,'read_amex_activity_csv',lambda _: {'records':records,'contexts':list(reversed(contexts)),'exceptions':[],'audit':{'complete_amount_control':True}})
 monkeypatch.setattr(baseline,'read_appfolio_ledger',lambda _: {'invoices':[{'bill_date':f'{period}-02'}],'other_accounts':[],'invalid_rows':[]})

def _run(tmp_path,monkeypatch,n=51,name='out'):
 _inputs(monkeypatch,n); prod=tmp_path/'prod'; prod.mkdir(); out=tmp_path/'isolated';out.mkdir(); src=prod/'source.db'; _source(src); st=prod/'a.csv'; af=prod/'b.csv'; st.write_text('a'); af.write_text('b')
 return baseline.create(src,st,af,out/name),src

def test_package_is_faithful_complete_and_deterministic(tmp_path,monkeypatch):
 one,src=_run(tmp_path,monkeypatch,name='one'); two=baseline.create(src,tmp_path/'prod/a.csv',tmp_path/'prod/b.csv',tmp_path/'isolated/two')
 assert one['baseline_id']==two['baseline_id']
 for name in ('one','two'):
  out=tmp_path/'isolated'/name; assert {p.name for p in out.iterdir()}==baseline.N
  i=json.loads((out/'integrity.json').read_text()); p=json.loads((out/'provenance.json').read_text())
  assert i['integrity_check']=='ok' and i['counts']['facts']==2 and len(p['provenance_hashes'])==51
  assert p['provenance_hashes']==sorted(p['provenance_hashes'])

@pytest.mark.parametrize('n',[50,52])
def test_rejects_wrong_provenance_count_without_publication(tmp_path,monkeypatch,n):
 _inputs(monkeypatch,n); prod=tmp_path/'prod';prod.mkdir(); iso=tmp_path/'isolated';iso.mkdir();src=prod/'source.db'; _source(src); st=prod/'a'; af=prod/'b'; st.write_text('a');af.write_text('b'); out=iso/'out'
 with pytest.raises(ValueError): baseline.create(src,st,af,out)
 assert not out.exists()

def test_rejects_period_and_concurrent_lock_without_publication(tmp_path,monkeypatch):
 _inputs(monkeypatch,period='2026-09'); monkeypatch.setattr(baseline,'read_appfolio_ledger',lambda _: {'invoices':[{'bill_date':'2026-08-01'}],'other_accounts':[],'invalid_rows':[]})
 prod=tmp_path/'prod';prod.mkdir();iso=tmp_path/'isolated';iso.mkdir();src=prod/'source.db';_source(src); st=prod/'a';af=prod/'b';st.write_text('a');af.write_text('b');out=iso/'out'
 with pytest.raises(ValueError): baseline.create(src,st,af,out)
 (iso/'out.lock').mkdir()
 with pytest.raises(RuntimeError): baseline.create(src,st,af,out)
 assert not out.exists()

def test_identity_changes_for_input_ledger_and_version(tmp_path,monkeypatch):
 first,src=_run(tmp_path,monkeypatch,name='one'); (tmp_path/'prod/a.csv').write_text('changed')
 second=baseline.create(src,tmp_path/'prod/a.csv',tmp_path/'prod/b.csv',tmp_path/'isolated/two'); assert first['baseline_id']!=second['baseline_id']
 c=sqlite3.connect(src);c.execute("insert into facts(value) values('z')");c.commit();c.close()
 third=baseline.create(src,tmp_path/'prod/a.csv',tmp_path/'prod/b.csv',tmp_path/'isolated/three'); assert third['baseline_id']!=second['baseline_id']
 monkeypatch.setattr(baseline,'V','changed'); fourth=baseline.create(src,tmp_path/'prod/a.csv',tmp_path/'prod/b.csv',tmp_path/'isolated/four'); assert fourth['baseline_id']!=third['baseline_id']
