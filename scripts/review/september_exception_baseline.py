"""Build a verified isolated baseline; it has no financial side effects."""
import hashlib,json,os,shutil,sqlite3,tempfile
from pathlib import Path
from scripts.ingestion.amex_ledger_adapter import read_amex_activity_csv
from scripts.reconciliation.appfolio_adapter import read_appfolio_ledger
V='september-baseline-v2'; N={'baseline.db','manifest.json','provenance.json','integrity.json'}
def cj(x): return json.dumps(x,sort_keys=True,separators=(',',':'),ensure_ascii=False)
def hs(x): return hashlib.sha256(x if isinstance(x,bytes) else cj(x).encode()).hexdigest()
def fh(p):
 h=hashlib.sha256()
 with Path(p).open('rb') as f:
  for b in iter(lambda:f.read(1048576),b''):h.update(b)
 return h.hexdigest()
def snapshot(conn):
 tables=sorted(r[0] for r in conn.execute("select name from sqlite_master where type='table'"))
 return tables,{t:conn.execute(f'SELECT count(*) FROM "{t}"').fetchone()[0] for t in tables}
def _value(value):
 if value is None:return ['null']
 if isinstance(value,bytes):return ['blob',value.hex()]
 if isinstance(value,bool):return ['integer',int(value)]
 if isinstance(value,int):return ['integer',value]
 if isinstance(value,float):return ['real',repr(value)]
 return ['text',value]
def logical_snapshot(conn):
 schema=[list(row) for row in conn.execute("SELECT type,name,tbl_name,sql FROM sqlite_master WHERE name NOT LIKE 'sqlite_%' ORDER BY type,name")]
 rows={}
 for kind,table,_,_ in schema:
  if kind!='table' or table in rows: continue
  q='"'+table.replace('"','""')+'"'
  rows[table]=sorted([[_value(v) for v in row] for row in conn.execute(f'SELECT * FROM {q}')],key=cj)
 return dict(schema=schema,rows=rows)
def create(source_db,statement,appfolio,destination,*,checkpoint=None):
 dest=Path(destination); parent=dest.parent.resolve(); source=Path(source_db).resolve()
 if dest.exists() or source.parent==parent: raise ValueError('Destination must be new and isolated')
 lock=parent/(dest.name+'.lock')
 try: lock.mkdir()
 except FileExistsError: raise RuntimeError('Concurrent baseline publication')
 temp=Path(tempfile.mkdtemp(prefix=dest.name+'.',dir=parent))
 try:
  a=read_amex_activity_csv(statement); af=read_appfolio_ledger(appfolio)
  prov=sorted(x['provenance_hash'] for x in a['contexts'] if not x['company'].strip())
  dates={r['original_date'][:7] for r in a['records']}; ad={str(x.get('bill_date',''))[:7] for x in af['invoices']+af['other_accounts']}
  if a['exceptions'] or af['invalid_rows'] or len(prov)!=51 or len(set(prov))!=51 or len(dates)!=1 or not dates<=ad: raise ValueError('Invalid baseline inputs')
  identity=dict(version=V,statement_sha256=fh(statement),appfolio_sha256=fh(appfolio),provenance=prov)
  src=sqlite3.connect(source.as_uri()+'?mode=ro',uri=True); before=snapshot(src); logical_before=logical_snapshot(src)
  if checkpoint: checkpoint('after_source_before_backup',logical_before)
  db=temp/'baseline.db'; dst=sqlite3.connect(db)
  try: src.backup(dst)
  finally: dst.close()
  if checkpoint: checkpoint('after_backup_before_source_after',None)
  after=snapshot(src); logical_after=logical_snapshot(src); src.close()
  check=sqlite3.connect(db)
  try:
   copied=snapshot(check); logical_copied=logical_snapshot(check); ok=check.execute('PRAGMA integrity_check').fetchone()[0]
  finally: check.close()
  if before!=after or logical_before!=logical_after or logical_before!=logical_copied or before!=copied or ok!='ok': raise ValueError('Unstable or invalid SQLite backup')
  identity['ledger_logical_hash']=hs(logical_before); bid=hs(identity)
  manifest=dict(baseline_id=bid,**identity,period=next(iter(dates)))
  integrity=dict(baseline_id=bid,integrity_check=ok,tables=before[0],counts=before[1],baseline_db_sha256=fh(db))
  for name,data in [('manifest.json',manifest),('provenance.json',dict(baseline_id=bid,provenance_hashes=prov)),('integrity.json',integrity)]: (temp/name).write_text(json.dumps(data,indent=2)+'\n')
  if {p.name for p in temp.iterdir()}!=N: raise RuntimeError('Incomplete baseline package')
  os.rename(temp,dest); temp=None; return manifest
 finally:
  if temp and temp.exists(): shutil.rmtree(temp)
  if lock.exists(): lock.rmdir()
