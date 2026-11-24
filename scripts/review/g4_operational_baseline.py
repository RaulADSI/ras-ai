"""Read-only G4 operational baseline with a consistent SQLite backup."""
import hashlib, json, sqlite3
from datetime import datetime, timezone
from pathlib import Path

def _hash(path):
 h=hashlib.sha256()
 with Path(path).open('rb') as f:
  for b in iter(lambda:f.read(1024*1024),b''): h.update(b)
 return h.hexdigest()
def _write(path, value): Path(path).write_text(json.dumps(value,ensure_ascii=False,indent=2)+'\n',encoding='utf-8')
def capture(database, output, csv_root):
 database,output,csv_root=map(Path,(database,output,csv_root))
 if output.exists(): raise FileExistsError('Baseline directory already exists')
 if not database.is_file() or not csv_root.is_dir(): raise ValueError('Database or CSV root unavailable')
 output.mkdir(parents=True)
 uri=database.resolve().as_uri()+'?mode=ro'; src=sqlite3.connect(uri,uri=True); dst=sqlite3.connect(output/'ledger_baseline.db')
 try:
  src.backup(dst); dst.close()
  required=('g4_resolution_decisions','g4_reprocess_requests','g4_financial_gate_results','allocations','export_batches','export_items')
  g4_export=('g4_internal_export_batches','g4_internal_export_items','g4_internal_export_events')
  existing={row[0] for row in src.execute("SELECT name FROM sqlite_master WHERE type='table'")}
  tables=required+tuple(table for table in g4_export if table in existing)
  snapshot={t:[dict(zip([x[0] for x in src.execute(f'SELECT * FROM {t}').description],r)) for r in src.execute(f'SELECT * FROM {t}')] for t in tables}
  totals=[dict(currency=r[0],eligibility_state=r[1],count=r[2],amount_cents=r[3]) for r in src.execute('''SELECT t.currency,a.eligibility_state,count(*),sum(a.amount_cents) FROM allocations a JOIN transactions t ON t.id=a.transaction_id GROUP BY t.currency,a.eligibility_state ORDER BY t.currency,a.eligibility_state''')]
  integrity=src.execute('PRAGMA integrity_check').fetchone()[0]
 finally: src.close()
 _write(output/'ledger_snapshot.json',snapshot); _write(output/'totals_by_currency.json',totals)
 csv=[]
 for p in sorted(csv_root.rglob('*.csv')): csv.append(dict(path=p.relative_to(csv_root).as_posix(),size_bytes=p.stat().st_size,sha256=_hash(p)))
 _write(output/'csv_inventory.json',csv)
 evidence=dict(captured_at=datetime.now(timezone.utc).isoformat(timespec='seconds'),source_database=str(database.resolve()),source_sha256=_hash(database),consistent_backup='ledger_baseline.db',backup_sha256=_hash(output/'ledger_baseline.db'),sqlite_integrity=integrity,gate_results=len(snapshot['g4_financial_gate_results']),allocation_states={r['eligibility_state']:r['count'] for r in totals},batches=len(snapshot['export_batches']),export_items=len(snapshot['export_items']),csv_inventory_sha256=_hash(output/'csv_inventory.json'))
 _write(output/'baseline_evidence.json',evidence); return evidence
