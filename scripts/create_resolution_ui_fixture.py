"""Create an isolated persistent demo fixture for AMEX Resolution Review UI."""
import hashlib, json, sqlite3
from pathlib import Path
from scripts.ingestion.amex_ledger_adapter import read_annotated_amex_csv
from scripts.provenance_reconciliation import initialize_registry, seed_pending

FINGERPRINT = 'f' * 64

def main(output=Path('tmp/amex_resolution_ui')):
    output = Path(output)
    output.mkdir(parents=True, exist_ok=True)
    source = output/'fixture_amex.csv'
    source.write_text(',,,,Company,GL,,,\n8/3/2026,MIAMI INF,HOLDER,180,RAS,,,,\n7/28/2026,WCI*6440-MIAMI,HOLDER,939.11,RAS,,,,\n8/11/2026,ACE HDWE,HOLDER,176.84,RAS,,,,\n', encoding='utf-8')
    raw = read_annotated_amex_csv(source, account_ref='AMEX', currency='USD')
    digest = hashlib.sha256(source.read_bytes()).hexdigest()
    historical = [('a'*64,18000),('b'*64,93911),('c'*64,17684)]
    forensic = {
    'source_audit': {'file_hash': digest},
    'confirmations': [
        dict(
            historical_provenance=old,
            amount_cents=amount,
            source_file_hash=digest,
            source_row=r['row_number'],
            current_provenance=r['provenance_hash']
        )
        for (old, amount), r in zip(historical, raw['records'])
    ]
}
    (output/'source_comparison.json').write_text(json.dumps(forensic,indent=2),encoding='utf-8')
    db = output/'fixture_runs.db'
    if db.exists(): db.unlink()
    conn=sqlite3.connect(db); conn.execute('CREATE TABLE runs (fingerprint TEXT PRIMARY KEY, root TEXT NOT NULL, report TEXT)')
    conn.execute('INSERT INTO runs VALUES (?,?,NULL)',(FINGERPRINT,str(output/'run-root'))); initialize_registry(conn)
    seed_pending(conn,FINGERPRINT,{str(amount):old for old,amount in historical},evidence_hash=hashlib.sha256(b'fixture').hexdigest())
    conn.commit(); conn.close(); print(FINGERPRINT)

if __name__ == '__main__': main()
