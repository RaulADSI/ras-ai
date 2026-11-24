"""Create an isolated validation copy; requires an explicit prior E2E manifest.

Usage: python -m scripts.review.validate_gl_e2e --source-e2e DIR --output NEW_DIR
       --dictionary FILE --rules FILE
No existing database or workbook is modified. Output must be a new directory.
"""
import argparse
import hashlib
import json
import sqlite3
from pathlib import Path

from scripts.persistence.ledger import connect
from scripts.persistence.migrate import migrate
from scripts.review.vendor_gl import read_vendor_directory, read_authorized_gl_rules, match_authorized_gl, resolve_gl
from scripts.review.gl_reprocessing import reprocess_gl
from scripts.reconciliation.appfolio_adapter import read_appfolio_ledger


def validate(source, output, dictionary_path, rules_path):
    source, output = Path(source).resolve(), Path(output).resolve()
    manifest = json.loads((source/'review_manifest.json').read_text(encoding='utf-8'))
    if manifest['mode'] != 'CONTROLLED_E2E_COPY_NOT_PRODUCTION' or Path(manifest['ledger']).resolve() != source/'ledger.db':
        raise ValueError('An explicit controlled E2E source is required')
    dictionary = read_vendor_directory(dictionary_path)
    rules = read_authorized_gl_rules(rules_path)
    invoice_path = source/'source_snapshot/vendor_ledger.csv'
    invoice_snapshot = read_appfolio_ledger(invoice_path)
    if invoice_snapshot['invalid_rows']:
        raise ValueError('Invalid AppFolio snapshot')
    invoices = invoice_snapshot['invoices'] + invoice_snapshot['other_accounts']
    output.mkdir(parents=True, exist_ok=False)
    evidence = output/'sources'
    evidence.mkdir()
    source_paths = [source/'ledger.db', Path(dictionary_path), Path(rules_path), invoice_path]
    hashes = {str(path): hashlib.sha256(path.read_bytes()).hexdigest() for path in source_paths}
    for path in source_paths[1:]:
        (evidence/path.name).write_bytes(path.read_bytes())
    source_conn = sqlite3.connect((source/'ledger.db').as_uri()+'?mode=ro',uri=True)
    target_db = output/'ledger.db'
    conn = sqlite3.connect(target_db)
    source_conn.backup(conn)
    conn.close()
    migrate(target_db)
    conn = connect(target_db)
    targets = [row[0] for row in conn.execute('''SELECT a.id FROM allocations a
        JOIN review_decision_allocations da ON da.allocation_id=a.id
        JOIN client_decisions d ON d.decision_id=da.decision_id
        WHERE d.request_id=? AND a.eligibility_state='REVIEW_REQUIRED' ORDER BY a.id''', (manifest['request_id'],))]
    if targets != [9,82]:
        raise ValueError('Expected the two frozen AMEX E2E exceptions')
    inputs, fallback_checks = {}, {}
    for allocation_id in targets:
        vendor, merchant = conn.execute('SELECT vendor_name,description FROM allocations WHERE id=?',(allocation_id,)).fetchone()
        inputs[allocation_id] = match_authorized_gl(rules,vendor_name=vendor,merchant_raw=merchant)
        fallback_checks[allocation_id] = resolve_gl(dictionary,vendor_name=vendor,merchant_raw=merchant)
    results = reprocess_gl(conn,dictionary,invoices,targets,gl_inputs=inputs)
    details = [dict(allocation_id=aid,gl_source=src,gl_account=gl,evidence=json.loads(meta),result=json.loads(result))
               for aid,src,gl,meta,result in conn.execute('SELECT allocation_id,gl_source,gl_account,evidence_json,result_json FROM review_gl_resolutions ORDER BY allocation_id')]
    conn.close()
    conn = connect(target_db)
    replay = reprocess_gl(conn,dictionary,invoices,targets,gl_inputs=inputs)
    assert all(result['duplicate'] for result in replay.values())
    assert conn.execute('SELECT count(*) FROM review_gl_resolutions').fetchone()[0]==2
    # All original evidence, submitted decisions, identities and exports survive.
    for table, order in [('transactions','id'),('client_decisions','decision_id'),('review_properties','property_id'),
                         ('review_decision_allocations','allocation_id'),('export_items','batch_id,allocation_id')]:
        sql=f'SELECT * FROM {table} ORDER BY {order}'
        assert conn.execute(sql).fetchall()==source_conn.execute(sql).fetchall(), table
    for allocation_id, in source_conn.execute('SELECT id FROM allocations'):
        if allocation_id not in targets:
            sql='SELECT * FROM allocations WHERE id=?'
            assert conn.execute(sql,(allocation_id,)).fetchone()==source_conn.execute(sql,(allocation_id,)).fetchone()
    assert conn.execute("SELECT count(*) FROM review_items WHERE request_id=? AND status='PENDING'",(manifest['request_id'],)).fetchone()[0]==29
    states = conn.execute('''SELECT a.id,a.eligibility_state,a.gl_account FROM allocations a
                            JOIN review_decision_allocations da ON da.allocation_id=a.id ORDER BY a.id''').fetchall()
    conn.close()
    source_conn.close()
    assert all(hashlib.sha256(Path(path).read_bytes()).hexdigest()==value for path,value in hashes.items())
    report = dict(mode='ISOLATED_VENDOR_GL_E2E',results=results,details=details,directory_only_fallback=fallback_checks,
                  sources=hashes,directory_rows=len(dictionary.vendors),chart_accounts=len(dictionary.accounts),
                  selected_transaction_states=states,pending_29_unchanged=True,source_ledger_unchanged=True,
                  client_decisions_unchanged=True,replay='DUPLICATE_NO_NEW_RESOLUTIONS',new_exports=False)
    (output/'result.json').write_text(json.dumps(report,ensure_ascii=False,indent=2),encoding='utf-8')
    print(json.dumps(dict(results=results,states=states,pending=29,replay=report['replay'],source_ledger_unchanged=True),indent=2))


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source-e2e',required=True,type=Path)
    parser.add_argument('--output',required=True,type=Path)
    parser.add_argument('--dictionary',required=True,type=Path)
    parser.add_argument('--rules',required=True,type=Path)
    args=parser.parse_args()
    validate(args.source_e2e,args.output,args.dictionary,args.rules)


if __name__=='__main__':
    main()
