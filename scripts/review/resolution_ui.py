"""Local read-only AMEX provenance review UI; it has no recovery or export routes."""
import html, json
from urllib.parse import parse_qs
from scripts.provenance_reconciliation import submit_controlled_resolution


ACE_NOTICE = 'Approved date discrepancy — Invoice 81716'


def pending_rows(conn, fingerprint, forensic):
    confirmations = {x['historical_provenance']: x for x in forensic['confirmations']}
    rows = []
    query = """SELECT historical_decision,historical_provenance_hash,amount_cents FROM (
        SELECT *, ROW_NUMBER() OVER (PARTITION BY historical_decision ORDER BY event_id DESC) AS rn
        FROM provenance_reconciliations WHERE fingerprint=?) WHERE rn=1 AND status='PENDING'"""
    for request_id, prov, cents in conn.execute(query, (fingerprint,)):
        evidence = confirmations.get(prov)
        if evidence:
            rows.append(dict(request_id=request_id, historical_provenance_hash=prov, amount_cents=cents, evidence=evidence,
                             ace_notice=ACE_NOTICE if cents == 17684 else None))
    return rows


def render(rows):
    cards = []
    for row in rows:
        e = row['evidence']; frozen = json.dumps({'source_file_hash': e.get('source_file_hash'), 'row': e['source_row'], 'current_provenance_hash': e['current_provenance']})
        cards.append(f"<article><h2>${row['amount_cents']/100:.2f}</h2><p>Historical: <code>{html.escape(row['historical_provenance_hash'])}</code></p><p>Current row {e['source_row']}: <code>{html.escape(e['current_provenance'])}</code></p>{'<p class=notice>'+ACE_NOTICE+'</p>' if row['ace_notice'] else ''}<form method=post><input type=hidden name=request_id value='{row['request_id']}'><input type=hidden name=evidence value='{html.escape(frozen, quote=True)}'><label>Decision <select name=decision><option>RECONCILED</option><option>OBSOLETE</option></select></label><label>Responsible <input name=responsible required></label><label>Reason <textarea name=reason required></textarea></label><button>Submit resolution</button></form></article>")
    return '<!doctype html><meta charset=utf-8><title>AMEX Resolution Review</title><style>body{font-family:sans-serif;max-width:900px;margin:auto}article{border:1px solid #ccc;padding:1rem;margin:1rem 0}.notice{font-weight:bold;color:#834}</style><h1>AMEX Resolution Review</h1>'+''.join(cards)


def create_app(conn, fingerprint, source_path, forensic_path):
    forensic = json.loads(open(forensic_path, encoding='utf-8').read())
    def app(environ, start_response):
        if environ['PATH_INFO'] != '/': start_response('404 Not Found',[]); return [b'Not found']
        if environ['REQUEST_METHOD'] == 'POST':
            form = parse_qs(environ['wsgi.input'].read(int(environ.get('CONTENT_LENGTH','0'))).decode())
            decision=form['decision'][0]; payload={'request_id':form['request_id'][0],'decision':decision,'responsible':form['responsible'][0],'reason':form['reason'][0]}
            if decision == 'RECONCILED': payload['approved_current_evidence']=json.loads(form['evidence'][0])
            submit_controlled_resolution(conn,fingerprint,payload,source_path=source_path,forensic_report_path=forensic_path)
            start_response('303 See Other',[('Location','/')]); return [b'']
            conn.commit(); start_response('303 See Other',[('Location','/')]); return [b'']
        body=render(pending_rows(conn,fingerprint,forensic)).encode(); start_response('200 OK',[('Content-Type','text/html; charset=utf-8'),('Content-Length',str(len(body)))]); return [body]
    return app
