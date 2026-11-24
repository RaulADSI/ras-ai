"""Loopback-only Accounting Rentify G4.2 resolution UI; no gate or export routes."""
import html
import json
import uuid
from urllib.parse import parse_qs

from scripts.review.g4_resolution import _freeze, submit
from scripts.review.service import ReviewService


def create_app(conn, freeze_path, operator):
    freeze = _freeze(freeze_path)
    request_id = freeze['request_id']
    def page(message=''):
        service = ReviewService(conn); request = service.request(request_id)
        scopes = conn.execute('''SELECT scope_id,statement_id FROM g4_frozen_statement_scopes
                                 WHERE reconciliation_freeze_sha256=?
                                 ORDER BY statement_id,scope_id''', (freeze['manifest_sha256'],)).fetchall()
        scope_options = ''.join('<option value="%s">%s</option>' % (html.escape(scope_id), html.escape(statement_id))
                                for scope_id, statement_id in scopes)
        exclusion_option = '<option value="EXCLUDED">EXCLUDED (approved scope required)</option>' if scopes else '<option value="EXCLUDED" disabled>EXCLUDED (complete statement scope required)</option>'
        options = ''.join('<option value="%s">%s</option>' % (html.escape(pid), html.escape(name)) for pid, name in conn.execute(
            'SELECT property_id,name FROM review_properties WHERE company=? AND active=1 ORDER BY name', (request['company'],)))
        rows = []
        for tx in [x['transaction_id'] for x in freeze['items']]:
            item = conn.execute('SELECT status,snapshot_json,context_json FROM review_items WHERE request_id=? AND transaction_id=?', (request_id,tx)).fetchone()
            existing = conn.execute('SELECT decision FROM g4_resolution_decisions WHERE freeze_sha256=? AND transaction_id=?', (freeze['manifest_sha256'],tx)).fetchone()
            snap, context = json.loads(item[1]), json.loads(item[2])
            if existing:
                controls = '<strong>Saved: %s</strong>' % html.escape(existing[0])
            elif item[0] != 'PENDING': controls = '<strong>Unavailable: %s</strong>' % html.escape(item[0])
            else: controls = '''<form method="post"><input type="hidden" name="tx" value="%s"><select name="action"><option value="PENDING">PENDING</option><option value="ASSIGN_PROPERTY">ASSIGN_PROPERTY</option><option value="SPLIT" disabled>SPLIT (use structured payload)</option>%s</select><select name="property"><option value="">Property…</option>%s</select><select name="scope"><option value="">Frozen statement scope…</option>%s</select><input name="exclusion_evidence" maxlength="2000" placeholder="Exclusion evidence reference"><input name="notes" maxlength="4000" placeholder="Evidence / notes"><button>Save decision</button></form>''' % (tx, exclusion_option, options, scope_options)
            rows.append('<tr><td>%s</td><td>%s</td><td>%s</td><td>%s</td><td>%s</td></tr>' % (tx, html.escape(snap['transaction'][6]), html.escape(context['merchant_original']), snap['transaction'][4], controls))
        return ('<!doctype html><meta charset=utf-8><title>Rentify Accounting G4 Resolution</title><style>body{font-family:sans-serif;max-width:1200px;margin:auto}td,th{padding:.5rem;border:1px solid #ddd}table{border-collapse:collapse;width:100%%}input,select{margin:.2rem}</style><h1>Accounting Rentify — G4 Resolution</h1><p>Local-only. This screen records human decisions only; it cannot run the financial gate, create a batch, export CSV, or call AppFolio.</p><p>%s</p><table><tr><th>Transaction</th><th>Date</th><th>Vendor</th><th>Cents</th><th>Resolution</th></tr>%s</table>' % (html.escape(message), ''.join(rows))).encode()
    def app(environ, start_response):
        try:
            if environ['PATH_INFO'] != '/': raise ValueError('Not found')
            if environ['REQUEST_METHOD'] == 'POST':
                form = parse_qs(environ['wsgi.input'].read(int(environ.get('CONTENT_LENGTH','0'))).decode())
                tx, action = int(form['tx'][0]), form['action'][0]
                response = dict(transaction_id=tx, decision=action, notes=form.get('notes',[''])[0])
                if action == 'ASSIGN_PROPERTY': response['property_id'] = form.get('property',[''])[0]
                if action == 'EXCLUDED': response['exclusion'] = dict(
                    rule_id='AMEX_OUTSIDE_FROZEN_STATEMENT', rule_version=1,
                    scope_id=form.get('scope',[''])[0], evidence_reference=form.get('exclusion_evidence',[''])[0])
                submit(conn, freeze_path, dict(submission_id=uuid.uuid4().hex, request_id=request_id,
                       request_version=ReviewService(conn).request(request_id)['version'], responses=[response]), operator=operator)
                body = page('Decision saved.')
            else: body = page()
            start_response('200 OK',[('Content-Type','text/html; charset=utf-8'),('Content-Length',str(len(body))),('Cache-Control','no-store')]); return [body]
        except Exception as exc:
            body=page('Rejected: '+str(exc)); start_response('400 Bad Request',[('Content-Type','text/html; charset=utf-8'),('Content-Length',str(len(body))),('Cache-Control','no-store')]); return [body]
    return app
