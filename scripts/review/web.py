"""Dependency-free WSGI application. Serve behind a configured HTTPS gateway.

No access logger is installed here. The gateway must omit/redact query strings.
"""
import html
import json
import re
from http.cookies import SimpleCookie
from pathlib import Path
from urllib.parse import parse_qs

from scripts.persistence.ledger import connect
from scripts.review.security import ReviewAccess, public_origin
from scripts.review.service import ReviewService, exact_keys


def _escape(value):
    return html.escape(str(value), quote=True)


def _money(cents):
    return f"{'-' if cents < 0 else ''}{abs(cents)//100:,}.{abs(cents)%100:02d}"


def render_form(service, request_id, csrf):
    request = service.request(request_id)
    options = '<option value="">Select property</option>' + ''.join(
        f'<option value="{_escape(pid)}">{_escape(name)}</option>' for pid, name in service.conn.execute(
            'SELECT property_id,name FROM review_properties WHERE company=? AND active=1 ORDER BY name,property_id', (request['company'],)))
    rows = []
    for tx, status, snapshot_json, context_json in service.conn.execute('SELECT transaction_id,status,snapshot_json,context_json FROM review_items WHERE request_id=? ORDER BY transaction_id', (request_id,)):
        snapshot, context = json.loads(snapshot_json), json.loads(context_json)
        previous = service.conn.execute('''SELECT decision,notes,allocations_json FROM client_decisions
            WHERE request_id=? AND transaction_id=? ORDER BY rowid DESC LIMIT 1''', (request_id, tx)).fetchone()
        notes = previous[1] if previous else ''
        if status == 'PENDING':
            controls = f'''<label>Decision<select class="decision"><option value="PENDING">Pending</option><option value="ASSIGN_PROPERTY">Assign property</option><option value="SPLIT">Split</option></select></label>
<label class="single" hidden>Property<select class="property">{options}</select></label>
<div class="split" hidden><div class="parts"></div><button type="button" class="add">Add property</button></div>
<label>Notes<textarea class="notes" maxlength="4000">{_escape(notes)}</textarea></label>'''
        else:
            assignments = ', '.join(f"{f['property_id']}: {_money(f['amount_cents'])}" for f in json.loads(previous[2])) if previous else ''
            controls = f'<p>Saved: {_escape(assignments)}</p><p>{_escape(notes)}</p>'
        classification = context['classification']
        rows.append(f'''<tr data-id="{tx}" data-pending="{'true' if status == 'PENDING' else 'false'}">
<td>{tx}<small>{_escape(status)}</small></td><td>{_escape(snapshot['transaction'][6])}</td>
<td>{_escape(context['merchant_original'])}<small>GL: {_escape(classification.get('gl_account', 'Pending'))}</small></td>
<td>{_money(snapshot['transaction'][4])}</td><td>{controls}</td></tr>''')
    disabled = ' disabled' if request['status'] in ('SUBMITTED', 'CLOSED') else ''
    return f'''<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>AMEX transaction review</title><link rel="stylesheet" href="/review-assets/form.css"><script src="/review-assets/form.js" defer></script></head>
<body><main><h1>AMEX transaction review</h1><p>{_escape(request['company'])} · {_escape(request['currency'])} · {request['transaction_count']} transactions · {_money(request['total_cents'])}</p>
<p>Status: {_escape(request['status'])}</p><p>Your submitted assignments are saved and validated before processing. Pending transactions are excluded from the bulk. Saved responses may still require accounting review. Unsubmitted changes are not saved.</p>
<form id="review" data-request="{request_id}" data-version="{request['version']}" data-csrf="{csrf}">
<label>Your name (declared, not identity-verified)<input id="name" required maxlength="200" autocomplete="name"{disabled}></label>
<div class="table-wrap"><table><thead><tr><th>ID / status</th><th>Date</th><th>Original vendor / system GL</th><th>Amount</th><th>Your response</th></tr></thead><tbody>{''.join(rows)}</tbody></table></div>
<button id="submit" type="submit"{disabled}>Submit responses</button><p id="result" role="status" aria-live="polite"></p>
</form><a href="/review/{request_id}">Reload saved responses</a></main></body></html>'''


def _unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError('Duplicate JSON key')
        result[key] = value
    return result


def create_app(database, *, secret, origin):
    origin = public_origin(origin)
    # Validate configuration at startup, without opening/migrating production data.
    ReviewAccess(None, secret)

    def application(environ, start_response):
        headers = [('Cache-Control', 'no-store'), ('Referrer-Policy', 'no-referrer'),
                   ('X-Content-Type-Options', 'nosniff'), ('X-Frame-Options', 'DENY'),
                   ('Content-Security-Policy', "default-src 'none'; style-src 'self'; script-src 'self'; connect-src 'self'; form-action 'self'; frame-ancestors 'none'; base-uri 'none'"),
                   ('Strict-Transport-Security', 'max-age=31536000')]
        conn = None
        status, content_type = '200 OK', 'text/html; charset=utf-8'
        try:
            if environ.get('wsgi.url_scheme') != 'https':
                raise ValueError('HTTPS required')
            path, method = environ.get('PATH_INFO', ''), environ.get('REQUEST_METHOD', 'GET')
            if path in ('/review-assets/form.js', '/review-assets/form.css') and method == 'GET':
                content_type = 'text/javascript; charset=utf-8' if path.endswith('.js') else 'text/css; charset=utf-8'
                body = Path(__file__).with_name(path.rsplit('/', 1)[1]).read_bytes()
            else:
                match = re.fullmatch(r'/review/([a-f0-9]{32})(/submit)?', path)
                if not match:
                    status, body = '404 Not Found', b'Review unavailable'
                else:
                    request_id = match[1]
                    conn = connect(database)
                    service = ReviewService(conn)
                    access = ReviewAccess(service, secret)
                    access.rate_limit(environ.get('REMOTE_ADDR', 'unknown'))
                    query = parse_qs(environ.get('QUERY_STRING', ''), keep_blank_values=True, max_num_fields=4)
                    cookies = SimpleCookie(environ.get('HTTP_COOKIE', ''))
                    session = cookies['__Host-rentify-review'].value if '__Host-rentify-review' in cookies else ''
                    if method == 'GET' and not match[2] and 'token' in query:
                        if set(query) != {'token'} or len(query['token']) != 1:
                            raise ValueError('Invalid review access')
                        session = access.exchange(request_id, query['token'][0])
                        headers += [('Set-Cookie', f'__Host-rentify-review={session}; Path=/; Secure; HttpOnly; SameSite=Strict; Max-Age=3600'),
                                    ('Location', f'/review/{request_id}')]
                        status, body = '303 See Other', b''
                    elif method == 'GET' and not match[2]:
                        access.authorize(request_id, session)
                        body = render_form(service, request_id, access.sign('csrf:' + session)).encode('utf-8')
                    elif method == 'POST' and match[2]:
                        content_type = 'application/json; charset=utf-8'
                        if query or environ.get('HTTP_ORIGIN') != origin:
                            raise ValueError('Invalid submission origin')
                        access.authorize(request_id, session, environ.get('HTTP_X_CSRF_TOKEN', ''))
                        if environ.get('CONTENT_TYPE', '').split(';')[0] != 'application/json':
                            raise ValueError('JSON content required')
                        length = int(environ.get('CONTENT_LENGTH', '0'))
                        if not 0 < length <= 1024 * 1024:
                            raise ValueError('Invalid submission size')
                        raw = environ['wsgi.input'].read(length)
                        if len(raw) != length:
                            raise ValueError('Incomplete submission')
                        data = json.loads(raw, object_pairs_hook=_unique_object,
                                          parse_constant=lambda _: (_ for _ in ()).throw(ValueError('Invalid JSON number')))
                        exact_keys(data, ('payload', 'declared_name'))
                        if not isinstance(data['payload'], dict) or data['payload'].get('review_request_id') != request_id:
                            raise ValueError('Submission belongs to another request')
                        result = service.submit(data['payload'], declared_name=data['declared_name'],
                            authorize=lambda: access.authorize(request_id, session, environ.get('HTTP_X_CSRF_TOKEN', '')))
                        body = json.dumps(result, sort_keys=True).encode()
                    else:
                        status, body = '405 Method Not Allowed', b'Method not allowed'
        except (ValueError, TypeError, KeyError, UnicodeError) as exc:
            status, content_type = '400 Bad Request', 'application/json; charset=utf-8'
            # Validation messages contain no token values or submitted notes.
            body = json.dumps({'error': str(exc)}).encode()
        except Exception:
            status, content_type = '503 Service Unavailable', 'application/json; charset=utf-8'
            body = b'{"error":"Review temporarily unavailable. Retry the same submission."}'
        finally:
            if conn is not None:
                conn.close()
        headers.extend([('Content-Type', content_type), ('Content-Length', str(len(body)))])
        start_response(status, headers)
        return [body]
    return application
