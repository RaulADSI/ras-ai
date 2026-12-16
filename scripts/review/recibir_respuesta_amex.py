"""Descarga las respuestas a la solicitud AMEX enviada desde accounting@rentify.live (sólo lectura de Gmail).

  python -m scripts.review.recibir_respuesta_amex [--solicitud audit/solicitudes/<inicio>_<fin>]

Busca en el hilo del envío registrado en audit/solicitudes/envios.json los mensajes de otros remitentes con CSV o
Excel adjuntos y los guarda en <solicitud>/respuestas/ con su huella. Por defecto, la última solicitud enviada. No registra decisiones: cada archivo se procesa
después con scripts.amex_cardholder_responses intake, que deja las filas válidas como propuestas.

El token de lectura se lee de --token, RENTIFY_GMAIL_READ_TOKEN o
%LOCALAPPDATA%\\Rentify\\secrets\\review-gmail-read-token.json; nunca se imprime ni se registra.
"""
import argparse
import base64
import hashlib
import json
import os
import re
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SENT_LOG = ROOT / 'audit' / 'solicitudes' / 'envios.json'
OWN = 'accounting@rentify.live'
READ_SCOPE = 'https://www.googleapis.com/auth/gmail.readonly'
DEFAULT_TOKEN = Path(os.environ.get('LOCALAPPDATA', Path.home())) / 'Rentify' / 'secrets' / 'review-gmail-read-token.json'


def gmail_reader(token_path):
    from google.oauth2.credentials import Credentials
    from google.auth.transport.requests import Request
    from googleapiclient.discovery import build
    path = Path(token_path)
    credentials = Credentials.from_authorized_user_file(str(path))
    if not credentials.has_scopes([READ_SCOPE]):
        raise SystemExit('El token no tiene permiso de lectura de Gmail.')
    if not credentials.valid:
        if not credentials.refresh_token:
            raise SystemExit('Autorización de lectura requerida.')
        credentials.refresh(Request())
        temporary = path.with_name(path.name + '.refresh.tmp')
        temporary.write_text(credentials.to_json(), encoding='utf-8')
        os.replace(temporary, path)
    return build('gmail', 'v1', credentials=credentials, cache_discovery=False)


def _header(message, name):
    for h in message.get('payload', {}).get('headers', []):
        if h['name'].lower() == name.lower():
            return h['value']
    return ''


def _csv_parts(part):
    """Partes con un CSV o Excel adjunto, recorriendo multipart anidados."""
    found = []
    if part.get('filename', '').lower().endswith(('.csv', '.xlsx')):
        found.append(part)
    for child in part.get('parts', []) or []:
        found += _csv_parts(child)
    return found


def _safe(name):
    return re.sub(r'[^A-Za-z0-9._-]+', '_', name).strip('_') or 'adjunto.csv'


def receive(service, *, folder=None):
    sent = json.loads(SENT_LOG.read_text(encoding='utf-8'))
    request_id = None
    if folder:
        request_id = json.loads((Path(folder) / 'listado_solicitudes.json').read_text(encoding='utf-8'))['_request_id']
    requests = [e for e in sent if e['kind'].startswith('solicitud:') and e['status'] == 'SENT'
                and (request_id is None or e.get('request_id') == request_id)]
    if not requests:
        raise SystemExit('No hay una solicitud enviada registrada desde accounting@rentify.live.')
    request = requests[-1]
    folder = Path(folder) if folder else ROOT / request['folder']
    responses, received_log = folder / 'respuestas', folder / 'respuestas' / 'respuestas_recibidas.json'
    users = service.users()
    thread_id = users.messages().get(userId='me', id=request['gmail_id'], format='minimal').execute()['threadId']
    thread = users.threads().get(userId='me', id=thread_id, format='full').execute()
    responses.mkdir(parents=True, exist_ok=True)
    received = json.loads(received_log.read_text(encoding='utf-8')) if received_log.exists() else []
    known = {(r['gmail_id'], r['attachment']) for r in received}
    new = []
    for message in thread.get('messages', []):
        sender = _header(message, 'From')
        if OWN in sender.lower() or message['id'] == request['gmail_id']:
            continue
        for part in _csv_parts(message.get('payload', {})):
            if (message['id'], part['filename']) in known:
                continue
            body = part.get('body', {})
            if 'attachmentId' in body:
                body = users.messages().attachments().get(userId='me', messageId=message['id'], id=body['attachmentId']).execute()
            data = base64.urlsafe_b64decode(body['data'].encode('ascii'))
            target = responses / f'respuesta_{datetime.now(timezone.utc):%Y%m%d}_{message["id"][:8]}_{_safe(part["filename"])}'
            if target.exists() and target.read_bytes() != data:
                raise SystemExit(f'{target.name} ya existe con otro contenido; no se sobrescribe.')
            target.write_bytes(data)
            record = dict(request_id=request.get('request_id'), gmail_id=message['id'], thread_id=thread_id, sender=sender,
                          date=_header(message, 'Date'), attachment=part['filename'], saved_as=target.name,
                          sha256=hashlib.sha256(data).hexdigest(), received_at=datetime.now(timezone.utc).isoformat(timespec='seconds'))
            received.append(record); new.append(record); known.add((message['id'], part['filename']))
    if new:
        temporary = received_log.with_suffix('.tmp')
        temporary.write_text(json.dumps(received, indent=2, ensure_ascii=False), encoding='utf-8')
        os.replace(temporary, received_log)
    return dict(request_id=request.get('request_id'), folder=str(folder), thread_id=thread_id, new=new)


def main():
    parser = argparse.ArgumentParser(description='Descarga respuestas a la solicitud AMEX (sólo lectura)')
    parser.add_argument('--token', help='Token de lectura (por defecto RENTIFY_GMAIL_READ_TOKEN o LOCALAPPDATA)')
    parser.add_argument('--solicitud', help='Carpeta de la solicitud; por defecto la última enviada')
    args = parser.parse_args()
    token = args.token or os.environ.get('RENTIFY_GMAIL_READ_TOKEN') or str(DEFAULT_TOKEN)
    out = receive(gmail_reader(token), folder=args.solicitud)
    print(json.dumps(out, indent=2, ensure_ascii=False))
    folder = Path(out['folder'])
    for r in out['new']:
        print(f'\nSiguiente paso: python -m scripts.amex_cardholder_responses intake --manifest "{folder / "listado_solicitudes.json"}" '
              f'--response "{folder / "respuestas" / r["saved_as"]}" --responder "{r["sender"]}" --received-ref gmail:{r["gmail_id"]}')
    if not out['new']:
        print('\nSin respuestas nuevas con CSV o Excel en el hilo.')


if __name__ == '__main__':
    main()
