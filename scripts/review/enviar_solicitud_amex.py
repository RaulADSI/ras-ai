"""Envío programático de la solicitud AMEX desde accounting@rentify.live con el adaptador Gmail existente.

Pasos separados; ninguno dispara el siguiente:
  python -m scripts.review.enviar_solicitud_amex --prueba
      Envía sólo a accounting@rentify.live (asunto «PRUEBA Rentify»).
  python -m scripts.review.enviar_solicitud_amex --verificar-prueba --remitente "<From observado>" --responder-a "<Reply-To observado>"
      Registra lo observado en el buzón de accounting. Sólo marca la prueba VERIFIED si ambos son accounting@rentify.live.
  python -m scripts.review.enviar_solicitud_amex --enviar [--solicitud audit/solicitudes/<inicio>_<fin>] [--nota "..."]
      Exige una prueba VERIFIED. Envía al destinatario de la solicitud (por defecto la última generada) su Excel
      de partidas pendientes. --nota agrega una primera línea al correo.

El token se lee de --token, RENTIFY_GMAIL_TOKEN_FILE o %LOCALAPPDATA%\\Rentify\\secrets\\review-gmail-send-token.json;
nunca se imprime ni se registra.
Un resultado incierto bloquea el reintento hasta comprobar el buzón (--reintentar-incierto).
"""
import argparse
import hashlib
import json
import os
import uuid
from datetime import datetime, timezone
from email.message import EmailMessage
from pathlib import Path

from scripts.review.gmail import gmail_sender

ROOT = Path(__file__).resolve().parents[2]
SENDER = 'accounting@rentify.live'
SOLICITUDES = ROOT / 'audit' / 'solicitudes'
LOG = SOLICITUDES / 'envios.json'
# Token de sólo envío fuera de OneDrive y fuera del repositorio.
DEFAULT_TOKEN = Path(os.environ.get('LOCALAPPDATA', Path.home())) / 'Rentify' / 'secrets' / 'review-gmail-send-token.json'


def _now():
    return datetime.now(timezone.utc).isoformat(timespec='seconds')


def _log():
    return json.loads(LOG.read_text(encoding='utf-8')) if LOG.exists() else []


def _save(entries):
    temporary = LOG.with_suffix('.tmp')
    temporary.write_text(json.dumps(entries, indent=2, ensure_ascii=False), encoding='utf-8')
    os.replace(temporary, LOG)


def _last(entries, kind):
    found = [e for e in entries if e['kind'] == kind]
    return found[-1] if found else None


def _guard_uncertain(entries, kind, retry):
    last = _last(entries, kind)
    if last and last['status'] in ('SENDING', 'UNCERTAIN') and not retry:
        raise SystemExit(f'El envío {kind} anterior quedó {last["status"]} ({last["message_id_header"]}). '
                         'Busque en el buzón de accounting (Enviados) rfc822msgid:' + last['message_id_header'].strip('<>') +
                         ' antes de reintentar con --reintentar-incierto.')


def _reason(exc):
    """Motivo que devuelve Google (sin cabeceras ni credenciales)."""
    try:
        error = json.loads(exc.content.decode('utf-8')).get('error', {})
        reasons = [e.get('reason') for e in error.get('errors', []) if e.get('reason')]
        return ' | '.join(filter(None, [error.get('message'), ', '.join(reasons)]))[:300]
    except Exception:
        return str(getattr(exc, 'reason', '') or '')[:300]


def _send(entries, kind, message, attachments, sender_factory):
    # El token se carga antes de registrar el intento: si falta, no hubo contacto con Gmail y nada queda incierto.
    try:
        send = sender_factory()
    except FileNotFoundError as exc:
        raise SystemExit(f'No se encontró el token de envío ({exc.filename}). No se envió nada. '
                         'Indique la ruta con --token o RENTIFY_GMAIL_TOKEN_FILE.')
    message_id = f'<rentify-amex-{kind.replace(":", "-")}-{uuid.uuid4().hex}@rentify.live>'
    message['Message-ID'] = message_id
    entry = dict(kind=kind, status='SENDING', started_at=_now(), from_header=message['From'], reply_to=message['Reply-To'],
                 to=message['To'], subject=message['Subject'], message_id_header=message_id, attachments=attachments)
    entries.append(entry); _save(entries)
    try:
        gmail_id = send(message)
    except Exception as exc:
        status = getattr(getattr(exc, 'resp', None), 'status', None)
        detail = dict(error_type=type(exc).__name__, http_status=status, reason=_reason(exc), finished_at=_now())
        if status is not None and 400 <= int(status) < 500:
            # Gmail respondió y rechazó la solicitud: el mensaje no fue aceptado.
            entry.update(status='REJECTED', **detail); _save(entries)
            raise SystemExit(f'Gmail rechazó el envío (HTTP {status}): {detail["reason"]}')
        # Sin respuesta definitiva pudo haberse entregado: nunca se reintenta solo.
        entry.update(status='UNCERTAIN', **detail); _save(entries)
        raise SystemExit(f'Resultado incierto ({type(exc).__name__} {status or ""}). Revise el buzón antes de reintentar.')
    entry.update(status='SENT', gmail_id=gmail_id, finished_at=_now()); _save(entries)
    return entry


def prueba(sender_factory, retry=False):
    entries = _log()
    _guard_uncertain(entries, 'prueba', retry)
    m = EmailMessage()
    m['From'], m['To'], m['Reply-To'] = SENDER, SENDER, SENDER
    m['Subject'] = 'PRUEBA Rentify — envío programático AMEX'
    m.set_content('Prueba del envío programático de Rentify con el adaptador Gmail del pipeline.\n\n'
                  'Verifique en este mensaje recibido: remitente (From) y dirección de respuesta (Reply-To).\n'
                  'Luego registre lo observado con --verificar-prueba. Este correo no contiene datos de transacciones.\n')
    entry = _send(entries, 'prueba', m, {}, sender_factory)
    entry['verification'] = 'PENDING'; _save(entries)
    return entry


def verificar(observed_from, observed_reply_to):
    entries = _log()
    last = _last(entries, 'prueba')
    if not last or last['status'] != 'SENT':
        raise SystemExit('No hay una prueba enviada que verificar.')
    ok = SENDER in observed_from.lower() and SENDER in observed_reply_to.lower()
    last.update(verification='VERIFIED' if ok else 'FAILED', observed_from=observed_from,
                observed_reply_to=observed_reply_to, verified_at=_now()); _save(entries)
    return last


def latest_request():
    folders = sorted(p.parent for p in SOLICITUDES.glob('*/listado_solicitudes.json'))
    if not folders:
        raise SystemExit('No hay solicitudes generadas en audit/solicitudes (python -m scripts.review.solicitud_amex).')
    return folders[-1]


def _fmt_date(iso):
    y, m, d = iso.split('-')
    return f'{m}/{d}/{y}'


def _attachments(manifest, folder):
    files = {}
    for name, expected in (manifest.get('_files_sha256') or manifest['_csv_sha256']).items():
        data = (folder / name).read_bytes()
        if hashlib.sha256(data).hexdigest() != expected:
            raise SystemExit(f'{name} cambió después de generar la solicitud; no se envía.')
        files[name] = data
    return files


def resumen(manifest, folder):
    """Lo que se va a enviar, para confirmarlo antes del envío."""
    groups = [(h, g) for h, g in manifest.items() if not h.startswith('_')]
    start, end = manifest.get('_statement_period', ['?', '?'])
    lines = [f'Solicitud:     {manifest["_request_id"]}  ({folder})',
             f'Statement:     {start} a {end}',
             f'Para:          {manifest.get("_recipient", "ricky@rentify.live")}  (desde {SENDER})']
    lines += [f'  {h.title():<20} {g["count"]:>4} partidas   USD {g["total_cents"] / 100:>12,.2f}' for h, g in groups]
    lines += [f'  {"Total":<20} {sum(g["count"] for _, g in groups):>4} partidas   USD {sum(g["total_cents"] for _, g in groups) / 100:>12,.2f}',
              f'Adjunto:       {", ".join(manifest.get("_files_sha256") or manifest.get("_csv_sha256", {}))}']
    return '\n'.join(lines)


def enviar(sender_factory, retry=False, folder=None, note='', confirm=None):
    entries = _log()
    test = _last(entries, 'prueba')
    if not test or test.get('verification') != 'VERIFIED':
        raise SystemExit('Primero debe enviarse y verificarse la prueba (--prueba y --verificar-prueba).')
    folder = Path(folder) if folder else latest_request()
    manifest = json.loads((folder / 'listado_solicitudes.json').read_text(encoding='utf-8'))
    recipient = manifest['_recipient']
    start, end = manifest['_statement_period']
    period = f'{_fmt_date(start)} – {_fmt_date(end)}'
    if confirm is not None and not confirm(resumen(manifest, folder)):
        raise SystemExit('Envío cancelado; no se envió nada.')
    kind = f'solicitud:{manifest["_request_id"]}'
    if any(e['kind'].startswith('solicitud:') and e['status'] == 'SENT'
           and (e['kind'] == kind or e.get('statement_period') == [start, end]) for e in entries):
        raise SystemExit(f'Ya se envió una solicitud para el statement {start} – {end}; no se repite.')
    _guard_uncertain(entries, kind, retry)
    groups = [(h, g) for h, g in manifest.items() if not h.startswith('_')]
    total_n, total = sum(g['count'] for _, g in groups), sum(g['total_cents'] for _, g in groups)
    lines = ([note, ''] if note else []) + ['Hi Richard,', '',
             f'We are closing the AMEX reconciliation for the statement {period}. The charges in the attached '
             'files are not yet recorded in AppFolio; charges already recorded are not included. As usual, you also answer '
             "for the charges on Armando Armas' card.", '', 'Card member - Charges - Amount (USD)']
    lines += [f'{h.title()} - {g["count"]} - {g["total_cents"] / 100:,.2f}' for h, g in groups]
    lines += [f'Total - {total_n} - {total / 100:,.2f}', '',
              'Please fill in the attached Excel file (the Card member column shows whose card each charge is on) and reply to this email with it attached:',
              '- Property: choose it from the drop-down list. If it is not listed, leave it blank and explain in Notes.',
              '- Unit / building: optional.',
              '- Purpose: only where the "Needed" column asks for it; briefly, what was purchased.',
              '- Split: if a charge belongs to more than one property, write property = amount; property = amount '
              '(amounts must add up to the charge). The "How to fill" sheet has an example.',
              "- Do not change the ID, date, merchant or amount columns; they link your answer to the charge.",
              "- Leave a row blank if you don't know yet; it stays pending.", '',
              'Your answers are reviewed by accounting before anything is recorded in AppFolio.', '', 'Thank you,', 'Accounting']
    m = EmailMessage()
    m['From'], m['To'], m['Reply-To'] = SENDER, recipient, SENDER
    m['Subject'] = f'AMEX {period}: {total_n} charges need property (USD {total / 100:,.2f})'
    m.set_content('\n'.join(lines))
    files = _attachments(manifest, folder)
    for name, data in files.items():
        if name.endswith('.xlsx'):
            m.add_attachment(data, maintype='application', subtype='vnd.openxmlformats-officedocument.spreadsheetml.sheet', filename=name)
        else:
            m.add_attachment(data, maintype='text', subtype='csv', filename=name)
    hashes = {name: hashlib.sha256(data).hexdigest() for name, data in files.items()}
    entry = _send(entries, kind, m, hashes, sender_factory)
    entry.update(request_id=manifest['_request_id'], statement_period=[start, end], folder=str(folder.relative_to(ROOT)) if folder.is_relative_to(ROOT) else str(folder),
                 verified_test=test['message_id_header'],
                 groups={h: dict(count=g['count'], total_cents=g['total_cents']) for h, g in groups}); _save(entries)
    return entry


def main():
    parser = argparse.ArgumentParser(description='Envío programático de la solicitud AMEX desde accounting@rentify.live')
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument('--prueba', action='store_true')
    action.add_argument('--verificar-prueba', action='store_true')
    action.add_argument('--enviar', action='store_true')
    parser.add_argument('--remitente', help='From observado en el correo de prueba recibido')
    parser.add_argument('--responder-a', help='Reply-To observado en el correo de prueba recibido')
    parser.add_argument('--token', help='Archivo del token de envío (por defecto RENTIFY_GMAIL_TOKEN_FILE)')
    parser.add_argument('--reintentar-incierto', action='store_true')
    parser.add_argument('--solicitud', help='Carpeta de la solicitud (por defecto la última en audit/solicitudes)')
    parser.add_argument('--nota', default='', help='Primera línea opcional del correo')
    parser.add_argument('--si', action='store_true', help='Envía sin pedir confirmación (el resumen se muestra igual)')
    args = parser.parse_args()
    token = args.token or os.environ.get('RENTIFY_GMAIL_TOKEN_FILE') or str(DEFAULT_TOKEN)
    factory = lambda: gmail_sender(token)
    if args.prueba:
        out = prueba(factory, args.reintentar_incierto)
    elif args.verificar_prueba:
        if not args.remitente or not args.responder_a:
            parser.error('--verificar-prueba requiere --remitente y --responder-a')
        out = verificar(args.remitente, args.responder_a)
    else:
        def confirm(text):
            print(text)
            if args.si:
                return True
            return input('\nEscriba ENVIAR para confirmar: ').strip() == 'ENVIAR'
        out = enviar(factory, args.reintentar_incierto, args.solicitud, args.nota, confirm)
    print(json.dumps({k: v for k, v in out.items() if k != 'attachments'} | {'attachments': list(out.get('attachments', {}))},
                     indent=2, ensure_ascii=False))


if __name__ == '__main__':
    main()
