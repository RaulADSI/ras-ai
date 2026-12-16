import hashlib
import json

import pytest

from scripts.review import enviar_solicitud_amex as env


def _setup(tmp_path, monkeypatch):
    sol = tmp_path / 'solicitudes'; req = sol / '20261017_20261116'; req.mkdir(parents=True)
    (req / 'solicitud_richard.csv').write_text('ID\nR1\n', encoding='utf-8')
    manifest = {'RICHARD LIBUTTI': dict(count=1, total_cents=500, items=[]), '_request_id': 'req-v3',
                '_recipient': 'ricky@rentify.live', '_statement_period': ['2026-10-17', '2026-11-16'],
                '_files_sha256': {'solicitud_richard.csv': hashlib.sha256(b'ID\nR1\n').hexdigest()}}
    (req / 'listado_solicitudes.json').write_text(json.dumps(manifest), encoding='utf-8')
    monkeypatch.setattr(env, 'SOLICITUDES', sol)
    monkeypatch.setattr(env, 'LOG', tmp_path / 'envios.json')
    sent = []
    def factory():
        def send(message):
            sent.append(message)
            return f'gmail-{len(sent)}'
        return send
    return sent, factory


def test_test_send_only_to_accounting_and_real_send_requires_verification(tmp_path, monkeypatch):
    sent, factory = _setup(tmp_path, monkeypatch)
    entry = env.prueba(factory)
    assert sent[-1]['To'] == 'accounting@rentify.live' and sent[-1]['From'] == 'accounting@rentify.live'
    assert sent[-1]['Reply-To'] == 'accounting@rentify.live' and 'PRUEBA Rentify' in sent[-1]['Subject']
    assert entry['verification'] == 'PENDING' and len(sent) == 1
    with pytest.raises(SystemExit, match='verificarse'):
        env.enviar(factory)
    assert env.verificar('Melissa <melirams@gmail.com>', 'accounting@rentify.live')['verification'] == 'FAILED'
    with pytest.raises(SystemExit):
        env.enviar(factory)
    assert env.verificar('Accounting <accounting@rentify.live>', 'accounting@rentify.live')['verification'] == 'VERIFIED'
    out = env.enviar(factory, note='Please reply to this email.')
    message = sent[-1]
    assert message['To'] == 'ricky@rentify.live' and message['Reply-To'] == 'accounting@rentify.live'
    assert message['Subject'].startswith('AMEX 10/17/2026 – 11/16/2026')
    assert message.get_body(('plain',)).get_content().startswith('Please reply to this email.')
    assert [p.get_filename() for p in message.iter_attachments()] == ['solicitud_richard.csv']
    assert out['attachments'] == {'solicitud_richard.csv': hashlib.sha256(b'ID\nR1\n').hexdigest()}
    with pytest.raises(SystemExit, match='(?i)ya se envió'):
        env.enviar(factory)
    assert len(sent) == 2
    assert 'token' not in (tmp_path / 'envios.json').read_text(encoding='utf-8').lower()


def test_uncertain_result_blocks_automatic_retry(tmp_path, monkeypatch):
    sent, factory = _setup(tmp_path, monkeypatch)
    def failing():
        def send(message):
            raise TimeoutError()
        return send
    with pytest.raises(SystemExit, match='incierto'):
        env.prueba(failing)
    with pytest.raises(SystemExit, match='rfc822msgid'):
        env.prueba(factory)
    assert env.prueba(factory, retry=True)['status'] == 'SENT'


def test_changed_attachment_is_not_sent(tmp_path, monkeypatch):
    sent, factory = _setup(tmp_path, monkeypatch)
    env.prueba(factory); env.verificar('accounting@rentify.live', 'accounting@rentify.live')
    (tmp_path / 'solicitudes' / '20261017_20261116' / 'solicitud_richard.csv').write_text('ID\nR1,edited\n', encoding='utf-8')
    with pytest.raises(SystemExit, match='cambió'):
        env.enviar(factory)
    assert len(sent) == 1


def test_gmail_rejection_is_recorded_with_status_and_allows_retry(tmp_path, monkeypatch):
    sent, factory = _setup(tmp_path, monkeypatch)
    class Resp: status = 403
    class HttpError(Exception):
        resp = Resp()
        content = b'{"error": {"message": "Request had insufficient authentication scopes.", "errors": [{"reason": "insufficientPermissions"}]}}'
    def rejecting():
        def send(message):
            raise HttpError()
        return send
    with pytest.raises(SystemExit, match='HTTP 403'):
        env.prueba(rejecting)
    entry = json.loads((tmp_path / 'envios.json').read_text(encoding='utf-8'))[0]
    assert entry['status'] == 'REJECTED' and entry['reason'].startswith('Request had insufficient')
    assert env.prueba(factory)['status'] == 'SENT'


def test_missing_token_is_not_uncertain(tmp_path, monkeypatch):
    sent, factory = _setup(tmp_path, monkeypatch)
    def missing():
        raise FileNotFoundError(2, 'No such file', 'C:/x/token.json')
    with pytest.raises(SystemExit, match='No se envió nada'):
        env.prueba(missing)
    assert not (tmp_path / 'envios.json').exists()


def test_same_statement_sent_under_other_request_is_not_resent(tmp_path, monkeypatch):
    sent, factory = _setup(tmp_path, monkeypatch)
    env.prueba(factory); env.verificar('accounting@rentify.live', 'accounting@rentify.live')
    log = json.loads((tmp_path / 'envios.json').read_text(encoding='utf-8'))
    log.append(dict(kind='solicitud:old-v4', status='SENT', statement_period=['2026-10-17', '2026-11-16']))
    (tmp_path / 'envios.json').write_text(json.dumps(log), encoding='utf-8')
    with pytest.raises(SystemExit, match='Ya se envió'):
        env.enviar(factory)
    assert len(sent) == 1


def test_send_shows_summary_and_requires_confirmation(tmp_path, monkeypatch):
    sent, factory = _setup(tmp_path, monkeypatch)
    env.prueba(factory); env.verificar('accounting@rentify.live', 'accounting@rentify.live')
    shown = []
    with pytest.raises(SystemExit, match='cancelado'):
        env.enviar(factory, confirm=lambda text: shown.append(text) or False)
    assert len(sent) == 1
    assert '2026-10-17 a 2026-11-16' in shown[0] and 'ricky@rentify.live' in shown[0] and 'USD' in shown[0] and 'Total' in shown[0]
    env.enviar(factory, confirm=lambda text: True)
    assert len(sent) == 2
