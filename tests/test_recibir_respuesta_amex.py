import base64
import json

from scripts.review import recibir_respuesta_amex as rec


class _Exec:
    def __init__(self, value): self.value = value
    def execute(self): return self.value


class _Service:
    def __init__(self, thread):
        self.thread = thread
    def users(self): return self
    def messages(self): return self
    def threads(self): return self
    def attachments(self): return self
    def get(self, userId, id, format=None, messageId=None):
        if messageId:
            return _Exec(dict(data=base64.urlsafe_b64encode(b'ID,Property\nR1,361 Sharar\n').decode()))
        if format == 'minimal':
            return _Exec(dict(threadId='t1'))
        return _Exec(self.thread)


def _msg(mid, sender, parts):
    return dict(id=mid, payload=dict(headers=[dict(name='From', value=sender), dict(name='Date', value='Thu, 26 Nov 2026')], parts=parts))


def test_downloads_only_csv_replies_from_others_once(tmp_path, monkeypatch):
    sol = tmp_path / 'sol'; sol.mkdir()
    (sol / 'envios_programaticos.json').write_text(json.dumps([dict(kind='solicitud:req-v3', status='SENT', gmail_id='m0', request_id='req-v3')]))
    monkeypatch.setattr(rec, 'SENT_LOG', sol / 'envios_programaticos.json')
    monkeypatch.setattr(rec, 'RESPONSES', sol / 'respuestas'); monkeypatch.setattr(rec, 'RECEIVED_LOG', sol / 'respuestas' / 'log.json')
    thread = dict(messages=[
        _msg('m0', 'accounting@rentify.live', [dict(filename='solicitud.csv', body=dict(data='x'))]),
        _msg('m1', 'Richard <ricky@rentify.live>', [dict(filename='', parts=[dict(filename='respuesta richard.csv', body=dict(attachmentId='a1')),
                                                                              dict(filename='foto.png', body=dict(attachmentId='a2'))])]),
        _msg('m2', 'Accounting <accounting@rentify.live>', [dict(filename='otro.csv', body=dict(attachmentId='a3'))])])
    out = rec.receive(_Service(thread))
    assert [r['attachment'] for r in out['new']] == ['respuesta richard.csv']
    saved = sol / 'respuestas' / out['new'][0]['saved_as']
    assert saved.read_bytes() == b'ID,Property\nR1,361 Sharar\n' and out['new'][0]['sender'].endswith('<ricky@rentify.live>')
    assert rec.receive(_Service(thread))['new'] == []
