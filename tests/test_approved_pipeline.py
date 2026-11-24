import json
import pytest
from scripts import approved_pipeline as pipeline


def test_repeat_reuses_batch_and_changed_input_is_blocked(tmp_path, monkeypatch):
    raw=tmp_path/'raw'; raw.mkdir()
    (raw/'amex.csv').write_text('source')
    monkeypatch.setattr(pipeline, 'AMEX_RAW_DIR', raw)
    for name in ('VENDOR_LEDGER','MAPPING_RULES','ENTITY_DICTIONARY'):
        p=tmp_path/name; p.write_text('data'); monkeypatch.setattr(pipeline,name,p)
    (tmp_path/'confirmed_amex_decisions.v2.json').write_text('{"schema_version":2,"decisions":[]}')
    monkeypatch.setattr(pipeline,'MASTER_DIR',tmp_path)
    calls=[]
    def execute(*args):
        calls.append(1)
        return {'export':{'batches':[{'batch_id':'same-batch'}]}}
    monkeypatch.setattr(pipeline,'_execute',execute)
    monkeypatch.setattr(pipeline,'_publish',lambda report,root:report)
    first=pipeline.run_approved_pipeline(tmp_path/'state')
    second=pipeline.run_approved_pipeline(tmp_path/'state')
    assert len(calls)==1
    assert first['export']==second['export']
    assert second['reused_existing_batch']
    (raw/'amex.csv').write_text('changed')
    with pytest.raises(ValueError,match='archivos cambiaron'):
        pipeline.run_approved_pipeline(tmp_path/'state')
    assert len(calls)==1


def test_failed_run_cannot_create_second_batch(tmp_path,monkeypatch):
    raw=tmp_path/'raw'; raw.mkdir(); (raw/'amex.csv').write_text('source')
    monkeypatch.setattr(pipeline,'AMEX_RAW_DIR',raw)
    for name in ('VENDOR_LEDGER','MAPPING_RULES','ENTITY_DICTIONARY'):
        p=tmp_path/name; p.write_text('data'); monkeypatch.setattr(pipeline,name,p)
    (tmp_path/'confirmed_amex_decisions.v2.json').write_text('{"schema_version":2,"decisions":[]}')
    monkeypatch.setattr(pipeline,'MASTER_DIR',tmp_path)
    def fail(*args): raise RuntimeError('interrupted')
    monkeypatch.setattr(pipeline,'_execute',fail)
    with pytest.raises(RuntimeError): pipeline.run_approved_pipeline(tmp_path/'state')
    with pytest.raises(ValueError,match='interrumpida'):
        pipeline.run_approved_pipeline(tmp_path/'state')


def test_review_failure_preserves_completed_run_and_retries_on_cached_run(tmp_path, monkeypatch):
    from scripts.review import pipeline as review
    raw = tmp_path/'raw'; raw.mkdir(); (raw/'amex.csv').write_text('source')
    monkeypatch.setattr(pipeline, 'AMEX_RAW_DIR', raw)
    for name in ('VENDOR_LEDGER','MAPPING_RULES','ENTITY_DICTIONARY'):
        path = tmp_path/name; path.write_text('data'); monkeypatch.setattr(pipeline, name, path)
    (tmp_path/'confirmed_amex_decisions.v2.json').write_text('{"schema_version":2,"decisions":[]}')
    monkeypatch.setattr(pipeline, 'MASTER_DIR', tmp_path)
    executes, advances = [], []
    def execute(*args):
        executes.append(1)
        return {'export': {'batches': []}}
    def advance(root, report, config):
        advances.append(1)
        if len(advances) == 1:
            raise ValueError('Invalid review catalog')
        report['client_review'] = [{'request_id': 'persistent-request'}]
        return report
    monkeypatch.setattr(pipeline, '_execute', execute)
    monkeypatch.setattr(pipeline, '_publish', lambda report, root: report)
    monkeypatch.setattr(review, 'advance_review', advance)
    with pytest.raises(ValueError, match='catalog'):
        pipeline.run_approved_pipeline(tmp_path/'state')
    resumed = pipeline.run_approved_pipeline(tmp_path/'state')
    assert len(executes) == 1 and len(advances) == 2
    assert resumed['client_review'][0]['request_id'] == 'persistent-request'
