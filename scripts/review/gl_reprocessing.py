"""Opt-in GL reprocessing for already applied client decisions.

The caller supplies trusted client/rule GL inputs with evidence references.
No production orchestrator invokes this module automatically.
"""
import json
import uuid

from scripts.review.service import ReviewService, digest, encoded, utcnow
from scripts.review.vendor_gl import resolve_gl, missing
from scripts.review.worker import _TransactionalLedger, pending_classifications
from scripts.reconciliation.engine import ReconciliationEngine


def reprocess_gl(conn, directory, invoices, allocation_ids, *, gl_inputs=None):
    if not isinstance(invoices, list):
        raise ValueError('Verified complete invoice snapshot required')
    ids = list(allocation_ids)
    if not ids or any(type(i) is not int for i in ids) or len(set(ids)) != len(ids):
        raise ValueError('Explicit unique allocation IDs required')
    gl_inputs = gl_inputs or {}
    service = ReviewService(conn)
    results = {}
    with service.ledger._atomic():
        ledger = _TransactionalLedger(conn)
        classifications = pending_classifications(conn)
        prepared, targets = [], set()
        for allocation_id in ids:
            row = conn.execute('''SELECT a.transaction_id,a.vendor_name,a.gl_account,a.description,a.eligibility_state,
                d.decision_id,i.context_json,i.status FROM allocations a
                JOIN review_decision_allocations da ON da.allocation_id=a.id
                JOIN client_decisions d ON d.decision_id=da.decision_id
                JOIN review_items i ON i.item_id=d.item_id WHERE a.id=?''', (allocation_id,)).fetchall()
            if len(row) != 1 or row[0][7] != 'PROCESSED':
                raise ValueError('GL resolution requires one already applied client decision')
            tx, vendor, existing_gl, merchant, state, decision_id, context_json, _ = row[0]
            inputs = gl_inputs.get(allocation_id, {})
            if set(inputs) - {'client_gl','rule_gl','client_reference','rule_reference'}:
                raise ValueError('Unknown trusted GL input')
            for prefix in ('client','rule'):
                if not missing(inputs.get(prefix+'_gl')) and not inputs.get(prefix+'_reference'):
                    raise ValueError('Explicit GL requires an evidence reference')
            key = digest(encoded(dict(allocation_id=allocation_id, decision_id=decision_id,
                                      directory=directory.source_sha256, inputs=inputs,
                                      invoices=invoices, policy='vendor-gl-v1')))
            old = conn.execute('SELECT result_json FROM review_gl_resolutions WHERE allocation_id=? AND input_hash=?',
                               (allocation_id,key)).fetchone()
            if old:
                results[allocation_id] = dict(json.loads(old[0]), duplicate=True)
                continue
            ledger._reviewable(allocation_id)
            context = json.loads(context_json)
            classification = dict(classifications.get(allocation_id, context['classification']))
            outcome = resolve_gl(directory, vendor_name=vendor, merchant_raw=merchant,
                                 client_gl=inputs.get('client_gl'), rule_gl=inputs.get('rule_gl'))
            # Never relabel an existing explicit value as a fallback. Callers
            # must identify its authorized source before an automatic change.
            if not missing(existing_gl) and missing(inputs.get('client_gl')) and missing(inputs.get('rule_gl')):
                outcome.update(gl_account=existing_gl, gl_source='EXISTING_UNATTRIBUTED')
                outcome['blockers'].append('REQUIRES_GL_SOURCE')
            prior_blockers = [flag for meta, in conn.execute("SELECT metadata_json FROM exceptions WHERE allocation_id=? AND status='PENDING'", (allocation_id,))
                              for flag in json.loads(meta).get('blockers', [])]
            retained = [flag for flag in context['blockers'] + prior_blockers if flag not in
                        ('DEFAULT_GL','LOW_VENDOR_CONFIDENCE','REQUIRES_VENDOR','REQUIRES_GL','REQUIRES_GL_SOURCE')]
            blockers = sorted(set(retained + outcome['blockers']))
            classification.update(vendor_name=outcome['vendor_name'],
                                  gl_account=outcome['gl_account'] or 'DEFAULT_GL', gl_source=outcome['gl_source'])
            if outcome['vendor_evidence']:
                classification['confidence'] = 100
            evidence = dict(outcome, input_references=inputs, retained_blockers=retained,
                            transaction_id=tx, decision_id=decision_id, previous_gl=existing_gl)
            if blockers:
                reason = 'REQUIRES_VENDOR' if 'REQUIRES_VENDOR' in blockers else blockers[0]
                ledger.create_exception(allocation_id, f'reconciliation_{allocation_id}', reason,
                                        dict(blockers=blockers, classification=classification, gl_resolution=evidence))
                results[allocation_id] = dict(eligibility='REVIEW_REQUIRED', blockers=blockers, gl_source=outcome['gl_source'])
            else:
                classifications[allocation_id] = classification
                targets.add(allocation_id)
            prepared.append((allocation_id, decision_id, key, evidence))
        if targets:
            reconciled = ReconciliationEngine(ledger).run(invoices, classifications, allocation_ids=targets)
            for allocation_id, state in reconciled.items():
                results[allocation_id] = dict(eligibility=state, gl_source=classifications[allocation_id]['gl_source'])
        for allocation_id, decision_id, key, evidence in prepared:
            conn.execute('INSERT INTO review_gl_resolutions VALUES (?,?,?,?,?,?,?,?,?)',
                         (uuid.uuid4().hex, allocation_id, decision_id, key, evidence['gl_source'], evidence['gl_account'],
                          encoded(evidence), encoded(results[allocation_id]), utcnow()))
            ledger._audit('VENDOR_GL_RESOLVED', dict(allocation_id=allocation_id, evidence=evidence, result=results[allocation_id]))
    return results
