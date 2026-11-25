"""Approved AMEX workflow shared by both manual entry points.

A locked, persistent run registry prevents duplicate batches. Changed input after
publication is blocked pending reconciliation with previous exports.
"""
import csv
import hashlib
import json
import os
import shutil
import sqlite3
from pathlib import Path
from scripts.config import AMEX_RAW_DIR, VENDOR_LEDGER, MAPPING_RULES, ENTITY_DICTIONARY, MASTER_DIR, CLEAN_DIR, AUDIT_DIR
from scripts.vendor_aliases import lookup_vendor_alias
from scripts.pipeline_simulator import initialize_simulation, run_pipeline_simulation
from scripts.reconciliation.appfolio_adapter import read_appfolio_ledger
from scripts.ingestion.amex_ledger_adapter import read_annotated_amex_csv
from scripts.persistence.ledger import connect
from scripts.provenance_reconciliation import initialize_registry, seed_pending, ready_for_rerun
from scripts.amex_decisions import load_decisions, legacy_confirmations, apply_decisions
from scripts import batch_registry


def _statement_period(source_path):
    raw=read_annotated_amex_csv(source_path,account_ref='AMEX',currency='USD')
    return batch_registry.statement_period(raw['records'])


def _precheck(source_path, confirmations, history, period, pending=None, ledger_path=None):
    """Validaciones deterministas antes de registrar un intento.

    Un bloqueo aquí no deja una ejecución interrumpida que requiera recuperación.
    """
    import tempfile
    from scripts.ingestion.legacy_business_adapter import apply_legacy_business_rules
    from scripts.rules_manager import RulesManager
    raw=read_annotated_amex_csv(source_path,account_ref='AMEX',currency='USD')
    plan=apply_legacy_business_rules(raw,RulesManager())
    batch_registry.separate_shared(plan,{c['provenance_hash']:c for c in raw['contexts']},pending)
    if history:
        batch_registry.guard_duplicates(plan,history)
    app=read_appfolio_ledger(ledger_path or VENDOR_LEDGER)
    with tempfile.TemporaryDirectory() as scratch:
        (Path(scratch)/'inbox').mkdir()
        apply_decisions(confirmations,plan,app['invoices'],scratch,lookup_vendor_alias,period=period)


def _execute(root, source_path, confirmations, fingerprint, *, history=None, period=None, pending=None, matched_elsewhere=(), ledger_path=None):
    from scripts.ingestion.legacy_business_adapter import apply_legacy_business_rules
    from scripts.rules_manager import RulesManager
    raw=read_annotated_amex_csv(source_path,account_ref='AMEX',currency='USD')
    assert raw['records'] and not raw['exceptions'], raw['audit']
    plan=apply_legacy_business_rules(raw,RulesManager())
    shared=batch_registry.separate_shared(plan,{c['provenance_hash']:c for c in raw['contexts']},pending)
    assert plan['records']
    if history:
        batch_registry.guard_duplicates(plan,history)
    classes={};identities={}
    for i,detail in enumerate(plan['details'],1):
     rule=dict(property_code=detail['property_resolved'],vendor_name=detail['vendor_name'],gl_account=detail['gl_account'],cash_account=detail['cash_account'],description=detail['merchant_original'],confidence=detail['vendor_score'])
     if 'DEFAULT_GL' in detail['flags']: rule['gl_account']='DEFAULT_GL'
     if len(detail['fractions'])>1: rule['property_code']='REVISAR PROP: PRORATION_PENDING'
     alias=lookup_vendor_alias(detail['merchant_original'])
     if alias:
      rule['merchant_raw']=alias.merchant_raw
      identities[i]=dict(merchant_raw=alias.merchant_raw,merchant_variant=alias.merchant_variant,location=alias.location)
     classes[i]=rule
    app=read_appfolio_ledger(ledger_path or VENDOR_LEDGER)
    assert not app['invalid_rows'],app['invalid_rows']
    # Decisiones confirmadas por el usuario: data/master/confirmed_amex_decisions.v2.json
    applied,skipped=apply_decisions(confirmations,plan,app['invoices'],root,lookup_vendor_alias,period=period)
    hints=tuple(confirmations.get('approved_business_plan_hints',[]))
    if period is None:
        period=batch_registry.statement_period(raw['records'])
    # Las decisiones humanas aplicadas prevalecen: sus transacciones y facturas no pasan por el matcher.
    decided=[x for x in confirmations['decisions'] if x['decision_id'] in applied]
    exclude_provenance={x['provenance_hash'] for x in decided}
    exclude_lines=set()
    for x in decided:
        if x['action']=='LINK_INVOICE':
            for inv in app['invoices']:
                if inv['reference']==x['invoice']['reference'] and inv['amount_cents']==x['invoice']['amount_cents']:
                    exclude_lines.update(inv['source_lines'])
    report=run_pipeline_simulation(root/'ledger.db',plan['records'],app['invoices']+app['other_accounts'],classes,root/'inbox',root/'processed',root/'failed',root/'exports',approved_business_plans=[d for d in plan['details'] if d['property_hint'] in hints],
        statement_details=plan['details'],appfolio=app,statement_period=period,exclude_provenance=exclude_provenance,exclude_lines=exclude_lines,exclude_documents=matched_elsewhere,require_confirmed_match=True)
    c=connect(root/'ledger.db')
    report['totals_by_state']={state:amount for state,amount in c.execute('SELECT eligibility_state,SUM(amount_cents) FROM allocations GROUP BY eligibility_state')}
    report['matches']=[json.loads(r[0]) for r in c.execute('SELECT match_details_json FROM invoice_matches')]
    report['input_fingerprint']=fingerprint
    report['merchant_identities']=identities
    report['applied_decisions']=applied
    report['skipped_decisions']=skipped
    report['shared_with_pending_batch']=shared
    assert report['coverage_audit']['valid']
    assert report['inbox']['files_failed']==0
    states=dict(c.execute('SELECT id,eligibility_state FROM allocations'))
    for i,detail in enumerate(plan['details'],1):
     detail['eligibility_state']=states[i]
    plan['matched_existing_summary']={'count':report['allocations_state'].get('MATCHED_EXISTING',0),'amount_cents':report['totals_by_state'].get('MATCHED_EXISTING',0)}
    from scripts.output.unresolved_properties_report import build_unresolved_properties_report
    report['property_report']=build_unresolved_properties_report(plan,root/'unresolved_properties.html')
    (root/'business_plan.json').write_text(json.dumps(plan,indent=2,ensure_ascii=False),encoding='utf-8')
    c.close()
    from scripts.output.reconciliation_report import build_reconciliation_report
    report['reconciliation_report']=build_reconciliation_report(plan,raw['contexts'],report,root/'ledger.db',source_path,root/'conciliacion_amex.xlsx',ledger_path=ledger_path or VENDOR_LEDGER,period=period)
    return report


def _publish(report, root):
    """Publish copies only; retain the immutable original batch and its checksum."""
    CLEAN_DIR.mkdir(parents=True, exist_ok=True)
    AUDIT_DIR.mkdir(parents=True, exist_ok=True)
    outputs = {}
    bulk_files = []
    for batch in report['export']['batches']:
        source = Path(batch['file_path'])
        conn = connect(root/'ledger.db')
        try:
            expected = conn.execute('SELECT file_hash FROM export_batches WHERE batch_id=?', (batch['batch_id'],)).fetchone()[0]
        finally:
            conn.close()
        if hashlib.sha256(source.read_bytes()).hexdigest() != expected:
            raise ValueError('El CSV reservado fue modificado')
        destination = CLEAN_DIR/source.name
        if not destination.exists() or destination.read_bytes() != source.read_bytes():
            temporary = destination.with_suffix('.tmp')
            shutil.copyfile(source, temporary)
            os.replace(temporary, destination)
        outputs['bulk'] = str(destination.resolve())
        bulk_files.append(dict(batch_id=batch['batch_id'], path=str(destination.resolve())))
    outputs['bulk_files'] = bulk_files
    reports = [('new_vendors_required.csv', AUDIT_DIR/'new_vendors_required.csv')]
    if (root/'conciliacion_amex.xlsx').exists():
        period = report.get('statement_period') or []
        suffix = '_'.join(period) if period else 'sin_periodo'
        reports.append(('conciliacion_amex.xlsx', AUDIT_DIR/f'conciliacion_amex_{suffix}.xlsx'))
    if not report.get('client_review'):
        reports.append(('unresolved_properties.html', AUDIT_DIR/'propiedades_sin_resolver_amex.html'))
    for name, destination in reports:
        temporary = destination.with_suffix('.tmp')
        shutil.copyfile(root/name, temporary)
        os.replace(temporary, destination)
        outputs[name] = str(destination.resolve())
    report['outputs'] = outputs
    temporary = AUDIT_DIR/'manual_pipeline_report.tmp'
    temporary.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding='utf-8')
    os.replace(temporary, AUDIT_DIR/'manual_pipeline_report.json')
    return report


def select_statement(statement_path=None):
    """Statement a procesar: el indicado, RENTIFY_STATEMENT, o el único CSV de la carpeta de entrada."""
    chosen = statement_path or os.environ.get('RENTIFY_STATEMENT')
    if chosen:
        path = Path(chosen).expanduser().resolve()
        if not path.is_file() or path.suffix.lower() != '.csv':
            raise ValueError(f'Statement no encontrado o no es CSV: {path}')
        return path
    sources = sorted(AMEX_RAW_DIR.glob('*.csv'))
    if len(sources) != 1:
        listed = '; '.join(p.name for p in sources) or 'ninguno'
        raise ValueError(f'Hay {len(sources)} CSV en {AMEX_RAW_DIR} ({listed}). Indique cuál procesar con --statement.')
    return sources[0]


def select_ledger(ledger_path=None):
    chosen = ledger_path or os.environ.get('RENTIFY_VENDOR_LEDGER')
    path = Path(chosen).expanduser().resolve() if chosen else VENDOR_LEDGER
    if not Path(path).is_file():
        raise ValueError(f'Vendor Ledger no encontrado: {path}')
    return Path(path)


def run_approved_pipeline(state_dir=None, *, review_config=None, statement_path=None, ledger_path=None):
    from scripts.review.pipeline import advance_review
    if review_config is None and os.environ.get('RENTIFY_REVIEW_CONFIG'):
        review_config = json.loads(Path(os.environ['RENTIFY_REVIEW_CONFIG']).read_text(encoding='utf-8-sig'))
    sources = [select_statement(statement_path)]
    ledger = select_ledger(ledger_path)
    decisions = MASTER_DIR/'confirmed_amex_decisions.v2.json'
    inputs = [sources[0], ledger, MAPPING_RULES, ENTITY_DICTIONARY, decisions]
    digest = hashlib.sha256()
    for path in inputs:
        digest.update(path.name.encode())
        digest.update(hashlib.sha256(path.read_bytes()).digest())
    fingerprint = digest.hexdigest()
    confirmations = load_decisions(decisions)
    state_dir = Path(state_dir or os.environ.get('RENTIFY_STATE_DIR') or
                     Path(os.environ['LOCALAPPDATA'])/'Rentify'/'financial_pipeline').resolve()
    state_dir.mkdir(parents=True, exist_ok=True)
    registry = sqlite3.connect(state_dir/'runs.db', isolation_level=None, timeout=30)
    try:
        registry.execute('CREATE TABLE IF NOT EXISTS runs (fingerprint TEXT PRIMARY KEY, root TEXT NOT NULL, report TEXT)')
        initialize_registry(registry)
        batch_registry.initialize(registry)
        registry.execute('BEGIN IMMEDIATE')
        batch_registry.sync_legacy_runs(registry)
        previous = registry.execute('SELECT fingerprint,root,report FROM runs WHERE fingerprint=?', (fingerprint,)).fetchone()
        if previous and previous[2]:
            batch_registry.check_reuse(registry, fingerprint)
            report = json.loads(previous[2])
            report['reused_existing_batch'] = True
            report = advance_review(Path(previous[1]), report, review_config)
            result = _publish(report, Path(previous[1]))
            registry.execute('UPDATE runs SET report=? WHERE fingerprint=?', (json.dumps(report), fingerprint))
            registry.execute('COMMIT')
            return result
        if previous:
            # A failed run is never discarded.  Its historical confirmations are
            # copied only as immutable PENDING reconciliation evidence in runs.db.
            seed_pending(registry, fingerprint, legacy_confirmations(confirmations),
                         evidence_hash=hashlib.sha256(decisions.read_bytes()).hexdigest())
            if not ready_for_rerun(registry, fingerprint):
                registry.execute('COMMIT')
                raise ValueError('Ejecución interrumpida: requiere reconciliar decisiones históricas antes de reintentar.')
            registry.execute('COMMIT')
            root = Path(previous[1])
            # A future resolution workflow supplies reconciled current provenance
            # here.  Until then all affected runs remain blocked above.
            raise ValueError('Recuperación preparada; falta aplicar resoluciones de procedencia aprobadas.')
        statement_sha = hashlib.sha256(sources[0].read_bytes()).hexdigest()
        period = _statement_period(sources[0])
        batch_registry.check_new_statement(registry, fingerprint=fingerprint, statement_sha256=statement_sha, period=period)
        history = batch_registry.exported_keys(registry, exclude_statement=statement_sha)
        pending = batch_registry.pending_transactions(registry, fingerprint)
        matched_elsewhere = batch_registry.documents_matched_elsewhere(registry, fingerprint)
        _precheck(sources[0], confirmations, history, period, pending, ledger)
        root = state_dir/fingerprint
        initialize_simulation(root)
        # Persist the attempt before execution so an interrupted run cannot be duplicated.
        registry.execute('INSERT INTO runs VALUES (?,?,NULL)', (fingerprint,str(root)))
        batch_registry.register_processing(registry, fingerprint=fingerprint, statement_path=sources[0],
            decisions_path=decisions, input_files=[{'path':str(p), 'sha256':hashlib.sha256(p.read_bytes()).hexdigest()} for p in inputs],
            period=period, root=root, state_dir=state_dir)
        registry.execute('COMMIT')
        registry.execute('BEGIN IMMEDIATE')
        report = _execute(root, sources[0], confirmations, fingerprint, history=history, period=period, pending=pending, matched_elsewhere=matched_elsewhere, ledger_path=ledger)
        report['execution_mode'] = 'approved_manual_amex'
        report['simulation'] = False
        report['input_files'] = [{'path':str(p), 'sha256':hashlib.sha256(p.read_bytes()).hexdigest()} for p in inputs]
        report['statement_period'] = list(period)
        batch_registry.record_completion(registry, fingerprint=fingerprint, statement_sha256=statement_sha, root=root, report=report)
        archived = batch_registry.supersede_previous(registry, fingerprint=fingerprint, state_dir=state_dir)
        report['superseded_batches'] = [m['fingerprint'] for m in archived]
        registry.execute('UPDATE runs SET report=? WHERE fingerprint=?', (json.dumps(report), fingerprint))
        registry.execute('COMMIT')
        batch_registry.remove_temporaries(archived, state_dir)
        # A review configuration/delivery failure must not strand a completed
        # accounting run as an interrupted ingestion. Resume from this checkpoint.
        registry.execute('BEGIN IMMEDIATE')
        report = advance_review(root, report, review_config)
        registry.execute('UPDATE runs SET report=? WHERE fingerprint=?', (json.dumps(report), fingerprint))
        registry.execute('COMMIT')
        return _publish(report, root)
    finally:
        registry.close()
