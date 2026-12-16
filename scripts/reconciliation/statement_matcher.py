"""Conciliación por transacción contra AppFolio: individual, distribuida y agrupada.

Reúne las capacidades ya desarrolladas (candidatos individuales y subconjuntos
de distribuciones sin referencia del reporte M1, y búsqueda de compras agrupadas)
para que el pipeline principal las use antes de decidir qué se exporta.

Reglas, en orden:
1. Individual: el importe de la transacción coincide exactamente con una factura
   o con un subconjunto exacto de líneas de una distribución sin referencia, del
   mismo proveedor, a no más de MAX_DATE_GAP días.
2. Agrupada: varias transacciones del mismo proveedor suman exactamente una
   factura o distribución completa (incluye compras netas de un crédito).
3. Compensación: una compra y un crédito del mismo proveedor e importe opuesto,
   sin factura en AppFolio, se explican entre sí.
Cada línea de AppFolio se usa una sola vez. Si hay más de una explicación posible,
el resultado es AMBIGUOUS y nunca se elige arbitrariamente. La fecha es evidencia:
entre varias facturas, sólo decide cuando exactamente una tiene la fecha del cargo
y las demás quedan fuera del período del statement.
"""
import hashlib
import json
import re
import unicodedata
from datetime import date

from scripts.review.grouped_purchase_match import MAX_GROUP_SEARCH_TRANSACTIONS, evaluate_grouped_invoice
from scripts.review.g4_appfolio_match_report import _exact_distribution_subsets, _vendor_key
from scripts.reconciliation.engine import normalize_vendor

MAX_DATE_GAP = 15
GROUP_WINDOWS = (0, 3, 7, 15)
WHOLE_POPULATION_WINDOW = 31  # sólo para la regla de suma total (única con importes positivos)
COMPENSATION_DAYS = 31
EVIDENCE_WINDOW = 60  # candidatos fuera de ventana: se muestran como evidencia, nunca se vinculan solos
_STOP = {'THE', 'INC', 'LLC', 'CO', 'CORP', 'OF', 'AND', 'COM'}


def _tokens(value):
    folded = unicodedata.normalize('NFKD', str(value or '')).encode('ascii', 'ignore').decode('ascii').upper()
    return re.sub(r'[^A-Z0-9]+', ' ', folded).split()


def vendor_compatible(detail, payee):
    """Identidad de proveedor determinista: regla aprobada, familia explícita o nombre contenido."""
    if normalize_vendor(detail['vendor_name']) == normalize_vendor(payee):
        return 'resolved_vendor'
    if _vendor_key(detail['merchant_original']) == _vendor_key(payee):
        return 'merchant_family'
    wanted = [t for t in _tokens(payee) if t not in _STOP and len(t) >= 3]
    have = _tokens(detail['merchant_original'])
    if wanted and all(any(h.startswith(w) for h in have) for w in wanted):
        return 'payee_name_in_merchant'
    return None


def _properties(detail):
    props = {f['property_code'] for f in detail.get('fractions', [])}
    return set() if any(not p or 'REVISAR' in p.upper() for p in props) else props


def _d(value):
    return date.fromisoformat(value)


def _id(*parts):
    return hashlib.sha256(json.dumps(parts, sort_keys=True, ensure_ascii=False).encode('utf-8')).hexdigest()[:40]


def _documents(appfolio):
    """Facturas y distribuciones de la cuenta Amex, con sus líneas de origen."""
    docs = []
    for inv in appfolio['invoices']:
        if inv.get('review_only'):
            continue
        docs.append(dict(doc_id=inv['invoice_id'], kind='invoice', vendor=inv['vendor_name'], reference=inv['reference'],
                         bill_date=inv.get('bill_date') or inv['date'], paid_date=inv['date'] if inv.get('date_basis') == 'Paid Date' else None,
                         amount_cents=inv['amount_cents'], lines=tuple(sorted(inv['source_lines'])), properties=list(inv['properties']),
                         line_items=None, source_file_hash=inv.get('source_file_hash')))
    for pool in appfolio['unreferenced_distribution_pools']:
        items = [dict(line=i['line'], amount_cents=i['amount_cents'], property=i['property'], paid_cents=i.get('paid_cents', 0),
                      unpaid_cents=i.get('unpaid_cents', 0)) for i in pool['line_items']]
        docs.append(dict(doc_id=pool['pool_id'], kind='distribution', vendor=pool['vendor_name'], reference='',
                         bill_date=pool['bill_date'], paid_date=pool['date'] if pool.get('date_basis') == 'Paid Date' else None,
                         amount_cents=sum(i['amount_cents'] for i in items), lines=tuple(sorted(i['line'] for i in items)),
                         properties=[i['property'] for i in items], line_items=items, source_file_hash=pool.get('source_file_hash')))
    return docs


def document_key(vendor, reference, bill_date, amount_cents):
    """Identidad por contenido de un documento vinculado; no depende de los números de línea del export."""
    return '|'.join([normalize_vendor(vendor), (reference or '').strip(), bill_date, str(amount_cents)])


def _candidate(doc, lines, amount, gap, how, subset=False):
    return dict(doc_id=doc['doc_id'], kind=doc['kind'] + ('_subset' if subset else ''), vendor=doc['vendor'], reference=doc['reference'],
                bill_date=doc['bill_date'], paid_date=doc['paid_date'], amount_cents=amount, lines=tuple(sorted(lines)),
                date_gap_days=gap, vendor_rule=how, source_file_hash=doc['source_file_hash'])


def _block_subsets(line_items, amount_cents):
    """Tramos de líneas consecutivas de importe casi igual y propiedades distintas que suman el cargo.

    Es la forma en que se registra un cargo repartido por edificios; la búsqueda general de combinaciones
    sólo devuelve dos soluciones y puede no incluirlo.
    """
    items = sorted(line_items, key=lambda i: i['line'])
    out = []
    for start in range(len(items)):
        total, properties = 0, set()
        for end in range(start, len(items)):
            item = items[end]
            if end > start and (item['line'] != items[end - 1]['line'] + 1
                                or abs(item['amount_cents'] - items[start]['amount_cents']) > 1):
                break
            if item['property'] in properties:
                break
            properties.add(item['property'])
            total += item['amount_cents']
            if end > start and total == amount_cents:
                out.append(items[start:end + 1])
    return out


def _individual_candidates(detail, docs, taken=frozenset()):
    out, seen = [], set()
    for doc in docs:
        how = vendor_compatible(detail, doc['vendor'])
        if not how:
            continue
        gap = (_d(doc['bill_date']) - _d(detail['date'])).days
        if abs(gap) > MAX_DATE_GAP:
            continue
        if doc['amount_cents'] == detail['amount_cents']:
            key = doc['lines']
            if key not in seen:
                seen.add(key); out.append(_candidate(doc, doc['lines'], doc['amount_cents'], gap, how))
            continue
        if doc['kind'] == 'distribution':
            for subset in list(_exact_distribution_subsets(doc['line_items'], detail['amount_cents'])) + \
                    _block_subsets(doc['line_items'], detail['amount_cents']):
                lines = tuple(sorted(i['line'] for i in subset))
                if document_key(doc['vendor'], doc['reference'], doc['bill_date'], detail['amount_cents']) in taken:
                    continue
                if len(lines) >= 2 and lines not in seen:
                    seen.add(lines); out.append(_candidate(doc, lines, detail['amount_cents'], gap, how, subset=True))
    return out


def _resolve_by_date(detail, candidates, period):
    """Entre varias facturas, decide sólo si una tiene la fecha del cargo y las otras quedan fuera del período."""
    same_day = [c for c in candidates if c['date_gap_days'] == 0]
    others = [c for c in candidates if c['date_gap_days'] != 0]
    if len(same_day) == 1 and period and all(not (period[0] <= c['bill_date'] <= period[1]) for c in others):
        return same_day[0], others
    return None, candidates


def match_statement(details, appfolio, *, period, exclude_lines=(), exclude_provenance=(), exclude_documents=()):
    """Devuelve un resultado por transacción. No escribe nada; el pipeline lo persiste.

    exclude_documents: claves de contenido de documentos ya vinculados por otros lotes.
    """
    taken = frozenset(exclude_documents)
    docs = [d for d in _documents(appfolio) if document_key(d['vendor'], d['reference'], d['bill_date'], d['amount_cents']) not in taken]
    used = set(exclude_lines)
    results = {}
    pending = [d for d in details if d['provenance_hash'] not in set(exclude_provenance)]
    # 1) individual, iterativo: los reclamos se recalculan después de cada resolución
    cands = {d['provenance_hash']: _individual_candidates(d, docs, taken) for d in pending}
    by_ph = {d['provenance_hash']: d for d in pending}
    pool_of_line = {line: doc['doc_id'] for doc in docs if doc['kind'] == 'distribution' for line in doc['lines']}
    deferred = {}

    def live(ph):
        return [c for c in cands[ph] if not used.intersection(c['lines'])]

    def container(candidates):
        pools = {pool_of_line.get(line) for c in candidates for line in c['lines']}
        return pools.pop() if len(pools) == 1 and None not in pools else None

    changed = True
    while changed:
        changed = False
        open_ph = [ph for ph in by_ph if ph not in results and ph not in deferred]
        claims = {}
        for ph in open_ph:
            for c in live(ph):
                for line in c['lines']:
                    claims.setdefault(line, set()).add(ph)
        for ph in open_ph:
            cs = live(ph)
            if not cs:
                continue
            rivals = set().union(*(claims.get(line, set()) for c in cs for line in c['lines'])) - {ph}
            chosen, alternatives = (cs[0], []) if len(cs) == 1 else _resolve_by_date(by_ph[ph], cs, period)
            resolution = 'single_candidate' if len(cs) == 1 else 'same_day_others_outside_period'
            if chosen is None:
                whole = [c for c in cs if not c['kind'].endswith('_subset')]
                if len(whole) == 1 and all(c['kind'].endswith('_subset') for c in cs if c is not whole[0]):
                    # Una factura completa con el importe exacto es evidencia más fuerte que recortar otra distribución.
                    chosen, alternatives = whole[0], [c for c in cs if c is not whole[0]]
                    resolution = 'whole_document_over_distribution_subset'
            if chosen is not None and not (set().union(*(claims.get(line, set()) for line in chosen['lines'])) - {ph}):
                used.update(chosen['lines'])
                results[ph] = dict(status='MATCHED', method='individual', document=chosen, resolution=resolution,
                                   discarded_alternatives=alternatives)
                changed = True
                break
    # Reparto por edificios: dentro de una distribución, la combinación que es un bloque de líneas consecutivas
    # de importe casi igual (una por propiedad) es la forma en que se registra un cargo repartido. Si un cargo
    # tiene exactamente un bloque y ningún otro cargo abierto reclama esas líneas como bloque, ese es su vínculo.
    line_info = {i['line']: i for doc in docs if doc['kind'] == 'distribution' for i in doc['line_items']}

    def is_block(c):
        lines = sorted(c['lines'])
        items = [line_info.get(line) for line in lines]
        if not c['kind'].endswith('_subset') or len(lines) < 2 or None in items:
            return False
        amounts = [i['amount_cents'] for i in items]
        properties = [i['property'] for i in items]
        return (lines == list(range(lines[0], lines[0] + len(lines))) and max(amounts) - min(amounts) <= 1
                and len(set(properties)) == len(properties))

    changed = True
    while changed:
        changed = False
        open_ph = [ph for ph in by_ph if ph not in results]
        blocks = {ph: [c for c in live(ph) if is_block(c)] for ph in open_ph}
        for ph in open_ph:
            if len(blocks[ph]) != 1:
                continue
            block = blocks[ph][0]
            if any(set(block['lines']) & set(x['lines']) for r in open_ph if r != ph for x in blocks[r]):
                continue
            used.update(block['lines'])
            results[ph] = dict(status='MATCHED', method='individual', document=block, resolution='equal_split_block',
                               discarded_alternatives=[c for c in cands[ph] if c['lines'] != block['lines']])
            changed = True
            break
    # Fecha como evidencia en conjuntos idénticos: si cada cargo tiene exactamente una factura del mismo día
    # y cada factura candidata tiene exactamente un cargo del mismo día, la asignación uno a uno es única.
    clusters = {}
    for ph in [ph for ph in by_ph if ph not in results]:
        cs = live(ph)
        if len(cs) > 1 and all(not c['kind'].endswith('_subset') for c in cs):
            clusters.setdefault(frozenset(c['lines'] for c in cs), []).append(ph)
    for key, members in clusters.items():
        if len(members) != len(key):
            continue
        pairs = {}
        for ph in members:
            same = [c for c in live(ph) if c['date_gap_days'] == 0]
            if len(same) != 1:
                break
            pairs[ph] = same[0]
        else:
            if len({c['lines'] for c in pairs.values()}) == len(members):
                for ph, c in pairs.items():
                    used.update(c['lines'])
                    results[ph] = dict(status='MATCHED', method='individual', document=c, resolution='same_day_one_to_one',
                                       discarded_alternatives=[x for x in cands[ph] if x['lines'] != c['lines']])
    # Lo que queda sin resolver individualmente
    for ph in [ph for ph in by_ph if ph not in results]:
        cs = live(ph)
        if not cs:
            continue
        open_rivals = {r for c in cs for line in c['lines'] for r in by_ph if r != ph and r not in results
                       and any(line in x['lines'] for x in live(r))}
        pool = container(cs)
        if pool and all(container(live(r)) == pool for r in open_rivals):
            # Todas las explicaciones posibles están dentro de una sola distribución:
            # decide la búsqueda agrupada sobre la distribución completa.
            deferred[ph] = cs
        else:
            results[ph] = dict(status='AMBIGUOUS', reason='MULTIPLE_APPFOLIO_CANDIDATES' if len(cs) > 1 else 'CANDIDATE_CLAIMED_BY_OTHER_TRANSACTION',
                               candidates=cs, rivals=sorted(open_rivals))
    # 2) agrupada: documentos completos no usados contra transacciones sin explicación
    open_tx = [d for d in pending if d['provenance_hash'] not in results]
    group_hits = []
    search_limited = {}
    for doc in docs:
        if used.intersection(doc['lines']) or (doc['kind'] == 'invoice' and len(doc['lines']) < 2 and not doc['reference']):
            continue
        population = [d for d in open_tx if vendor_compatible(d, doc['vendor'])]
        doc_props = set(doc['properties'])
        limited = False
        for window in GROUP_WINDOWS + (WHOLE_POPULATION_WINDOW,):
            members = [d for d in population if abs((_d(doc['bill_date']) - _d(d['date'])).days) <= window]
            if window == WHOLE_POPULATION_WINDOW or limited:
                if window != WHOLE_POPULATION_WINDOW:
                    continue
                members = [d for d in members if _properties(d) and _properties(d) <= doc_props]
                if len(members) >= 2 and all(m['amount_cents'] > 0 for m in members) and sum(m['amount_cents'] for m in members) == doc['amount_cents']:
                    group_hits.append(dict(doc=doc, members=tuple(sorted(m['provenance_hash'] for m in members)), window=window,
                                           rule='whole_population_sum'))
                    for ph in list(search_limited):
                        search_limited[ph] = [x for x in search_limited[ph] if x != doc['doc_id']]
                        if not search_limited[ph]:
                            del search_limited[ph]
                break
            if len(members) > MAX_GROUP_SEARCH_TRANSACTIONS:
                # Población grande: se acota a las transacciones cuyas propiedades asignadas están en la factura.
                members = [d for d in members if _properties(d) and _properties(d) <= doc_props]
            if len(members) < 2:
                continue
            if all(m['amount_cents'] > 0 for m in members) and sum(m['amount_cents'] for m in members) == doc['amount_cents']:
                # Todas positivas y la suma total es la factura: ningún subconjunto menor da ese total; el grupo es único.
                group_hits.append(dict(doc=doc, members=tuple(sorted(m['provenance_hash'] for m in members)), window=window,
                                       rule='whole_population_sum'))
                break
            if len(members) > MAX_GROUP_SEARCH_TRANSACTIONS:
                for d in members:
                    search_limited.setdefault(d['provenance_hash'], []).append(doc['doc_id'])
                limited = True
                continue
            res = evaluate_grouped_invoice([dict(id=m['provenance_hash'], amount_cents=m['amount_cents']) for m in members],
                                           dict(id=doc['doc_id'], amount_cents=doc['amount_cents'], source_lines=list(doc['lines'])),
                                           membership=dict(vendor=doc['vendor'], property='|'.join(sorted(set(doc['properties']))),
                                                           statement_sha256='statement', mapping_sha256='rules'))
            if res['status'] == 'MATCHED_CANDIDATE' and len(res['candidates'][0]) >= 2:
                group_hits.append(dict(doc=doc, members=res['candidates'][0], window=window))
                break
            if res['status'] == 'REVIEW_REQUIRED':
                group_hits.append(dict(doc=doc, members=None, window=window, reason=res['reason'], candidates=res['candidates']))
                break
    member_claims = {}
    for hit in group_hits:
        for ph in hit['members'] or ():
            member_claims.setdefault(ph, []).append(hit)
    for hit in group_hits:
        doc = hit['doc']
        if hit['members'] is None:
            for combo in hit.get('candidates', []):
                for ph in combo:
                    results.setdefault(ph, dict(status='AMBIGUOUS', reason=hit['reason'], candidates=[dict(doc_id=doc['doc_id'], vendor=doc['vendor'], bill_date=doc['bill_date'], amount_cents=doc['amount_cents'])]))
            continue
        if any(len(member_claims[ph]) > 1 for ph in hit['members']):
            for ph in hit['members']:
                results.setdefault(ph, dict(status='AMBIGUOUS', reason='TRANSACTION_IN_SEVERAL_GROUPS', candidates=[dict(doc_id=h['doc']['doc_id'], bill_date=h['doc']['bill_date'], amount_cents=h['doc']['amount_cents']) for h in member_claims[ph]]))
            continue
        used.update(doc['lines'])
        group = dict(doc_id=doc['doc_id'], kind=doc['kind'] + '_group', vendor=doc['vendor'], reference=doc['reference'], bill_date=doc['bill_date'],
                     paid_date=doc['paid_date'], amount_cents=doc['amount_cents'], lines=doc['lines'], members=list(hit['members']),
                     search_window_days=hit['window'], source_file_hash=doc['source_file_hash'])
        for ph in hit['members']:
            d = next(x for x in pending if x['provenance_hash'] == ph)
            results[ph] = dict(status='MATCHED', method='group', resolution=hit.get('rule', 'exact_group_sum'), discarded_alternatives=[], document=dict(group, date_gap_days=(_d(doc['bill_date']) - _d(d['date'])).days,
                               vendor_rule=vendor_compatible(d, doc['vendor'])))
    # 3) compensación compra/crédito sin factura
    open_tx = [d for d in pending if d['provenance_hash'] not in results and not cands[d['provenance_hash']]]
    credits = [d for d in open_tx if d['amount_cents'] < 0]
    for credit in credits:
        buys = [d for d in open_tx if d['amount_cents'] == -credit['amount_cents'] and d['provenance_hash'] not in results
                and normalize_vendor(d['vendor_name']) == normalize_vendor(credit['vendor_name'])
                and 0 <= (_d(credit['date']) - _d(d['date'])).days <= COMPENSATION_DAYS]
        rival_credits = [c for c in credits if c is not credit and c['amount_cents'] == credit['amount_cents']
                         and normalize_vendor(c['vendor_name']) == normalize_vendor(credit['vendor_name'])]
        if len(buys) == 1 and not rival_credits:
            pair = sorted([buys[0]['provenance_hash'], credit['provenance_hash']])
            for d in (buys[0], credit):
                results[d['provenance_hash']] = dict(status='COMPENSATED', pair=pair,
                    evidence=dict(purchase_row=buys[0]['row_number'], credit_row=credit['row_number'], amount_cents=buys[0]['amount_cents'],
                                  days=(_d(credit['date']) - _d(buys[0]['date'])).days))
    # Cargos y créditos idénticos del mismo día y comercio, en igual cantidad (p. ej. depósitos devueltos):
    # se compensan por pares; cuál par es cuál no cambia el resultado.
    groups = {}
    for d in open_tx:
        if d['provenance_hash'] not in results:
            groups.setdefault((normalize_vendor(d['vendor_name']), d['date'], abs(d['amount_cents'])), []).append(d)
    for (vendor, date, amount), members in groups.items():
        buys = sorted([d for d in members if d['amount_cents'] > 0], key=lambda d: d['row_number'])
        credits_ = sorted([d for d in members if d['amount_cents'] < 0], key=lambda d: d['row_number'])
        if len(buys) < 2 or len(buys) != len(credits_):
            continue
        for buy, credit in zip(buys, credits_):
            pair = sorted([buy['provenance_hash'], credit['provenance_hash']])
            for d in (buy, credit):
                results[d['provenance_hash']] = dict(status='COMPENSATED', pair=pair,
                    evidence=dict(purchase_row=buy['row_number'], credit_row=credit['row_number'], amount_cents=buy['amount_cents'],
                                  days=0, rule='same_day_equal_count'))
    # Compra y crédito registrados por el neto: devolución y recompra del mismo proveedor cuyo neto es una
    # factura o una línea de distribución sin usar. Sólo se vincula si la combinación es única.
    open_tx = [d for d in pending if d['provenance_hash'] not in results and d['provenance_hash'] not in deferred]
    net_hits = []
    for credit in [d for d in open_tx if d['amount_cents'] < 0]:
        for buy in open_tx:
            if buy['amount_cents'] <= 0 or normalize_vendor(buy['vendor_name']) != normalize_vendor(credit['vendor_name']):
                continue
            if credit['date'] != buy['date']:
                continue  # devolución y recompra del mismo día
            net = buy['amount_cents'] + credit['amount_cents']
            if net <= 0:
                continue
            for doc in docs:
                how = vendor_compatible(buy, doc['vendor'])
                gap = (_d(doc['bill_date']) - _d(buy['date'])).days
                if not how or abs(gap) > MAX_DATE_GAP:
                    continue
                units = [(doc['lines'], doc['amount_cents'])]
                if doc['kind'] == 'distribution':
                    units += [((i['line'],), i['amount_cents']) for i in doc['line_items']]
                for lines, amount in units:
                    if amount == net and not used.intersection(lines):
                        net_hits.append((credit, buy, doc, lines, gap, how))
    # Una misma línea puede figurar como factura suelta y como línea de su distribución: se cuenta una vez.
    unique_hits = {}
    for hit in net_hits:
        unique_hits.setdefault((hit[0]['provenance_hash'], hit[1]['provenance_hash'], hit[3]), hit)
    net_hits = list(unique_hits.values())
    for credit, buy, doc, lines, gap, how in net_hits:
        same = [h for h in net_hits if h[0] is credit or h[1] is buy or h[3] == lines]
        if len(same) != 1 or used.intersection(lines):
            continue
        used.update(lines)
        document = dict(_candidate(doc, lines, buy['amount_cents'] + credit['amount_cents'], gap, how,
                                   subset=doc['kind'] == 'distribution' and len(lines) < len(doc['lines'])),
                        members=[buy['provenance_hash'], credit['provenance_hash']])
        for d in (buy, credit):
            results[d['provenance_hash']] = dict(status='MATCHED', method='net_purchase_credit', document=document,
                                                 resolution='purchase_and_credit_recorded_net', discarded_alternatives=[])
    for ph, cs in deferred.items():
        results.setdefault(ph, dict(status='AMBIGUOUS', reason='MULTIPLE_DISTRIBUTION_SUBSETS', candidates=cs))
    # Evidencia fuera de la ventana de fechas: mismo proveedor e importe exacto, sin vincular automáticamente.
    for d in pending:
        ph = d['provenance_hash']
        if ph in results:
            continue
        far = []
        for doc in docs:
            if used.intersection(doc['lines']) or doc['amount_cents'] != d['amount_cents'] or not vendor_compatible(d, doc['vendor']):
                continue
            gap = (_d(doc['bill_date']) - _d(d['date'])).days
            if MAX_DATE_GAP < abs(gap) <= EVIDENCE_WINDOW:
                far.append(_candidate(doc, doc['lines'], doc['amount_cents'], gap, vendor_compatible(d, doc['vendor'])))
        if far:
            results[ph] = dict(status='AMBIGUOUS', reason='CANDIDATE_OUTSIDE_DATE_WINDOW', candidates=far)
    for ph, doc_ids in search_limited.items():
        results.setdefault(ph, dict(status='NO_MATCH', reason='GROUP_SEARCH_SIZE_LIMIT', candidates=[dict(doc_id=x) for x in doc_ids]))
    for d in pending:
        results.setdefault(d['provenance_hash'], dict(status='NO_MATCH', reason='NO_APPFOLIO_EVIDENCE'))
    return results, used


def allocation_invoice_id(result, provenance_hash, allocation_id):
    """Identificador único por asignación vinculada; conserva el documento y sus líneas como evidencia."""
    doc = result['document']
    return 'appfolio_match_' + _id(doc['doc_id'], list(doc['lines']), provenance_hash, allocation_id)


NEAR_DATE_DAYS = 3
NEAR_AMOUNT_CENTS = 2500
NEAR_AMOUNT_RATIO = 0.10


def _split_blocks(doc):
    """Bloques de líneas consecutivas con importes iguales (±0.01): un gasto prorrateado entre propiedades."""
    if not doc.get('line_items'):
        return []
    items = sorted(doc['line_items'], key=lambda i: i['line'])
    blocks, current = [], [items[0]]
    for item in items[1:]:
        if abs(item['amount_cents'] - current[-1]['amount_cents']) <= 1 and item['line'] == current[-1]['line'] + 1:
            current.append(item)
        else:
            blocks.append(current); current = [item]
    blocks.append(current)
    return [b for b in blocks if len(b) >= 2]


def near_matches(details, appfolio, results, *, used_lines=(), exclude_documents=()):
    """Hallazgos para transacciones sin vínculo. Sólo informa: nunca vincula, importa ni cambia estados."""
    docs = _documents(appfolio)
    used, taken = set(used_lines), set(exclude_documents)
    findings = {}
    for d in details:
        result = results.get(d['provenance_hash'], {})
        if result.get('status') in ('MATCHED', 'COMPENSATED'):
            continue
        out, tolerance = [], max(NEAR_AMOUNT_CENTS, int(abs(d['amount_cents']) * NEAR_AMOUNT_RATIO))
        for doc in docs:
            gap = (_d(doc['bill_date']) - _d(d['date'])).days
            key = document_key(doc['vendor'], doc['reference'], doc['bill_date'], doc['amount_cents'])
            compatible = vendor_compatible(d, doc['vendor'])
            base = dict(vendor=doc['vendor'], reference=doc['reference'], bill_date=doc['bill_date'], date_gap_days=gap,
                        document_amount_cents=doc['amount_cents'], properties=sorted(set(doc['properties'])), lines=list(doc['lines']))
            if key in taken and compatible and doc['amount_cents'] == d['amount_cents'] and abs(gap) <= MAX_DATE_GAP:
                out.append(dict(base, kind='INVOICE_USED_BY_OTHER_BATCH'))
                continue
            if used.intersection(doc['lines']) or key in taken or abs(gap) > NEAR_DATE_DAYS:
                continue
            if not compatible and doc['amount_cents'] == d['amount_cents']:
                out.append(dict(base, kind='SAME_AMOUNT_DATE_OTHER_VENDOR'))
            elif compatible:
                if doc['amount_cents'] != d['amount_cents'] and abs(doc['amount_cents'] - d['amount_cents']) <= tolerance:
                    out.append(dict(base, kind='SAME_VENDOR_DATE_AMOUNT_DIFFERS', difference_cents=doc['amount_cents'] - d['amount_cents']))
                for block in _split_blocks(doc):
                    total = sum(i['amount_cents'] for i in block)
                    lines = [i['line'] for i in block]
                    if total != d['amount_cents'] and abs(total - d['amount_cents']) <= tolerance and not used.intersection(lines):
                        out.append(dict(base, kind='SAME_VENDOR_DATE_AMOUNT_DIFFERS', difference_cents=total - d['amount_cents'],
                                        document_amount_cents=total, lines=lines, properties=sorted({i['property'] for i in block}),
                                        note='bloque prorrateado dentro de una distribución'))
        if out:
            findings[d['provenance_hash']] = out
    return findings
