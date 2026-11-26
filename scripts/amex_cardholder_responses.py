"""Respuestas de titulares AMEX: de CSV devuelto a decisiones CLASSIFY propuestas, y su revisión contable.

La respuesta del titular aporta propiedad y evidencia; no es una decisión contable. Cada fila válida queda
como CLASSIFY con approval PROPOSED en confirmed_amex_decisions.v2.json. Sólo contabilidad la aprueba
(completando el GL cuando corresponde) y sólo entonces el pipeline la aplica. El ID identifica la
transacción; no acredita aprobación.

Uso:
  python -m scripts.amex_cardholder_responses intake --manifest <listado_solicitudes.json> --response <csv> --responder "Nombre" [--received-ref <gmail id>]
  python -m scripts.amex_cardholder_responses review
  python -m scripts.amex_cardholder_responses approve <ID>... --by "Nombre" [--gl "6435: General Repairs"] [--vendor "Nombre"] [--property "<destino AppFolio>"]
  python -m scripts.amex_cardholder_responses reject <ID>... --by "Nombre" --reason "Motivo"
"""
import argparse
import csv
import hashlib
import io
import json
import os
import re
from datetime import datetime, timezone
from pathlib import Path

from scripts.amex_decisions import DecisionError, load_decisions

DECISIONS = Path(__file__).resolve().parents[1] / 'data' / 'master' / 'confirmed_amex_decisions.v2.json'
# Directorio de propiedades exportado de AppFolio: su nombre completo es el código que acepta el bulk.
PROPERTY_DIRECTORY = Path(__file__).resolve().parents[1] / 'data' / 'raw' / 'rentify_entity_dictionary.xlsx'
HEADER = ['ID', 'Card member', 'Date', 'Merchant', 'Amount (USD)', 'Needed', 'Property code',
          'Purpose (what was purchased)', 'Split (if more than one property: code=amount; ...)', 'Notes']
_SPLIT = re.compile(r'^\s*(P\d{2})\s*=\s*(-?\d+(?:\.\d{1,2})?)\s*$', re.I)
# Solicitud vigente: propiedad o dirección en lenguaje natural, unidad/edificio opcional.
HEADER_TEXT = ['ID', 'Card member', 'Date', 'Merchant', 'Amount (USD)', 'Needed', 'Property / address',
               'Unit / building (optional)', 'Purpose (what was purchased)',
               'Split (if more than one property: property = amount; ...)', 'Notes']
# Solicitud con menú desplegable de propiedades (Excel): mismas columnas, la propiedad se elige de una lista.
HEADER_DROPDOWN = ['ID', 'Card member', 'Date', 'Merchant', 'Amount (USD)', 'Needed', 'Property',
                   'Unit / building (optional)', 'Purpose (what was purchased)',
                   'Split (if more than one property: property = amount; ...)', 'Notes']
_TEXT_SPLIT = re.compile(r'^\s*(.+?)\s*=\s*\$?\s*(-?[\d,]+(?:\.\d{1,2})?)\s*$')
_SYNONYMS = {'avenue': 'ave', 'av': 'ave', 'street': 'st', 'court': 'ct', 'place': 'pl', 'terrace': 'ter',
             'drive': 'dr', 'road': 'rd', 'boulevard': 'blvd', 'building': 'bldg', 'apartments': 'apts',
             'northwest': 'nw', 'northeast': 'ne', 'southwest': 'sw', 'southeast': 'se'}


def _tokens(text):
    words = re.sub(r'[^0-9a-z]+', ' ', text.lower()).split()
    return [_SYNONYMS.get(w, w) for w in words]


def match_property(text, destinations):
    """Destino AppFolio que identifica el texto del titular: todas sus palabras están en un solo destino."""
    wanted = set(_tokens(text))
    if not wanted:
        return None, []
    candidates = sorted(d for d in destinations if wanted <= set(_tokens(d)))
    return (candidates[0] if len(candidates) == 1 else None), candidates


def _now():
    return datetime.now(timezone.utc).isoformat(timespec='seconds')


def _cents(text):
    sign = -1 if text.strip().startswith('-') else 1
    whole, _, frac = text.strip().lstrip('-').partition('.')
    return sign * (int(whole) * 100 + int((frac + '00')[:2]))


def _manifest(path):
    data = json.loads(Path(path).read_text(encoding='utf-8'))
    items = {}
    for holder, group in data.items():
        if holder.startswith('_'):
            continue
        for item in group['items']:
            items[item['id']] = dict(item, holder=holder)
    return data, items


def _decision_id(request_id, item_id):
    return f'cardholder-{request_id}-{item_id}'


def _option_resolver(options, destinations):
    """Opción del menú → destino AppFolio; un texto libre se compara con las opciones y luego con el directorio."""
    def resolve(text):
        if text in options:
            option = options[text]
            return option['destination'], [option['destination']] if option['destination'] else [], option.get('unit', '')
        wanted = set(_tokens(text))
        hits = sorted({o['destination'] for label, o in options.items() if wanted and wanted <= set(_tokens(label)) and o['destination']})
        if len(hits) == 1:
            return hits[0], hits, ''
        destination, candidates = match_property(text, destinations)
        return destination, candidates, ''
    return resolve


def equal_split(amount_cents, destinations):
    """Partes iguales; los centavos sobrantes van a los primeros destinos en el orden del grupo."""
    count = len(destinations)
    base, rest = divmod(abs(amount_cents), count)
    sign = -1 if amount_cents < 0 else 1
    return [dict(property_code=d, amount_cents=sign * (base + (1 if i < rest else 0))) for i, d in enumerate(destinations)]


def _text_assignment(cell, item, destinations, errors, resolve=None, column='Property / address', options=None):
    """Respuesta textual o de menú: el texto queda como evidencia; el destino sólo si es inequívoco."""
    resolve = resolve or (lambda text: (*match_property(text, destinations), ''))
    text, split = cell[column], cell['Split (if more than one property: property = amount; ...)']
    if text and split:
        errors.append('Indique la propiedad o el reparto, no ambos')
        return None
    group = (options or {}).get(text, {}).get('split_group')
    if group:
        parts = equal_split(item['amount'], group)
        if any(p['amount_cents'] == 0 for p in parts):
            errors.append('Importe demasiado pequeño para repartir entre todos los edificios')
            return None
        return dict(allocations=[dict(p, answered=text, match='group_equal_split', candidates=group) for p in parts])
    if text:
        destination, candidates, unit = resolve(text)
        return dict(property_code=destination or text, answered=text, match=_match_state(destination, candidates),
                    candidates=candidates, option_unit=unit)
    parts = []
    for piece in [p for p in split.split(';') if p.strip()]:
        m = _TEXT_SPLIT.match(piece)
        if not m:
            errors.append(f'Reparto ilegible: {piece.strip()}')
            return None
        destination, candidates, _unit = resolve(m.group(1))
        parts.append(dict(property_code=destination or m.group(1), answered=m.group(1), amount_cents=_cents(m.group(2).replace(',', '')),
                          match=_match_state(destination, candidates), candidates=candidates))
    if len(parts) < 2 or sum(p['amount_cents'] for p in parts) != item['amount'] or len({p['property_code'] for p in parts}) != len(parts):
        errors.append('El reparto debe tener al menos dos propiedades distintas y sumar el importe')
        return None
    return dict(allocations=parts)


def _match_state(destination, candidates):
    return 'unique' if destination else ('ambiguous' if candidates else 'not_found')


def _rows(content):
    """Filas como texto, de un CSV o de la hoja Charges de la solicitud en Excel."""
    if content[:2] == b'PK':
        from openpyxl import load_workbook
        workbook = load_workbook(io.BytesIO(content), read_only=True, data_only=True)
        try:
            sheet = workbook['Charges'] if 'Charges' in workbook.sheetnames else workbook.worksheets[0]
            out = []
            for row in sheet.iter_rows(values_only=True):
                out.append(['' if v is None else (f'{v:.2f}' if isinstance(v, float) else str(v)) for v in row])
            return out
        finally:
            workbook.close()
    return list(csv.reader(io.StringIO(content.decode('utf-8-sig'))))


def parse_response(content, manifest_path, directory=PROPERTY_DIRECTORY):
    """Valida la respuesta (CSV o Excel) contra la solicitud congelada. No escribe nada."""
    data, items = _manifest(manifest_path)
    catalog = data.get('_properties', {})
    rows = _rows(content)
    header = [c.strip() for c in rows[0]] if rows else []
    answer = data.get('_answer_format')
    dropdown = header == HEADER_DROPDOWN and answer == 'dropdown'
    text_format = dropdown or (header == HEADER_TEXT and answer == 'natural_language')
    if not text_format and (header != HEADER or not catalog):
        raise ValueError('Cabecera distinta a la de la solicitud enviada')
    destinations = load_destinations(directory)[0] if text_format else None
    resolve = _option_resolver(data['_options'], destinations) if dropdown else None
    property_column = 'Property' if dropdown else 'Property / address'
    columns = HEADER_DROPDOWN if dropdown else (HEADER_TEXT if text_format else HEADER)
    accepted, rejected, blank = [], [], 0
    seen = set()
    for number, row in enumerate(rows[1:], 2):
        if not any(c.strip() for c in row):
            continue
        row = (row + [''] * len(columns))[:len(columns)]
        cell = dict(zip(columns, (c.strip() for c in row)))
        item = items.get(cell['ID'])
        errors = []
        if item is None:
            rejected.append(dict(line=number, id=cell['ID'], errors=['ID no pertenece a la solicitud'])); continue
        if cell['ID'] in seen:
            rejected.append(dict(line=number, id=cell['ID'], errors=['ID repetido en la respuesta'])); continue
        seen.add(cell['ID'])
        if cell['Date'] != item['date'] or ' '.join(cell['Merchant'].split()) != item['merchant']:
            errors.append('Fecha o comercio modificados')
        try:
            if _cents(cell['Amount (USD)'].replace(',', '')) != item['amount']:
                errors.append('Importe modificado')
        except ValueError:
            errors.append('Importe ilegible')
        if text_format:
            if not cell[property_column] and not cell['Split (if more than one property: property = amount; ...)']:
                blank += 1
                continue
            assignment = _text_assignment(cell, item, destinations, errors, resolve, property_column,
                                          data.get('_options') if dropdown else None)
            code = split = None
        else:
            code, split = cell['Property code'].upper(), cell['Split (if more than one property: code=amount; ...)']
            if not code and not split:
                blank += 1
                continue
            assignment = None
        if text_format:
            pass
        elif code and split:
            errors.append('Indique Property code o Split, no ambos')
        elif split:
            parts = []
            for piece in [p for p in split.split(';') if p.strip()]:
                m = _SPLIT.match(piece)
                if not m:
                    errors.append(f'Reparto ilegible: {piece.strip()}'); break
                parts.append((m.group(1).upper(), _cents(m.group(2))))
            if not errors:
                unknown = [c for c, _ in parts if c not in catalog]
                if unknown:
                    errors.append(f'Código de propiedad inexistente: {", ".join(unknown)}')
                elif len(parts) < 2 or sum(a for _, a in parts) != item['amount'] or len({c for c, _ in parts}) != len(parts):
                    errors.append('El reparto debe tener al menos dos propiedades distintas y sumar el importe')
                else:
                    assignment = dict(allocations=[dict(property_code=catalog[c], amount_cents=a, code=c) for c, a in parts])
        elif code not in catalog:
            errors.append(f'Código de propiedad inexistente: {code}')
        else:
            assignment = dict(property_code=catalog[code], code=code)
        purpose = cell['Purpose (what was purchased)']
        if item.get('needs_gl') and not purpose:
            errors.append('Falta el propósito de la compra')
        if errors:
            rejected.append(dict(line=number, id=cell['ID'], errors=errors))
        else:
            unit = cell.get('Unit / building (optional)', '') or (assignment or {}).get('option_unit', '')
            accepted.append(dict(id=cell['ID'], item=item, assignment=assignment, purpose=purpose, notes=cell['Notes'], unit=unit))
    return dict(request_id=data['_request_id'], accepted=accepted, rejected=rejected, blank=blank)


def _proposal(parsed, entry, *, response_name, response_sha, responder, received_ref, manifest_sha):
    item, assignment = entry['item'], entry['assignment']
    correction = dict(vendor_name=item['vendor_name'], gl_account='' if item['needs_gl'] else item['gl_account'])
    if 'allocations' in assignment:
        correction['allocations'] = [dict(property_code=p['property_code'], amount_cents=p['amount_cents']) for p in assignment['allocations']]
    else:
        correction['property_code'] = assignment['property_code']
    words = [w for w in item['merchant_original'].split() if len(w) >= 3]
    decision_id = _decision_id(parsed['request_id'], entry['id'])
    return dict(decision_id=decision_id, provenance_hash=item['prov'], action='CLASSIFY',
                match=dict(amount_cents=item['amount'], date=item['date'], merchant_contains=words[0] if words else item['merchant_original']),
                correction=correction, approval=dict(status='PROPOSED'),
                reason='Respuesta del titular: aporta propiedad y evidencia; requiere revisión contable antes de aplicarse.',
                reviewed_by='pending_accounting_review', inbox_file=f'{decision_id}.csv',
                evidence=dict(source='cardholder_response', request_id=parsed['request_id'], item_id=entry['id'],
                              card_member=item['holder'], responder=responder, received_ref=received_ref,
                              response_file=response_name, response_sha256=response_sha, request_manifest_sha256=manifest_sha,
                              property_code_answered=_answered(assignment),
                              property_match=_matches(assignment), unit=entry.get('unit', ''),
                              purpose=entry['purpose'], notes=entry['notes'], needs_gl=item['needs_gl'], received_at=_now()))


def _answered(assignment):
    if 'allocations' in assignment:
        answered = [p.get('code') or p.get('answered') for p in assignment['allocations']]
        return answered[0] if len(set(answered)) == 1 else answered  # opción de grupo: una sola respuesta
    return assignment.get('code') or assignment.get('answered')


def _matches(assignment):
    parts = assignment['allocations'] if 'allocations' in assignment else [assignment]
    return [dict(answered=p['answered'], match=p['match'], candidates=p['candidates']) for p in parts if 'match' in p]


def _comparable(d):
    """Lo que respondió el titular sobre esa transacción; la corrección contable posterior no cuenta."""
    return dict(provenance_hash=d['provenance_hash'], match=d['match'],
                answer={k: d['evidence'].get(k) for k in ('property_code_answered', 'unit', 'purpose', 'notes')})


def _write(path, data):
    load_decisions_from = json.dumps(data, indent=2, ensure_ascii=False)
    temporary = Path(path).with_suffix('.tmp')
    temporary.write_text(load_decisions_from + '\n', encoding='utf-8')
    load_decisions(temporary)  # misma validación que el pipeline antes de reemplazar
    os.replace(temporary, path)


def intake(response_path, manifest_path, *, responder, received_ref='', decisions_path=DECISIONS, directory=PROPERTY_DIRECTORY):
    content = Path(response_path).read_bytes()
    parsed = parse_response(content, manifest_path, directory)
    response_sha = hashlib.sha256(content).hexdigest()
    manifest_sha = hashlib.sha256(Path(manifest_path).read_bytes()).hexdigest()
    data = load_decisions(decisions_path)
    by_id = {d['decision_id']: d for d in data['decisions']}
    by_prov = {d['provenance_hash']: d for d in data['decisions']}
    result = dict(response_sha256=response_sha, accepted=[], unchanged=[], updated=[], conflicts=[],
                  rejected=parsed['rejected'], blank=parsed['blank'])
    for entry in parsed['accepted']:
        new = _proposal(parsed, entry, response_name=Path(response_path).name, response_sha=response_sha,
                        responder=responder, received_ref=received_ref, manifest_sha=manifest_sha)
        old = by_id.get(new['decision_id'])
        other = by_prov.get(new['provenance_hash'])
        if old is None and other is not None:
            result['conflicts'].append(dict(id=entry['id'], reason=f'La transacción ya tiene otra decisión ({other["decision_id"]})'))
            continue
        if old is None:
            data['decisions'].append(new); by_id[new['decision_id']] = new; result['accepted'].append(entry['id'])
        elif _comparable(old) == _comparable(new):
            result['unchanged'].append(entry['id'])
        elif old['approval']['status'] != 'PROPOSED':
            result['conflicts'].append(dict(id=entry['id'], reason=f'Respuesta distinta a una decisión ya {old["approval"]["status"]}; requiere revisión'))
        else:
            history = old.get('previous_responses', []) + [old['evidence']]
            new['previous_responses'] = history
            data['decisions'][data['decisions'].index(old)] = new; result['updated'].append(entry['id'])
    if result['accepted'] or result['updated']:
        _write(decisions_path, data)
    return result


def load_destinations(path=PROPERTY_DIRECTORY):
    """Destinos AppFolio válidos (hoja property_directory) y huella del archivo leído."""
    from openpyxl import load_workbook
    path = Path(path)
    workbook = load_workbook(path, read_only=True, data_only=True)
    try:
        rows = list(workbook['property_directory'].iter_rows(values_only=True))
    finally:
        workbook.close()
    if not rows or str(rows[0][0]).strip().lower() != 'property':
        raise ValueError('property_directory sin columna property')
    names = {str(r[0]).strip() for r in rows[1:] if r and r[0] and str(r[0]).strip()}
    return names, hashlib.sha256(path.read_bytes()).hexdigest()


def resolve_destination(name, destinations):
    """Destino canónico: el mismo nombre del directorio, o su única variante que sólo añade el ZIP."""
    if name in destinations:
        return name, 'exact'
    zip_variants = [d for d in destinations if d.startswith(name + ' ') and re.fullmatch(r'\d{5}', d[len(name) + 1:])]
    if len(zip_variants) == 1:
        return zip_variants[0], 'zip_variant_alias'
    return None, None


def _select(data, ids):
    wanted = {i for i in ids}
    found = [d for d in data['decisions'] if d.get('evidence', {}).get('item_id') in wanted or d['decision_id'] in wanted]
    missing = wanted - {d['evidence']['item_id'] for d in found if 'evidence' in d} - {d['decision_id'] for d in found}
    if missing:
        raise DecisionError(f'Sin respuesta registrada: {", ".join(sorted(missing))}')
    return found


def approve(ids, *, by, gl=None, vendor=None, property_name=None, decisions_path=DECISIONS, directory=PROPERTY_DIRECTORY):
    """Aprobación contable: exige GL y destino AppFolio válido; la evidencia del titular no se modifica."""
    data = load_decisions(decisions_path)
    destinations, directory_sha = load_destinations(directory)
    done = []
    for d in _select(data, ids):
        item = d['evidence']['item_id']
        if d['approval']['status'] != 'PROPOSED':
            raise DecisionError(f'{d["decision_id"]}: no está propuesta ({d["approval"]["status"]})')
        if gl:
            d['correction']['gl_account'] = gl
        if vendor:
            d['correction']['vendor_name'] = vendor
        if not d['correction'].get('gl_account'):
            raise DecisionError(f'{item}: contabilidad debe completar el GL (--gl) antes de aprobar')
        corr, resolution = d['correction'], []
        if property_name:
            if 'allocations' in corr:
                raise DecisionError(f'{item}: un reparto se corrige rechazando la respuesta y registrando una nueva')
            if property_name not in destinations:
                raise DecisionError(f'{item}: {property_name!r} no está en el directorio de propiedades de AppFolio')
            resolution.append(dict(answered=corr['property_code'], destination=property_name, method='accounting_correction', by=by))
            corr['property_code'] = property_name
        else:
            parts = corr['allocations'] if 'allocations' in corr else [corr]
            for part in parts:
                canonical, method = resolve_destination(part['property_code'], destinations)
                if canonical is None:
                    raise DecisionError(f'{item}: {part["property_code"]!r} no es un destino AppFolio válido; '
                                        'corrija con --property "<nombre exacto del directorio>"')
                resolution.append(dict(answered=part['property_code'], destination=canonical, method=method))
                part['property_code'] = canonical
        d['destination_resolution'] = dict(directory_sha256=directory_sha, parts=resolution)
        d['approval'] = dict(status='APPROVED', by=by, at=_now())
        d['reviewed_by'] = by
        done.append(d['evidence']['item_id'])
    _write(decisions_path, data)
    return done


def reject(ids, *, by, reason, decisions_path=DECISIONS):
    data = load_decisions(decisions_path)
    done = []
    for d in _select(data, ids):
        if d['approval']['status'] != 'PROPOSED':
            raise DecisionError(f'{d["decision_id"]}: no está propuesta ({d["approval"]["status"]})')
        d['approval'] = dict(status='REJECTED', by=by, at=_now(), reason=reason)
        done.append(d['evidence']['item_id'])
    _write(decisions_path, data)
    return done


def pending_review(decisions_path=DECISIONS, directory=PROPERTY_DIRECTORY):
    data = load_decisions(decisions_path)
    destinations, _ = load_destinations(directory)

    def check(corr):
        parts = corr['allocations'] if 'allocations' in corr else [corr]
        out = []
        for part in parts:
            canonical, method = resolve_destination(part['property_code'], destinations)
            out.append('INVÁLIDO: requiere --property' if canonical is None else
                       ('válido' if method == 'exact' else f'alias de {canonical}'))
        return out
    return [dict(id=d['evidence']['item_id'], card_member=d['evidence']['card_member'], date=d['match']['date'],
                 amount_cents=d['match']['amount_cents'], property=d['correction'].get('property_code') or d['correction'].get('allocations'),
                 destination_check=check(d['correction']),
                 vendor=d['correction']['vendor_name'], gl=d['correction']['gl_account'] or '(falta GL)',
                 purpose=d['evidence']['purpose'], notes=d['evidence']['notes'])
            for d in data['decisions'] if (d.get('approval') or {}).get('status') == 'PROPOSED']


def main():
    parser = argparse.ArgumentParser(description=__doc__.split('\n')[0])
    sub = parser.add_subparsers(dest='action', required=True)
    i = sub.add_parser('intake'); i.add_argument('--manifest', required=True); i.add_argument('--response', required=True)
    i.add_argument('--responder', required=True); i.add_argument('--received-ref', default='')
    sub.add_parser('review')
    a = sub.add_parser('approve'); a.add_argument('ids', nargs='+'); a.add_argument('--by', required=True)
    a.add_argument('--gl'); a.add_argument('--vendor')
    a.add_argument('--property', help='Corrección contable: nombre exacto del directorio de propiedades de AppFolio')
    r = sub.add_parser('reject'); r.add_argument('ids', nargs='+'); r.add_argument('--by', required=True); r.add_argument('--reason', required=True)
    args = parser.parse_args()
    if args.action == 'intake':
        out = intake(args.response, args.manifest, responder=args.responder, received_ref=args.received_ref)
    elif args.action == 'review':
        out = pending_review()
    elif args.action == 'approve':
        out = approve(args.ids, by=args.by, gl=args.gl, vendor=args.vendor, property_name=args.property)
    else:
        out = reject(args.ids, by=args.by, reason=args.reason)
    print(json.dumps(out, indent=2, ensure_ascii=False))


if __name__ == '__main__':
    main()
