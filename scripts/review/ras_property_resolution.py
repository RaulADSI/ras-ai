"""Resolve RAS property hints into approved AppFolio destination evidence.

This module is deliberately report-only.  It reads the AMEX statement, the
legacy mapping workbook, and an existing property catalog in read-only mode.
It never invokes AppFolio matching, creates a bulk CSV, dispatches email, or
modifies a ledger.  An unresolved or conflicting property/unit remains
``REVIEW_REQUIRED`` rather than becoming an inferred accounting destination.
"""
import argparse
import hashlib
import io
import json
import re
import sqlite3
import unicodedata
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

from scripts.ingestion.amex_ledger_adapter import AMEX_CURRENCY, read_amex_activity_csv
from scripts.persistence.ledger import parse_to_cents
from scripts.review.g4_company_reconciliation_report import APPFOLIO_SCOPE_VERSION, _appfolio_scope
from scripts.review.g4_exception_building_resolution import equal_distribution


RESOLUTION_VERSION = 'ras-property-destination-resolution-v1'
_SCOPE_LABELS = frozenset({'ras', 'rr', 'htr'})
_UNIT_PATTERN = re.compile(r'\b(?:unit|apt|apartment|suite)\s*#?\s*([a-z0-9-]+)\b', re.IGNORECASE)


def _canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':'))


def _digest(value):
    return hashlib.sha256(_canonical(value).encode('utf-8')).hexdigest()


def _sha256_file(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def _normalize(value):
    """Normalize presentation only; it is never a fuzzy match."""
    value = unicodedata.normalize('NFKC', str(value or '')).casefold().replace('_', ' ')
    return re.sub(r'\s+', ' ', value).strip()


def _rows_by_key(rows, key):
    result = {}
    for row in rows:
        result.setdefault(_normalize(row[key]), []).append(row)
    return result


def mapping_from_rows(rule_rows, allocation_rows, *, source_sha256):
    """Compile exact property aliases and explicit building groups.

    ``rule_rows`` and ``allocation_rows`` keep their worksheet row numbers so
    every automated decision can cite the source rule.  This helper makes the
    resolution contract directly testable without fabricating a workbook.
    """
    if not re.fullmatch(r'[0-9a-f]{64}', source_sha256):
        raise ValueError('Invalid mapping source hash')
    aliases = {}
    for row in rule_rows:
        if _normalize(row.get('category')) != 'property':
            continue
        key, target = _normalize(row.get('raw_text')), str(row.get('mapped_value') or '').strip()
        if not key or not target:
            continue
        aliases.setdefault(key, []).append(dict(target=target, sheet='Rules', row_number=row['row_number']))
    groups = {}
    for row in allocation_rows:
        group, target = _normalize(row.get('group_name')), str(row.get('property_code') or '').strip()
        if not group or not target:
            continue
        groups.setdefault(group, []).append(dict(target=target, sheet='Allocations', row_number=row['row_number']))
    return dict(source_sha256=source_sha256, aliases=aliases, groups=groups)


def load_mapping_rules(path):
    """Read the authorised mapping workbook without evaluating formulas."""
    from openpyxl import load_workbook

    path = Path(path)
    raw = path.read_bytes()
    workbook = load_workbook(io.BytesIO(raw), read_only=True, data_only=False)
    try:
        rule_rows, allocation_rows = [], []
        if 'Rules' not in workbook.sheetnames or 'Allocations' not in workbook.sheetnames:
            raise ValueError('mapping_rules.xlsx requires Rules and Allocations sheets')
        rows = workbook['Rules'].iter_rows(values_only=False)
        headers = [str(cell.value or '').strip() for cell in next(rows)]
        required = {'Category', 'Raw_Text (Key)', 'Mapped_Value'}
        if not required.issubset(headers):
            raise ValueError('Rules is missing required property mapping columns')
        for row_number, cells in enumerate(rows, 2):
            values = dict(zip(headers, cells))
            if any(cell.data_type == 'f' for cell in values.values()):
                raise ValueError(f'Formula is not permitted in mapping Rules row {row_number}')
            rule_rows.append(dict(row_number=row_number, category=values['Category'].value,
                                  raw_text=values['Raw_Text (Key)'].value,
                                  mapped_value=values['Mapped_Value'].value))
        rows = workbook['Allocations'].iter_rows(values_only=False)
        headers = [str(cell.value or '').strip() for cell in next(rows)]
        required = {'Group_Name', 'Property_Code'}
        if not required.issubset(headers):
            raise ValueError('Allocations is missing required building group columns')
        for row_number, cells in enumerate(rows, 2):
            values = dict(zip(headers, cells))
            if any(cell.data_type == 'f' for cell in values.values()):
                raise ValueError(f'Formula is not permitted in mapping Allocations row {row_number}')
            allocation_rows.append(dict(row_number=row_number, group_name=values['Group_Name'].value,
                                        property_code=values['Property_Code'].value))
        return mapping_from_rows(rule_rows, allocation_rows,
                                 source_sha256=hashlib.sha256(raw).hexdigest())
    finally:
        workbook.close()


def catalog_from_rows(rows, *, source_sha256=None):
    """Create an immutable, exact-match catalog view.

    The optional ``units`` field is accepted for a future explicit unit catalog.
    It has no fallback: no unit record means a stated unit is review-required.
    """
    properties = []
    for row in rows:
        required = {'property_id', 'accounting_code', 'name', 'active'}
        if not required.issubset(row):
            raise ValueError('Catalog row is incomplete')
        if not row['active']:
            continue
        property_id = str(row['property_id']).strip()
        code, name = str(row['accounting_code']).strip(), str(row['name']).strip()
        if not property_id or not code or not name:
            raise ValueError('Catalog identity is blank')
        units = []
        for unit in row.get('units', []):
            unit_id = str(unit['unit_id']).strip()
            aliases = sorted({_normalize(alias) for alias in unit.get('aliases', []) if _normalize(alias)})
            if not unit_id or not aliases:
                raise ValueError('Unit identity requires explicit aliases')
            units.append(dict(unit_id=unit_id, aliases=aliases))
        properties.append(dict(property_id=property_id, accounting_code=code, name=name,
                               units=sorted(units, key=lambda item: item['unit_id'])))
    if not properties:
        raise ValueError('No active RAS properties in catalog')
    by_id = _rows_by_key(properties, 'property_id')
    if any(len(items) != 1 for items in by_id.values()):
        raise ValueError('Duplicate catalog property identity')
    canonical_properties = sorted(properties, key=lambda item: item['property_id'])
    content_hash = _digest(canonical_properties)
    return dict(properties=canonical_properties, content_hash=content_hash, source_sha256=source_sha256)


def load_catalog_from_sqlite(path, *, company='RAS'):
    """Load only active property identities through a SQLite read-only URI."""
    path = Path(path).resolve()
    if not path.is_file():
        raise ValueError('Catalog database does not exist')
    uri = f'{path.as_uri()}?mode=ro'
    connection = sqlite3.connect(uri, uri=True)
    try:
        connection.execute('PRAGMA query_only=ON')
        rows = connection.execute('''SELECT property_id,accounting_code,name,active
                                     FROM review_properties
                                     WHERE company=? AND active=1
                                     ORDER BY property_id''', (company,)).fetchall()
    except sqlite3.DatabaseError as exc:
        raise ValueError('Catalog database is not readable or lacks review_properties') from exc
    finally:
        connection.close()
    return catalog_from_rows([dict(property_id=row[0], accounting_code=row[1], name=row[2], active=bool(row[3]))
                              for row in rows], source_sha256=_sha256_file(path))


def _catalog_indexes(catalog):
    by_code, short_codes, exact_cues = {}, {}, {}
    for property_ in catalog['properties']:
        by_code.setdefault(_normalize(property_['accounting_code']), []).append(property_)
        for cue in (property_['accounting_code'], property_['name']):
            exact_cues.setdefault(_normalize(cue), []).append(property_)
        initial = _normalize(property_['accounting_code']).split(' ', 1)[0]
        if re.fullmatch(r'\d{3,6}', initial):
            short_codes.setdefault(initial, []).append(property_)
    return by_code, short_codes, exact_cues


def _property_hint(context):
    company, gl_hint = context['company'].strip(), context['gl_hint'].strip()
    if _normalize(company) and _normalize(company) not in _SCOPE_LABELS:
        return company, 'SOURCE_COMPANY'
    if _normalize(gl_hint):
        return gl_hint, 'SOURCE_GL_HINT'
    return '', None


def _unit_text(value):
    match = _UNIT_PATTERN.search(value)
    return _normalize(match.group(1)) if match else None


def _direct_alias_matches(hint, mapping, short_codes, exact_cues):
    """Return exact aliases plus an explicit leading alias token, never fuzzy hits."""
    normalized = _normalize(hint)
    matches = []
    for alias, rules in mapping['aliases'].items():
        if normalized == alias or normalized.startswith(alias + ' '):
            matches.extend(dict(rule, alias=alias) for rule in rules)
    if not matches and normalized in short_codes:
        matches = [dict(target=property_['accounting_code'], sheet='Catalog', row_number=None,
                        alias=normalized, catalog_short_code=True) for property_ in short_codes[normalized]]
    if not matches and normalized in exact_cues:
        matches = [dict(target=property_['accounting_code'], sheet='Catalog', row_number=None,
                        alias=normalized, catalog_exact=True) for property_ in exact_cues[normalized]]
    return matches


def _destination(property_, amount_cents, *, unit_id=None, building_id=None, building_name=None):
    return dict(property_id=property_['property_id'], property_name=property_['name'],
                unit_id=unit_id, building_id=building_id, building_name=building_name,
                allocated_amount_cents=amount_cents)


def _review(base, reason, *, rule=None, candidates=None):
    return dict(base, resolution_status='REVIEW_REQUIRED', resolution_method=None,
                property_id=None, unit_id=None, property_group=None, destinations=[],
                review_reason=reason, applied_rule=rule, candidates=candidates or [])


def resolve_property_destination(record, context, mapping, catalog):
    """Resolve one source line without changing any financial state."""
    amount_cents = parse_to_cents(record['amount_str'])
    hint, hint_origin = _property_hint(context)
    base = dict(stable_transaction_id='amex:' + record['provenance_hash'],
                provenance_hash=record['provenance_hash'], source_row=record['row_number'],
                original_date=record['original_date'], merchant=context['merchant'],
                cardholder=context['account_holder'], amount_cents=amount_cents,
                source_property_text=hint, property_hint_origin=hint_origin,
                mapping_rules_sha256=mapping['source_sha256'])
    if not hint:
        return _review(base, 'MISSING_PROPERTY_HINT')
    normalized_hint = _normalize(hint)
    by_code, short_codes, exact_cues = _catalog_indexes(catalog)

    # An allocation group is an approved list of buildings.  It takes precedence
    # over any conflicting leaf alias with the same exact label.
    group_rules = mapping['groups'].get(normalized_hint)
    if group_rules:
        properties, missing = [], []
        for rule in group_rules:
            candidates = by_code.get(_normalize(rule['target']), [])
            if len(candidates) != 1:
                missing.append(dict(rule=rule, candidate_property_ids=[item['property_id'] for item in candidates]))
            else:
                properties.append((rule, candidates[0]))
        if missing or len({item['property_id'] for _, item in properties}) != len(properties):
            return _review(base, 'INVALID_OR_DUPLICATE_GROUP_DESTINATION',
                           rule=dict(kind='ALLOCATION_GROUP', group=normalized_hint, sources=group_rules),
                           candidates=missing)
        building_ids = [item['property_id'] for _, item in properties]
        try:
            shares = {item['building_id']: item['allocated_amount_cents']
                      for item in equal_distribution(amount_cents, building_ids)}
        except ValueError as exc:
            return _review(base, 'GROUP_DISTRIBUTION_NOT_POSSIBLE',
                           rule=dict(kind='ALLOCATION_GROUP', group=normalized_hint, sources=group_rules),
                           candidates=[dict(error=str(exc))])
        destinations = [_destination(property_, shares[property_['property_id']],
                                     building_id=property_['property_id'], building_name=property_['name'])
                        for _, property_ in sorted(properties, key=lambda item: item[1]['property_id'])]
        return dict(base, resolution_status='RESOLVED', resolution_method='EQUAL_BUILDING_DISTRIBUTION',
                    property_id=None, unit_id=None, property_group=normalized_hint, destinations=destinations,
                    review_reason=None,
                    applied_rule=dict(kind='ALLOCATION_GROUP', group=normalized_hint, sources=group_rules), candidates=[])

    matches = _direct_alias_matches(hint, mapping, short_codes, exact_cues)
    if not matches:
        return _review(base, 'NO_APPROVED_PROPERTY_MAPPING')
    target_keys = {_normalize(match['target']) for match in matches}
    if len(target_keys) != 1:
        return _review(base, 'AMBIGUOUS_PROPERTY_ALIAS',
                       candidates=[dict(target=match['target'], alias=match['alias'], sheet=match['sheet'],
                                             row_number=match['row_number']) for match in matches])
    target = next(iter(target_keys))
    candidates = by_code.get(target, [])
    if len(candidates) != 1:
        return _review(base, 'INVALID_OR_AMBIGUOUS_PROPERTY_DESTINATION',
                       rule=dict(kind='DIRECT_ALIAS', matches=matches),
                       candidates=[dict(property_id=item['property_id'], accounting_code=item['accounting_code'])
                                   for item in candidates])
    property_ = candidates[0]
    unit = _unit_text(hint)
    if unit:
        unit_matches = [item for item in property_['units'] if unit in item['aliases']]
        if len(unit_matches) != 1:
            return _review(base, 'UNIT_CATALOG_UNAVAILABLE' if not unit_matches else 'AMBIGUOUS_UNIT',
                           rule=dict(kind='DIRECT_ALIAS', matches=matches),
                           candidates=[dict(unit_id=item['unit_id']) for item in unit_matches])
        unit_id = unit_matches[0]['unit_id']
        method = 'UNIT_ALIAS'
    else:
        unit_id = None
        method = ('CATALOG_SHORT_CODE' if all(match.get('catalog_short_code') for match in matches) else
                  ('CATALOG_EXACT' if all(match.get('catalog_exact') for match in matches) else 'DIRECT_ALIAS'))
    return dict(base, resolution_status='RESOLVED', resolution_method=method,
                property_id=property_['property_id'], unit_id=unit_id, property_group=None,
                destinations=[_destination(property_, amount_cents, unit_id=unit_id)], review_reason=None,
                applied_rule=dict(kind=method, matches=matches), candidates=[])


def _write_once(path, value):
    path = Path(path)
    if path.exists():
        raise FileExistsError('Refusing to overwrite property resolution evidence')
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('x', encoding='utf-8', newline='\n') as stream:
        stream.write(json.dumps(value, ensure_ascii=False, indent=2) + '\n')


def build(statement_path, mapping_path, catalog, *, expected_transaction_count=None, expected_total_cents=None,
          execution_id=None, now=None):
    """Produce an in-memory RAS property-resolution report with no external writes."""
    statement = read_amex_activity_csv(statement_path)
    if statement['audit']['currency'] != AMEX_CURRENCY or statement['exceptions']:
        raise ValueError('AMEX input is not eligible for property resolution')
    mapping = load_mapping_rules(mapping_path)
    contexts = {item['provenance_hash']: item for item in statement['contexts']}
    selected = []
    for record in statement['records']:
        context = contexts[record['provenance_hash']]
        scope, _ = _appfolio_scope(context, context['company'].strip() or 'UNASSIGNED')
        if scope == 'IN_SCOPE_APPFOLIO':
            selected.append((record, context))
    total_cents = sum(parse_to_cents(record['amount_str']) for record, _ in selected)
    if expected_transaction_count is not None and len(selected) != expected_transaction_count:
        raise ValueError(f'RAS transaction count control failed: {len(selected)} != {expected_transaction_count}')
    if expected_total_cents is not None and total_cents != expected_total_cents:
        raise ValueError(f'RAS amount control failed: {total_cents} != {expected_total_cents}')
    if execution_id is None:
        execution_id = _digest(dict(statement_sha256=statement['audit']['file_hash'],
                                    mapping_sha256=mapping['source_sha256'],
                                    catalog_content_hash=catalog['content_hash'],
                                    resolver_version=RESOLUTION_VERSION))[:24]
    rows = [resolve_property_destination(record, context, mapping, catalog) for record, context in selected]
    destination_total = sum(destination['allocated_amount_cents']
                            for row in rows for destination in row['destinations'])
    pending_total = sum(row['amount_cents'] for row in rows if row['resolution_status'] == 'REVIEW_REQUIRED')
    controls = dict(ras_transaction_count=len(rows), ras_total_cents=total_cents,
                    expected_transaction_count=expected_transaction_count,
                    expected_total_cents=expected_total_cents,
                    expected_controls_satisfied=(expected_transaction_count in (None, len(rows)) and
                                                 expected_total_cents in (None, total_cents)),
                    destination_total_cents=destination_total,
                    pending_total_cents=pending_total,
                    transaction_total_reconciled=sum(row['amount_cents'] for row in rows) == total_cents,
                    resolved_destination_totals_reconciled=all(
                        sum(destination['allocated_amount_cents'] for destination in row['destinations']) == row['amount_cents']
                        for row in rows if row['resolution_status'] == 'RESOLVED'),
                    no_financial_actions_invoked=True,
                    appfolio_matching_invoked=False, bulk_generated=False, email_dispatched=False,
                    financial_state_mutated=False)
    report = dict(schema_version=1, report_type='RAS_PROPERTY_DESTINATION_RESOLUTION_REPORT',
                  resolver_version=RESOLUTION_VERSION, execution_id=execution_id,
                  generated_at=now or datetime.now(timezone.utc).isoformat(timespec='seconds').replace('+00:00', 'Z'),
                  currency=AMEX_CURRENCY, statement_audit=statement['audit'],
                  mapping_rules_sha256=mapping['source_sha256'], catalog_content_hash=catalog['content_hash'],
                  catalog_source_sha256=catalog.get('source_sha256'),
                  scope_contract=dict(version=APPFOLIO_SCOPE_VERSION,
                                      population='IN_SCOPE_APPFOLIO only; HTR/RR exclusions remain out of scope'),
                  resolution_totals=dict(Counter(row['resolution_status'] for row in rows)),
                  review_reason_totals=dict(Counter(row['review_reason'] for row in rows if row['review_reason'])),
                  detail_rows=rows, controls=controls)
    report['report_sha256'] = _digest(report)
    return report


def create(statement_path, mapping_path, catalog_db, output, *, expected_transaction_count=None,
           expected_total_cents=None, execution_id=None, now=None):
    catalog = load_catalog_from_sqlite(catalog_db)
    report = build(statement_path, mapping_path, catalog,
                   expected_transaction_count=expected_transaction_count,
                   expected_total_cents=expected_total_cents, execution_id=execution_id, now=now)
    _write_once(output, report)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--statement', type=Path, required=True)
    parser.add_argument('--mapping', type=Path, required=True)
    parser.add_argument('--catalog-db', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--expected-transaction-count', type=int)
    parser.add_argument('--expected-total-cents', type=int)
    args = parser.parse_args()
    report = create(args.statement, args.mapping, args.catalog_db, args.output,
                    expected_transaction_count=args.expected_transaction_count,
                    expected_total_cents=args.expected_total_cents)
    print(json.dumps(dict(output=str(args.output), execution_id=report['execution_id'],
                          resolution_totals=report['resolution_totals'], controls=report['controls'],
                          report_sha256=report['report_sha256']), ensure_ascii=False))


if __name__ == '__main__':
    main()
