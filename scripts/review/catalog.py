"""Read-only catalog adapters. Never infer legal company membership from aliases."""
import json
import hashlib
import io
import uuid
from pathlib import Path


def inspect_mapping_rules(path):
    from openpyxl import load_workbook
    raw = Path(path).read_bytes()
    workbook = load_workbook(io.BytesIO(raw), read_only=True, data_only=False)
    try:
        candidates, aliases = {}, {}
        for sheet_name, category, target_column in [('Rules', 'Property', 'Mapped_Value'), ('Allocations', None, 'Property_Code')]:
            if sheet_name not in workbook.sheetnames:
                continue
            rows = workbook[sheet_name].iter_rows(values_only=True)
            headers = [str(value or '').strip() for value in next(rows)]
            if target_column not in headers:
                raise ValueError(f'Missing {target_column} in {sheet_name}')
            for row_number, row in enumerate(rows, 2):
                row = dict(zip(headers, row))
                if category and str(row.get('Category', '')).strip().casefold() != category.casefold():
                    continue
                if any(isinstance(row.get(key), str) and row[key].startswith('=')
                       for key in (target_column, 'Raw_Text (Key)', 'Group_Name')):
                    raise ValueError(f'Formula in property identity: {sheet_name} row {row_number}')
                target = str(row.get(target_column) or '').strip()
                if not target:
                    continue
                candidates.setdefault(target, []).append(dict(sheet=sheet_name, row=row_number))
                if category:
                    alias = str(row.get('Raw_Text (Key)') or '').strip().casefold()
                    aliases.setdefault(alias, set()).add(target)
        # Resolve only explicit, unambiguous alias references (e.g. Office).
        # Never merge approximate names, addresses, or different ZIP spellings.
        def resolve(target, seen=()):
            key = target.casefold()
            if key not in aliases:
                return target
            targets = aliases[key]
            if targets == {target}:
                return target
            if key in seen or len(targets) != 1:
                raise ValueError(f'Ambiguous or cyclic property target: {target}')
            return resolve(next(iter(targets)), seen + (key,))
        resolved = {}
        for target, sources in candidates.items():
            canonical = resolve(target)
            resolved.setdefault(canonical, []).extend(dict(source, original_target=target) for source in sources)
        return dict(candidates=[dict(accounting_code=target, sources=sources) for target, sources in sorted(resolved.items())],
                    ambiguous_aliases={key: sorted(values) for key, values in aliases.items() if len(values) > 1},
                    has_review_catalog='ReviewProperties' in workbook.sheetnames,
                    source_sha256=hashlib.sha256(raw).hexdigest())
    finally:
        workbook.close()


def import_mapping_rules(service, path, *, company):
    """User-authorized legacy workbook for the RAS review scope, not legal ownership.

    IDs are minted once and persisted, never derived from aliases or row numbers.
    Source history and membership authorization are committed with the catalog.
    """
    if company != 'RAS':
        raise ValueError('Legacy mapping_rules authorization is restricted to RAS')
    inspection = inspect_mapping_rules(path)
    candidates = inspection['candidates']
    if not candidates:
        raise ValueError('No property destinations in mapping_rules.xlsx')
    with service.ledger._atomic():
        prior = service.conn.execute("SELECT payload_json FROM audit_events WHERE event_type='MAPPING_RULES_CATALOG_IMPORTED' ORDER BY event_id DESC LIMIT 1").fetchone()
        previous = json.loads(prior[0]) if prior else None
        codes = {row['accounting_code'] for row in candidates}
        previous_codes = {row['accounting_code'] for row in previous['properties']} if previous else set()
        if previous_codes - codes and codes - previous_codes:
            raise ValueError('Property destinations removed and added together; reconcile renames explicitly to preserve IDs')
        properties = []
        for candidate in candidates:
            code = candidate['accounting_code']
            old = service.conn.execute('SELECT property_id,name FROM review_properties WHERE company=? AND accounting_code=?', (company, code)).fetchone()
            properties.append(dict(property_id=old[0] if old else 'prop_' + uuid.uuid4().hex,
                                   company=company, name=old[1] if old else code,
                                   accounting_code=code, active=True))
        retired = []
        if previous:
            for prop in previous['properties']:
                if prop['accounting_code'] not in codes:
                    row = service.conn.execute('SELECT property_id,company,name,accounting_code FROM review_properties WHERE property_id=?', (prop['property_id'],)).fetchone()
                    if row:
                        retired.append(dict(zip(('property_id','company','name','accounting_code'), row), active=False))
        # Keep the source import atomic with identity allocation and retirement.
        service._import_catalog(properties + retired)
        event = dict(company=company, source_path=str(Path(path).resolve()),
                     source_sha256=inspection['source_sha256'],
                     authorization='USER_SELECTED_MAPPING_RULES_FOR_RAS_REVIEW',
                     membership_basis='authorized_review_scope_not_legal_ownership',
                     properties=properties, retired=retired, candidates=candidates,
                     ambiguous_aliases=inspection['ambiguous_aliases'])
        if previous != event:
            service.ledger._audit('MAPPING_RULES_CATALOG_IMPORTED', event)
        return dict(properties=properties, retired=retired, ambiguous_aliases=inspection['ambiguous_aliases'],
                    source_sha256=inspection['source_sha256'])


def sync_catalog(service, path, *, company):
    path = Path(path)
    if path.suffix.lower() == '.xlsx':
        from openpyxl import load_workbook
        workbook = load_workbook(path, read_only=True)
        try:
            explicit = 'ReviewProperties' in workbook.sheetnames
        finally:
            workbook.close()
        if not explicit:
            return import_mapping_rules(service, path, company=company)
    properties = load_catalog(path)
    service.import_catalog(properties)
    return dict(properties=properties)


def load_catalog(path):
    path = Path(path)
    if path.suffix.lower() == '.json':
        return json.loads(path.read_text(encoding='utf-8-sig'))
    if path.suffix.lower() != '.xlsx':
        raise ValueError('Catalog must be JSON or XLSX')
    from openpyxl import load_workbook
    workbook = load_workbook(path, read_only=True, data_only=False)
    try:
        if 'ReviewProperties' not in workbook.sheetnames:
            raise ValueError('mapping_rules.xlsx lacks ReviewProperties: explicit property_id/company/name/accounting_code/active mapping required; Rules aliases are not identities or company membership')
        rows = workbook['ReviewProperties'].iter_rows()
        headers = [str(cell.value or '').strip() for cell in next(rows)]
        required = {'property_id', 'company', 'name', 'accounting_code', 'active'}
        if len(headers) != len(set(headers)) or set(headers) != required:
            raise ValueError('ReviewProperties requires exactly property_id,company,name,accounting_code,active')
        result = []
        for cells in rows:
            if all(cell.value is None for cell in cells):
                continue
            if any(cell.data_type == 'f' for cell in cells):
                raise ValueError('Catalog identities must be explicit values, not formulas')
            result.append(dict(zip(headers, [cell.value for cell in cells])))
        return result
    finally:
        workbook.close()
