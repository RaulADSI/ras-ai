"""G4.5 evidence-only Property → Building exception resolutions.

This module cannot write allocations, candidates, gates, batches, exports, or
AppFolio records.  A catalog is Accounting Rentify-approved and immutable;
browser input may only select identities already present in that catalog.
"""
from scripts.review.service import ReviewService, digest, encoded, exact_keys, text, utcnow

_METHODS = ('BUILDING_SELECTED', 'EQUAL_BUILDING_DISTRIBUTION')
_PROTECTED = ('allocations', 'export_batches', 'export_items', 'g4_allocation_candidates',
              'g4_financial_gate_results', 'g4_internal_export_batches', 'g4_internal_export_items')


def _hash(value, field):
    text(value, field)
    if len(value) != 64 or any(char not in '0123456789abcdef' for char in value):
        raise ValueError(f'Invalid {field}')
    return value


def _timestamp(value, field):
    text(value, field)
    if not value.endswith('Z'):
        raise ValueError(f'Invalid {field}')
    return value


def catalog_content_hash(catalog):
    """Canonical hash which Accounting Rentify approves for one catalog version."""
    body = _catalog_body(catalog, verify_approval=False)[0]
    return digest(encoded(body))


def _catalog_body(catalog, *, verify_approval):
    exact_keys(catalog, ('catalog_id', 'catalog_version', 'status', 'effective_from_utc', 'effective_to_utc',
                         'properties', 'approval'))
    text(catalog['catalog_id'], 'catalog_id')
    if type(catalog['catalog_version']) is not int or catalog['catalog_version'] < 1:
        raise ValueError('Invalid catalog_version')
    if catalog['status'] != 'ACTIVE':
        raise ValueError('New building catalog versions must be ACTIVE')
    _timestamp(catalog['effective_from_utc'], 'effective_from_utc')
    if catalog['effective_to_utc'] is not None:
        _timestamp(catalog['effective_to_utc'], 'effective_to_utc')
        if catalog['effective_to_utc'] <= catalog['effective_from_utc']:
            raise ValueError('Invalid catalog effective period')
    properties, property_ids, building_ids = [], set(), set()
    if not isinstance(catalog['properties'], list) or not catalog['properties']:
        raise ValueError('At least one Property with Buildings is required')
    for property_ in catalog['properties']:
        exact_keys(property_, ('property_id', 'property_name', 'buildings'))
        property_id, name = text(property_['property_id'], 'property_id'), text(property_['property_name'], 'property_name')
        if property_id in property_ids or not isinstance(property_['buildings'], list) or not property_['buildings']:
            raise ValueError('Duplicate Property or missing Buildings')
        property_ids.add(property_id); buildings, local_ids = [], set()
        for building in property_['buildings']:
            exact_keys(building, ('building_id', 'building_name'))
            building_id, building_name = text(building['building_id'], 'building_id'), text(building['building_name'], 'building_name')
            if building_id in building_ids or building_id in local_ids:
                raise ValueError('Duplicate Building identity')
            building_ids.add(building_id); local_ids.add(building_id)
            buildings.append(dict(building_id=building_id, building_name=building_name))
        properties.append(dict(property_id=property_id, property_name=name,
                               buildings=sorted(buildings, key=lambda item: item['building_id'])))
    body = dict(catalog_id=catalog['catalog_id'], catalog_version=catalog['catalog_version'], status='ACTIVE',
                effective_from_utc=catalog['effective_from_utc'], effective_to_utc=catalog['effective_to_utc'],
                properties=sorted(properties, key=lambda item: item['property_id']))
    approval = catalog['approval']
    exact_keys(approval, ('authority', 'approved_by', 'approved_at_utc', 'approval_reference',
                          'approval_evidence_sha256', 'approved_content_hash'))
    if approval['authority'] != 'Accounting Rentify':
        raise ValueError('Only Accounting Rentify may approve a Building catalog')
    for field in ('authority', 'approved_by', 'approval_reference'):
        text(approval[field], f'approval.{field}')
    _timestamp(approval['approved_at_utc'], 'approval.approved_at_utc')
    _hash(approval['approval_evidence_sha256'], 'approval.approval_evidence_sha256')
    content_hash = digest(encoded(body))
    if verify_approval and approval['approved_content_hash'] != content_hash:
        raise ValueError('Approval does not cover this exact Building catalog')
    return body, content_hash


def register_catalog(conn, catalog):
    body, content_hash = _catalog_body(catalog, verify_approval=True)
    approval = catalog['approval']
    service = ReviewService(conn)
    with service.ledger._atomic():
        old = conn.execute('SELECT content_hash FROM g4_exception_building_catalog_versions WHERE catalog_id=? AND catalog_version=?',
                           (body['catalog_id'], body['catalog_version'])).fetchone()
        if old:
            if old[0] != content_hash:
                raise ValueError('Catalog version reused with different content')
            return dict(catalog_id=body['catalog_id'], catalog_version=body['catalog_version'], content_hash=content_hash, duplicate=True)
        conn.execute('''INSERT INTO g4_exception_building_catalog_versions VALUES (?,?,?,?,?,?,?,?,?,?,?,?)''',
                     (body['catalog_id'], body['catalog_version'], body['status'], body['effective_from_utc'], body['effective_to_utc'],
                      approval['authority'], approval['approved_by'], approval['approved_at_utc'], approval['approval_reference'],
                      approval['approval_evidence_sha256'], encoded(body), content_hash))
        for property_ in body['properties']:
            for building in property_['buildings']:
                conn.execute('INSERT INTO g4_exception_building_catalog_entries VALUES (?,?,?,?,?,?)',
                             (body['catalog_id'], body['catalog_version'], property_['property_id'], property_['property_name'],
                              building['building_id'], building['building_name']))
    return dict(catalog_id=body['catalog_id'], catalog_version=body['catalog_version'], content_hash=content_hash, duplicate=False)


def equal_distribution(amount_cents, buildings):
    """Stable largest-remainder split, exact to cents, including credits."""
    if type(amount_cents) is not int or amount_cents == 0:
        raise ValueError('A nonzero integer amount is required')
    if not isinstance(buildings, list) or not buildings or any(not isinstance(item, str) or not item for item in buildings):
        raise ValueError('Authorized Building identities are required')
    ordered = sorted(buildings)
    if len(ordered) != len(set(ordered)) or abs(amount_cents) < len(ordered):
        raise ValueError('Equal distribution would create a zero-cent Building amount')
    cents, remainder = divmod(abs(amount_cents), len(ordered)); sign = 1 if amount_cents > 0 else -1
    result = [dict(building_id=building, allocated_amount_cents=sign * (cents + (index < remainder)))
              for index, building in enumerate(ordered)]
    if sum(item['allocated_amount_cents'] for item in result) != amount_cents:
        raise RuntimeError('Building distribution did not conserve cents')
    return result


def _snapshot(conn):
    return {table: conn.execute(f'SELECT * FROM {table}').fetchall() for table in _PROTECTED}


def record_resolution(conn, request, *, recorded_at_utc=None):
    """Persist immutable evidence only for a pre-existing exception workflow case."""
    exact_keys(request, ('workflow_id', 'case_id', 'property_id', 'building_id', 'resolution_method', 'notes'))
    for field in ('workflow_id', 'case_id', 'property_id', 'notes'):
        text(request[field], field, 4000 if field == 'notes' else 200)
    if request['resolution_method'] not in _METHODS:
        raise ValueError('Invalid resolution_method')
    if request['building_id'] is not None:
        text(request['building_id'], 'building_id')
    before = _snapshot(conn)
    case = conn.execute('''SELECT c.transaction_id,c.amount_cents,w.workflow_id FROM g4_exception_cases c
                           JOIN g4_exception_workflow_cases wc ON wc.case_id=c.case_id
                           JOIN g4_exception_workflows w ON w.workflow_id=wc.workflow_id
                           WHERE c.case_id=? AND w.workflow_id=?''', (request['case_id'], request['workflow_id'])).fetchone()
    if not case:
        raise ValueError('Case is not authorized for this exception workflow')
    catalog = conn.execute('''SELECT catalog_id,catalog_version,content_hash FROM g4_exception_building_catalog_versions
                              WHERE status='ACTIVE' ORDER BY catalog_id,catalog_version''').fetchall()
    if len(catalog) != 1:
        raise ValueError('Exactly one active approved Building catalog is required')
    catalog_id, catalog_version, catalog_hash = catalog[0]
    rows = conn.execute('''SELECT building_id FROM g4_exception_building_catalog_entries
                           WHERE catalog_id=? AND catalog_version=? AND property_id=? ORDER BY building_id''',
                        (catalog_id, catalog_version, request['property_id'])).fetchall()
    buildings = [row[0] for row in rows]
    if not buildings:
        raise ValueError('Property is unavailable in the approved Building catalog')
    if request['resolution_method'] == 'BUILDING_SELECTED':
        if request['building_id'] not in buildings:
            raise ValueError('Building is not valid for the selected Property')
        allocations = [dict(building_id=request['building_id'], allocated_amount_cents=case[1])]
    else:
        if request['building_id'] is not None:
            raise ValueError('Equal distribution cannot select one Building')
        allocations = equal_distribution(case[1], buildings)
    response = dict(workflow_id=request['workflow_id'], case_id=request['case_id'], property_id=request['property_id'],
                    building_id=request['building_id'], resolution_method=request['resolution_method'], notes=request['notes'])
    response_hash = digest(encoded(response))
    old = conn.execute('SELECT response_hash,resolution_id FROM g4_exception_building_resolutions WHERE workflow_id=? AND case_id=?',
                       (request['workflow_id'], request['case_id'])).fetchone()
    if old:
        if old[0] != response_hash:
            raise ValueError('Exception Building resolution already recorded; historical evidence is immutable')
        return dict(resolution_id=old[1], duplicate=True)
    resolution_id = digest(encoded(dict(response_hash=response_hash, catalog_content_hash=catalog_hash)))
    evidence = dict(schema_version=1, transaction_id=case[0], original_amount_cents=case[1], catalog_id=catalog_id,
                    catalog_version=catalog_version, catalog_content_hash=catalog_hash, response=response,
                    allocations=allocations, conserved_cents=sum(item['allocated_amount_cents'] for item in allocations) == case[1])
    evidence_hash = digest(encoded(evidence)); recorded_at_utc = recorded_at_utc or utcnow()
    service = ReviewService(conn)
    with service.ledger._atomic():
        for allocation in allocations:
            conn.execute('''INSERT INTO g4_exception_building_resolutions VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)''',
                         (resolution_id, request['workflow_id'], request['case_id'], case[0], request['property_id'], allocation['building_id'],
                          case[1], allocation['allocated_amount_cents'], request['resolution_method'], catalog_id, catalog_version,
                          catalog_hash, response_hash, encoded(evidence), evidence_hash, recorded_at_utc))
    if _snapshot(conn) != before:
        raise RuntimeError('Exception Building resolution changed a protected financial or export table')
    return dict(resolution_id=resolution_id, duplicate=False, allocations=allocations, evidence_hash=evidence_hash)
