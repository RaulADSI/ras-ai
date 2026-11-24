import hashlib

from scripts.review.ras_property_resolution import (
    catalog_from_rows,
    mapping_from_rows,
    resolve_property_destination,
)


def _hash(label):
    return hashlib.sha256(label.encode('utf-8')).hexdigest()


def _catalog(*, units=None):
    return catalog_from_rows([
        dict(property_id='building-a', accounting_code='Building A', name='Building A', active=True,
             units=units or []),
        dict(property_id='building-b', accounting_code='Building B', name='Building B', active=True),
        dict(property_id='building-c', accounting_code='Building C', name='Building C', active=True),
    ], source_sha256=_hash('catalog'))


def _mapping(*, aliases=None, groups=None):
    rules = [dict(row_number=index + 2, category='Property', raw_text=key, mapped_value=value)
             for index, (key, value) in enumerate(aliases or [('Direct', 'Building A')])]
    allocations = [dict(row_number=index + 2, group_name=key, property_code=value)
                   for index, (key, value) in enumerate(groups or [])]
    return mapping_from_rows(rules, allocations, source_sha256=_hash('mapping'))


def _resolved(hint, amount_cents=100, *, mapping=None, catalog=None):
    sign = '-' if amount_cents < 0 else ''
    absolute = abs(amount_cents)
    amount_str = f'{sign}{absolute // 100}.{absolute % 100:02d}'
    record = dict(provenance_hash='a' * 64, row_number=7, original_date='2026-09-01', amount_str=amount_str)
    context = dict(merchant='Vendor', account_holder='ARMANDO ARMAS', company=hint, gl_hint='')
    return resolve_property_destination(record, context, mapping or _mapping(), catalog or _catalog())


def test_direct_property_alias_resolves_to_active_catalog_identity_with_mapping_hash():
    mapping, catalog = _mapping(), _catalog()
    result = _resolved('Direct', mapping=mapping, catalog=catalog)
    assert result['resolution_status'] == 'RESOLVED'
    assert result['resolution_method'] == 'DIRECT_ALIAS'
    assert result['property_id'] == 'building-a'
    assert result['destinations'] == [dict(property_id='building-a', property_name='Building A', unit_id=None,
                                            building_id=None, building_name=None, allocated_amount_cents=100)]
    assert mapping['source_sha256'] == _hash('mapping')


def test_explicit_unit_is_resolved_only_within_its_property():
    catalog = _catalog(units=[dict(unit_id='unit-101', aliases=['101'])])
    result = _resolved('Direct Unit 101', mapping=_mapping(), catalog=catalog)
    assert result['resolution_status'] == 'RESOLVED'
    assert result['resolution_method'] == 'UNIT_ALIAS'
    assert result['property_id'] == 'building-a'
    assert result['unit_id'] == 'unit-101'


def test_explicit_three_building_group_distributes_cents_deterministically():
    mapping = _mapping(groups=[('Complex', 'Building A'), ('Complex', 'Building B'), ('Complex', 'Building C')])
    result = _resolved('Complex', 100, mapping=mapping)
    assert result['resolution_status'] == 'RESOLVED'
    assert result['resolution_method'] == 'EQUAL_BUILDING_DISTRIBUTION'
    assert [(row['building_id'], row['allocated_amount_cents']) for row in result['destinations']] == [
        ('building-a', 34), ('building-b', 33), ('building-c', 33),
    ]
    assert sum(row['allocated_amount_cents'] for row in result['destinations']) == 100


def test_credit_group_distribution_preserves_sign_and_exact_total():
    mapping = _mapping(groups=[('Complex', 'Building A'), ('Complex', 'Building B'), ('Complex', 'Building C')])
    result = _resolved('Complex', -100, mapping=mapping)
    assert [row['allocated_amount_cents'] for row in result['destinations']] == [-34, -33, -33]
    assert sum(row['allocated_amount_cents'] for row in result['destinations']) == -100


def test_unknown_property_alias_stays_review_required_without_destination():
    result = _resolved('Unknown property')
    assert result['resolution_status'] == 'REVIEW_REQUIRED'
    assert result['review_reason'] == 'NO_APPROVED_PROPERTY_MAPPING'
    assert result['destinations'] == []


def test_ambiguous_unit_stays_review_required_without_inference():
    catalog = _catalog(units=[dict(unit_id='unit-a', aliases=['101']), dict(unit_id='unit-b', aliases=['101'])])
    result = _resolved('Direct Apt 101', catalog=catalog)
    assert result['resolution_status'] == 'REVIEW_REQUIRED'
    assert result['review_reason'] == 'AMBIGUOUS_UNIT'
    assert result['destinations'] == []
