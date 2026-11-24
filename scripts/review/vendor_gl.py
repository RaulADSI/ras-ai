"""Deterministic vendor/GL resolution from an explicitly supplied directory.

This is opt-in. It never uses fuzzy names, merchant substrings or guessed GLs.
"""
import hashlib
import io
import re
from pathlib import Path

from scripts.vendor_aliases import lookup_vendor_alias


def normalized(value):
    return ' '.join(value.casefold().split()) if isinstance(value, str) else ''


def missing(value):
    return value is None or (isinstance(value, str) and normalized(value) in ('', 'default_gl', 'requires_gl'))


class VendorDirectory:
    def __init__(self, vendors, accounts, *, source_sha256, source_name):
        self.vendors = vendors
        self.accounts = accounts
        self.source_sha256 = source_sha256
        self.source_name = source_name

    def match(self, *names):
        keys = {normalized(name) for name in names if normalized(name)}
        for name in names:
            alias = lookup_vendor_alias(name)
            if alias:
                keys.add(normalized(alias.vendor_name))
        matches = [row for row in self.vendors if keys.intersection(
            {normalized(row['name']), normalized(row['company_name'])} - {''})]
        return matches[0] if len(matches) == 1 else None, matches

    def account(self, value):
        if not isinstance(value, str):
            return None
        # Accept the directory's `6435 - Name` and chart's `6435: Name`,
        # but never discard a conflicting description attached to a code.
        match = re.fullmatch(r'\s*(\d+(?:-\d+)?)\s*(?:(?::|-)\s*(.+))?', value)
        if not match:
            return None
        candidates = [a for a in self.accounts if a['code'] == match[1]]
        if len(candidates) != 1:
            return None
        account = candidates[0]
        if match[2] and normalized(match[2]) != normalized(account['name']):
            return None
        return account


def read_vendor_directory(path):
    from openpyxl import load_workbook
    raw = Path(path).read_bytes()
    workbook = load_workbook(io.BytesIO(raw), read_only=True, data_only=False)
    try:
        vendors, accounts = [], []
        for sheet, required in [('vendor_directory', ('company_name', 'name', 'default_gl_account')),
                                ('gl_accounts', ('gl_account',))]:
            rows = workbook[sheet].iter_rows(values_only=True)
            headers = next(rows)
            if any(headers.count(key) != 1 for key in required):
                raise ValueError('Missing or ambiguous directory headers')
            for row_number, values in enumerate(rows, 2):
                row = {key: values[headers.index(key)] for key in required}
                if any(isinstance(value, str) and value.startswith('=') for value in row.values()):
                    raise ValueError('Formula in vendor/GL identity')
                if any(value is not None and not isinstance(value, str) for value in row.values()):
                    raise ValueError('Directory identities must be text')
                if sheet == 'vendor_directory':
                    if not normalized(row['name']) and not normalized(row['company_name']):
                        continue
                    vendors.append(dict(row, sheet=sheet, row=row_number))
                elif row['gl_account'] and row['gl_account'].strip():
                    match = re.fullmatch(r'\s*(\d+(?:-\d+)?)\s*:\s*(.+)', row['gl_account'])
                    if not match:
                        raise ValueError('Invalid chart account')
                    accounts.append(dict(code=match[1], name=match[2].strip(),
                                         value=row['gl_account'].strip(), sheet=sheet, row=row_number))
        return VendorDirectory(vendors, accounts, source_sha256=hashlib.sha256(raw).hexdigest(), source_name=Path(path).name)
    finally:
        workbook.close()


def resolve_gl(directory, *, vendor_name, merchant_raw='', client_gl=None, rule_gl=None):
    if any(value is not None and not isinstance(value, str) for value in (client_gl, rule_gl)):
        raise ValueError('Explicit GL must be text')
    vendor, candidates = directory.match(vendor_name, merchant_raw)
    default = vendor['default_gl_account'] if vendor else None
    sources = [('CLIENT', client_gl), ('AUTHORIZED_RULE', rule_gl), ('VENDOR_DIRECTORY', default)]
    selected = next(((source, value) for source, value in sources if not missing(value)), ('NONE', None))
    source, value = selected
    account = directory.account(value) if value is not None else None
    blockers = []
    if vendor is None:
        blockers.append('REQUIRES_VENDOR')
    if account is None:
        blockers.append('REQUIRES_GL')
    discrepancies = []
    for other_source, other_value in sources:
        if other_source == source or missing(other_value):
            continue
        other_account = directory.account(other_value)
        same = account and other_account and account['code'] == other_account['code']
        if not same and normalized(value) != normalized(other_value):
            discrepancies.append(dict(selected_source=source, selected_gl=value,
                                      other_source=other_source, other_gl=other_value))
    return dict(gl_account=value if source in ('CLIENT', 'AUTHORIZED_RULE') else account['value'] if account else None,
                gl_source=source, canonical_gl=account['value'] if account else None,
                vendor_name=(vendor['name'] or vendor['company_name']).strip() if vendor else vendor_name,
                vendor_evidence=vendor, vendor_candidates=candidates, blockers=blockers,
                invalid_selected_gl=value is not None and account is None, discrepancies=discrepancies,
                source_sha256=directory.source_sha256, source_name=directory.source_name,
                gl_inputs=dict(client_gl=client_gl, rule_gl=rule_gl, vendor_default=default))


def read_authorized_gl_rules(path):
    """Read explicit Vendor GL hints; never borrow fuzzy/property hints."""
    from openpyxl import load_workbook
    raw = Path(path).read_bytes()
    workbook = load_workbook(io.BytesIO(raw), read_only=True, data_only=False)
    try:
        rows = workbook['Rules'].iter_rows(values_only=True)
        headers = next(rows)
        required = ('Category','Raw_Text (Key)','Mapped_Value','GL_Account_Hint')
        if any(headers.count(key) != 1 for key in required):
            raise ValueError('Invalid authorized rules headers')
        result = []
        for number, values in enumerate(rows,2):
            row = dict(zip(headers, values))
            if normalized(row['Category']) != 'vendor' or missing(row['GL_Account_Hint']):
                continue
            if any(not isinstance(row[key],str) or row[key].startswith('=') for key in ('Category','Mapped_Value','GL_Account_Hint')) or (
                row['Raw_Text (Key)'] is not None and (not isinstance(row['Raw_Text (Key)'],str) or row['Raw_Text (Key)'].startswith('='))):
                raise ValueError('Invalid explicit vendor GL rule')
            result.append(dict(merchant=row['Raw_Text (Key)'],vendor=row['Mapped_Value'],
                               gl=row['GL_Account_Hint'],row=number,sheet='Rules',
                               source_name=Path(path).name,source_sha256=hashlib.sha256(raw).hexdigest()))
        return result
    finally:
        workbook.close()


def match_authorized_gl(rules, *, vendor_name, merchant_raw):
    matches = [row for row in rules if (normalized(merchant_raw) and normalized(row['merchant']) == normalized(merchant_raw))
               or (normalized(vendor_name) and normalized(row['vendor']) == normalized(vendor_name))]
    if len({normalized(row['gl']) for row in matches}) > 1:
        raise ValueError('Conflicting authorized GL rules; manual resolution required')
    if not matches:
        return {}
    return dict(rule_gl=matches[0]['gl'], rule_reference=matches)
