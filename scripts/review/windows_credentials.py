"""Windows Credential Manager boundary for the incremental receipt HMAC.

The secret is intentionally never accepted from a command-line argument,
environment variable, repository file, or database value.  The explicit
provisioning command reads it from a no-echo terminal prompt and stores UTF-8
bytes in a Generic Credential owned by the current Windows user.
"""
import ctypes
import getpass
import os
from ctypes import wintypes


INCREMENTAL_HMAC_TARGET = 'Rentify.IncrementalReceiptHmac.v1'
INCREMENTAL_HMAC_USERNAME = 'rentify-incremental-receipt'
_CRED_TYPE_GENERIC = 1
_CRED_PERSIST_LOCAL_MACHINE = 2
_ERROR_NOT_FOUND = 1168


class CredentialUnavailable(ValueError):
    """Raised without exposing the secret or platform error details."""


class _FILETIME(ctypes.Structure):
    _fields_ = [('dwLowDateTime', wintypes.DWORD), ('dwHighDateTime', wintypes.DWORD)]


class _CREDENTIALW(ctypes.Structure):
    _fields_ = [
        ('Flags', wintypes.DWORD),
        ('Type', wintypes.DWORD),
        ('TargetName', wintypes.LPWSTR),
        ('Comment', wintypes.LPWSTR),
        ('LastWritten', _FILETIME),
        ('CredentialBlobSize', wintypes.DWORD),
        ('CredentialBlob', ctypes.POINTER(ctypes.c_byte)),
        ('Persist', wintypes.DWORD),
        ('AttributeCount', wintypes.DWORD),
        ('Attributes', ctypes.c_void_p),
        ('TargetAlias', wintypes.LPWSTR),
        ('UserName', wintypes.LPWSTR),
    ]


def _advapi():
    if os.name != 'nt':
        raise CredentialUnavailable('Windows Credential Manager is unavailable')
    library = ctypes.WinDLL('Advapi32.dll', use_last_error=True)
    library.CredReadW.argtypes = (wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD,
                                  ctypes.POINTER(ctypes.POINTER(_CREDENTIALW)))
    library.CredReadW.restype = wintypes.BOOL
    library.CredWriteW.argtypes = (ctypes.POINTER(_CREDENTIALW), wintypes.DWORD)
    library.CredWriteW.restype = wintypes.BOOL
    library.CredFree.argtypes = (ctypes.c_void_p,)
    library.CredFree.restype = None
    return library


def _valid_secret(value):
    return isinstance(value, str) and len(value.encode('utf-8')) >= 32


def read_incremental_hmac_secret(*, target=INCREMENTAL_HMAC_TARGET, api=None):
    """Read the current user's credential and validate it without logging it."""
    api = _advapi() if api is None else api
    credential = ctypes.POINTER(_CREDENTIALW)()
    if not api.CredReadW(target, _CRED_TYPE_GENERIC, 0, ctypes.byref(credential)):
        # Deliberately collapse not-found, access, and malformed-platform errors.
        raise CredentialUnavailable('Incremental receipt authorization is unavailable')
    try:
        raw = ctypes.string_at(credential.contents.CredentialBlob,
                               credential.contents.CredentialBlobSize)
    finally:
        api.CredFree(credential)
    try:
        secret = raw.decode('utf-8')
    except UnicodeDecodeError as error:
        raise CredentialUnavailable('Incremental receipt authorization is unavailable') from error
    if not _valid_secret(secret):
        raise CredentialUnavailable('Incremental receipt authorization is unavailable')
    return secret


def write_incremental_hmac_secret(secret, *, target=INCREMENTAL_HMAC_TARGET, api=None):
    """Persist a validated secret in the current user's Generic Credential store.

    This is only called by an explicit operator command after separate approval.
    """
    if not _valid_secret(secret):
        raise ValueError('Incremental receipt secret must have at least 32 UTF-8 bytes')
    api = _advapi() if api is None else api
    encoded = secret.encode('utf-8')
    blob = (ctypes.c_byte * len(encoded)).from_buffer_copy(encoded)
    credential = _CREDENTIALW(Flags=0, Type=_CRED_TYPE_GENERIC, TargetName=target,
                              Comment=None, LastWritten=_FILETIME(),
                              CredentialBlobSize=len(encoded), CredentialBlob=blob,
                              Persist=_CRED_PERSIST_LOCAL_MACHINE, AttributeCount=0,
                              Attributes=None, TargetAlias=None,
                              UserName=INCREMENTAL_HMAC_USERNAME)
    if not api.CredWriteW(ctypes.byref(credential), 0):
        raise CredentialUnavailable('Unable to save incremental receipt authorization')


def credential_status(*, target=INCREMENTAL_HMAC_TARGET, reader=read_incremental_hmac_secret):
    """Return only non-sensitive readiness data for an operator verification."""
    try:
        reader(target=target)
    except CredentialUnavailable:
        return dict(target=target, available=False, source='windows_credential_manager')
    return dict(target=target, available=True, source='windows_credential_manager')


def prompt_and_write_incremental_hmac_secret(*, target=INCREMENTAL_HMAC_TARGET):
    """Explicit, no-echo provisioning path; never prints or returns the secret."""
    secret = getpass.getpass('Incremental receipt HMAC secret: ')
    write_incremental_hmac_secret(secret, target=target)
    return credential_status(target=target)
