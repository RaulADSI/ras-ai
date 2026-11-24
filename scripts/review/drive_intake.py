"""Operational intake boundary for persisted Apps Script Drive receipts."""
from scripts.review.drive_receipt import INCREMENTAL_REPORT_TYPE, prepare_receipt
from scripts.review.windows_credentials import CredentialUnavailable, read_incremental_hmac_secret


INCREMENTAL_SECRET_ENV = 'RENTIFY_INCREMENTAL_RECEIPT_HMAC_SECRET'


def is_authenticated_incremental_receipt(receipt, manifest, prepared):
    """Identify the incremental contract only after ``prepare_receipt`` passes.

    The manifest marker is used earlier solely to select the HMAC verification
    path.  This discriminator is called after that verification, and binds the
    guard to the authenticated report type, authorization, frozen manifest and
    prepared request identity rather than to a receipt-supplied label alone.
    """
    authorization = receipt['payload'].get('authorization')
    return (
        isinstance(authorization, dict) and
        receipt['payload'].get('report_type') == INCREMENTAL_REPORT_TYPE and
        authorization.get('envelope_version') == 1 and
        authorization.get('request_id') == manifest.get('request_id') and
        authorization.get('manifest_sha256') == manifest.get('incremental_manifest_sha256') and
        prepared['review_request_id'] == manifest.get('request_id')
    )


def require_incremental_g3_pending_only(receipt, prepared):
    """Reject an incremental receipt unless every validated response is inert.

    ``prepare_receipt`` authenticates the receipt and derives the decision that
    ``ReviewService`` would actually apply.  This guard deliberately checks both
    that semantic result and the submitted Property field: a G3 control receipt
    may not carry a property hint, even one that would otherwise be held as a
    Pending note for later human review.
    """
    raw_responses = receipt['payload']['responses']
    prepared_responses = prepared['responses']
    if len(raw_responses) != len(prepared_responses):
        raise ValueError('Incremental G3 receipt response count is invalid')
    for raw, response in zip(raw_responses, prepared_responses):
        if (raw['property'] != '' or
                set(response) != {'transaction_id', 'decision', 'notes'} or
                response['decision'] != 'PENDING'):
            raise ValueError('Incremental G3 receipt must contain only Pending responses')


def consume_drive_receipt(service, receipt, manifest, *, environ=None, credential_reader=read_incremental_hmac_secret):
    """Verify then submit one persisted receipt atomically through ReviewService.

    Historical receipts retain their existing contract. Incremental receipts
    require the server-only HMAC secret before any call that can mutate the
    ledger; the secret is neither returned nor persisted by this function.
    """
    secret = None
    if 'incremental_manifest_sha256' in manifest:
        # ``environ`` is retained only as an explicit test seam.  Production
        # intake reads the current Windows user's Credential Manager entry.
        if environ is None:
            try:
                secret = credential_reader()
            except CredentialUnavailable as error:
                raise ValueError('Incremental Drive intake authorization is unavailable') from error
        else:
            secret = environ.get(INCREMENTAL_SECRET_ENV)
        if not isinstance(secret, str) or len(secret.encode('utf-8')) < 32:
            raise ValueError('Incremental Drive intake authorization is unavailable')
    prepared = prepare_receipt(service, receipt, manifest, incremental_hmac_secret=secret)
    if is_authenticated_incremental_receipt(receipt, manifest, prepared):
        # This must precede submit: rejected G3 control receipts have no ledger
        # mutation, including no submission, decision, job, allocation or gate.
        require_incremental_g3_pending_only(receipt, prepared)
    return service.submit(prepared, declared_name=None, access_method='apps_script_drive_receipt')
