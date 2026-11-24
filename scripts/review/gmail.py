"""Gmail send-only OAuth adapter, isolated from the ingestion readonly token."""
import base64
import os
from pathlib import Path

SEND_SCOPE = 'https://www.googleapis.com/auth/gmail.send'


def authorize(credentials_path, token_path):
    """Explicit operator command; never opens OAuth during a worker iteration."""
    from google_auth_oauthlib.flow import InstalledAppFlow
    destination = Path(token_path)
    if destination.exists():
        raise ValueError('Choose a new send-only token path; existing tokens are not overwritten')
    credentials = InstalledAppFlow.from_client_secrets_file(str(credentials_path), [SEND_SCOPE]).run_local_server(port=0)
    destination.parent.mkdir(parents=True, exist_ok=True)
    with destination.open('x', encoding='utf-8') as stream:
        stream.write(credentials.to_json())


def gmail_sender(token_path):
    from google.oauth2.credentials import Credentials
    from google.auth.transport.requests import Request
    from googleapiclient.discovery import build
    path = Path(token_path)
    credentials = Credentials.from_authorized_user_file(str(path))
    if not credentials.has_scopes([SEND_SCOPE]):
        raise ValueError('Gmail send-only authorization required; the ingestion readonly token is insufficient')
    if not credentials.valid:
        if not credentials.refresh_token:
            raise ValueError('Gmail authorization required')
        credentials.refresh(Request())
        # Refresh stays in the separate configured credential store.
        temporary = path.with_name(path.name + '.refresh.tmp')
        temporary.write_text(credentials.to_json(), encoding='utf-8')
        os.replace(temporary, path)
    service = build('gmail', 'v1', credentials=credentials, cache_discovery=False)
    return gmail_api_sender(service)


def gmail_api_sender(service):
    def send(message):
        raw = base64.urlsafe_b64encode(message.as_bytes()).decode('ascii')
        result = service.users().messages().send(userId='me', body={'raw': raw}).execute(num_retries=0)
        if not isinstance(result, dict) or not result.get('id'):
            raise RuntimeError('Gmail returned no delivery reference')
        return result['id']
    return send


def configured_sender():
    provider = os.environ.get('RENTIFY_REVIEW_EMAIL_PROVIDER', 'gmail')
    if provider == 'gmail':
        return gmail_sender(os.environ['RENTIFY_GMAIL_TOKEN_FILE'])
    if provider == 'smtp':
        from scripts.review.delivery import smtp_sender
        return smtp_sender(host=os.environ['RENTIFY_SMTP_HOST'], port=int(os.environ.get('RENTIFY_SMTP_PORT', '465')),
                           username=os.environ['RENTIFY_SMTP_USER'], password=os.environ['RENTIFY_SMTP_PASSWORD'])
    raise ValueError('Unsupported email provider')
