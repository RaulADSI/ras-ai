"""Request-scoped capabilities and revocable sessions; never log raw tokens."""
import hashlib
import hmac
import secrets
from datetime import datetime, timedelta, timezone
from urllib.parse import urlsplit

from scripts.review.service import digest


def public_origin(value):
    parsed = urlsplit(value)
    if parsed.scheme != 'https' or not parsed.netloc or parsed.username or parsed.password or parsed.path not in ('', '/') or parsed.query or parsed.fragment:
        raise ValueError('Public origin must be an HTTPS origin without a path')
    return value.rstrip('/')


class ReviewAccess:
    def __init__(self, service, secret):
        if not isinstance(secret, str) or len(secret.encode()) < 32:
            raise ValueError('RENTIFY_REVIEW_SECRET must have at least 32 bytes')
        self.service = service
        self.secret = secret.encode()

    def sign(self, message):
        return hmac.new(self.secret, message.encode(), hashlib.sha256).hexdigest()

    def token(self, request_id):
        request = self.service.active(request_id)
        return self.sign(f"link:{request_id}:{request['token_version']}:{request['expires_at']}")

    def exchange(self, request_id, token):
        with self.service.ledger._atomic():
            request = self.service.active(request_id)
            if not isinstance(token, str) or not hmac.compare_digest(token, self.token(request_id)):
                raise ValueError('Invalid review access')
            session = secrets.token_urlsafe(32)
            csrf = self.sign('csrf:' + session)
            expiry = min(request['expires_at'], (datetime.fromisoformat(self.service.now()) + timedelta(hours=1)).isoformat(timespec='seconds'))
            self.service.conn.execute('DELETE FROM review_sessions WHERE expires_at<=?', (self.service.now(),))
            self.service.conn.execute('INSERT INTO review_sessions VALUES (?,?,?,?,?)',
                                      (digest(session), request_id, request['token_version'], digest(csrf), expiry))
            return session

    def authorize(self, request_id, session, csrf=None):
        request = self.service.active(request_id)
        row = self.service.conn.execute('SELECT request_id,token_version,csrf_hash,expires_at FROM review_sessions WHERE session_hash=?', (digest(session),)).fetchone()
        if not row or row[0] != request_id or row[1] != request['token_version'] or row[3] <= self.service.now():
            raise ValueError('Review session expired or unavailable')
        if csrf is not None and not hmac.compare_digest(row[2], digest(csrf)):
            raise ValueError('Invalid CSRF token')
        return request

    def rate_limit(self, remote):
        # HMAC avoids storing raw client addresses. Shared across WSGI processes.
        bucket = self.sign('rate:' + remote)
        window = int(datetime.fromisoformat(self.service.now()).timestamp()) // 60
        with self.service.ledger._atomic():
            self.service.conn.execute('DELETE FROM review_rate_limits WHERE window<?', (window - 2,))
            self.service.conn.execute('''INSERT INTO review_rate_limits VALUES (?,?,1)
                ON CONFLICT(bucket) DO UPDATE SET window=excluded.window,
                attempts=CASE WHEN review_rate_limits.window=excluded.window THEN review_rate_limits.attempts+1 ELSE 1 END''', (bucket, window))
            attempts = self.service.conn.execute('SELECT attempts FROM review_rate_limits WHERE bucket=?', (bucket,)).fetchone()[0]
        if attempts > 60:
            raise ValueError('Too many requests; try again later')
