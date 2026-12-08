"""HMAC-SHA256 request signing.

The client sends four headers: `X-Client-Id`, `X-Timestamp` (unix seconds), `X-Nonce` (random,
used once) and `X-Signature` (hex). The signature is made with the client's own secret and covers,
joined by newlines: client id, timestamp, nonce, method, path with query, and the raw body. Binding method and path stops a signed `GET` from being
replayed as another call; the nonce store stops a captured request from being replayed at
all inside the time window.
"""

import hashlib
import hmac
import re
import secrets
from collections.abc import Mapping, Sequence

CLIENT_HEADER = "X-Client-Id"
TIMESTAMP_HEADER = "X-Timestamp"
MAX_TIMESTAMP_DIGITS = 12
NONCE_HEADER = "X-Nonce"
SIGNATURE_HEADER = "X-Signature"
NONCE_PATTERN = re.compile(r"^[A-Za-z0-9_-]{16,64}$")
SIGNATURE_PATTERN = re.compile(r"^[0-9a-f]{64}$")


class SignatureError(Exception):
    def __init__(self, slug: str, detail: str) -> None:
        super().__init__(detail)
        self.slug = slug
        self.detail = detail


def canonical(client_id: str, timestamp: str, nonce: str, method: str, target: str, body: bytes) -> bytes:
    parts = [client_id.encode(), timestamp.encode(), nonce.encode(), method.upper().encode(), target.encode(), body]
    return b"\n".join(parts)


def sign(secret: bytes, client_id: str, timestamp: str, nonce: str, method: str, target: str, body: bytes) -> str:
    return hmac.new(secret, canonical(client_id, timestamp, nonce, method, target, body), hashlib.sha256).hexdigest()


def signed_headers(
    secret: bytes, client_id: str, method: str, target: str, body: bytes, *, now: float, nonce: str | None = None
) -> dict[str, str]:
    """Headers a client adds to a request (used by the tests and the README example)."""
    timestamp = str(int(now))
    nonce = nonce or secrets.token_urlsafe(16)
    return {
        CLIENT_HEADER: client_id,
        TIMESTAMP_HEADER: timestamp,
        NONCE_HEADER: nonce,
        SIGNATURE_HEADER: sign(secret, client_id, timestamp, nonce, method, target, body),
    }


def client_id_of(headers: Mapping[str, str]) -> str | None:
    return headers.get(CLIENT_HEADER) or None


def verify(
    secrets: Sequence[bytes],
    client_id: str,
    headers: Mapping[str, str],
    method: str,
    target: str,
    body: bytes,
    *,
    now: float,
    window_seconds: int,
) -> tuple[str, int]:
    """Check the signature and the time window; returns the nonce (the caller records it) and the index of the secret that signed.

    A client may hold two live secrets during a rotation, so the signature is tried against each; all
    are always tried, so the time does not tell which one matched. The signature is checked before the
    nonce is looked at, so a caller without the secret cannot fill the nonce store. The caller looks the
    secrets up by client id; for an unknown client it passes a throw-away one, so an unknown id and a
    wrong secret look the same.
    """
    timestamp = headers.get(TIMESTAMP_HEADER)
    nonce = headers.get(NONCE_HEADER)
    signature = headers.get(SIGNATURE_HEADER)
    if not timestamp or not nonce or not signature:
        raise SignatureError(
            "missing-signature", f"{CLIENT_HEADER}, {TIMESTAMP_HEADER}, {NONCE_HEADER} and {SIGNATURE_HEADER} are required"
        )
    # Length cap: int() of thousands of digits raises ValueError, of hundreds overflows the subtraction
    if not timestamp.isascii() or not timestamp.isdigit() or len(timestamp) > MAX_TIMESTAMP_DIGITS:
        raise SignatureError("bad-timestamp", f"{TIMESTAMP_HEADER} must be unix seconds")
    if abs(now - int(timestamp)) > window_seconds:
        raise SignatureError("stale-timestamp", f"{TIMESTAMP_HEADER} is outside the {window_seconds} s window")
    if not NONCE_PATTERN.fullmatch(nonce):
        raise SignatureError("bad-nonce", f"{NONCE_HEADER} must be 16-64 characters of A-Za-z0-9_-")
    matched: int | None = None
    # Constant time; a malformed value is just a wrong signature
    well_formed = SIGNATURE_PATTERN.fullmatch(signature) is not None
    for index, secret in enumerate(secrets):
        expected = sign(secret, client_id, timestamp, nonce, method, target, body)
        if well_formed and hmac.compare_digest(signature.encode(), expected.encode()) and matched is None:
            matched = index
    if matched is None:
        raise SignatureError("bad-signature", "the signature does not match the request")
    return nonce, matched
