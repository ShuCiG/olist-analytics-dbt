"""Credentials for the Trino stack (#379): a random HMAC key per checkout, JWTs minted from it.

    uv run python -m trino_lakehouse.auth      # creates etc/secrets/ (gitignored) once; run before `compose up`

Trino verifies the bearer token with `etc/secrets/jwt.key` and takes the user from the `sub` claim, so the
user is a signed identity, not the `X-Trino-User` header the file rules used to trust (D136). Trino enforces
authentication only on HTTPS, so the same command makes a self-signed certificate for 127.0.0.1 that the client
trusts. Nothing here is in git: a fresh set is generated on each machine and in each CI job.
"""

import base64
import hashlib
import hmac
import json
import secrets
import ssl
import subprocess
import time
from pathlib import Path

SECRETS = Path(__file__).parent / "etc" / "secrets"
KEY_FILE = SECRETS / "jwt.key"
ENV_FILE = SECRETS / "trino.env"
CERT_FILE = SECRETS / "trino.crt"
KEYSTORE_FILE = SECRETS / "trino.pem"  # certificate + private key, the PEM keystore Trino reads


def init() -> None:
    """Create the HMAC key (base64 in the file, as Trino reads it) and the shared secret of the nodes, if missing."""
    SECRETS.mkdir(parents=True, exist_ok=True)
    if not KEY_FILE.exists():
        KEY_FILE.write_text(base64.b64encode(secrets.token_bytes(32)).decode(), encoding="utf-8", newline="\n")
    if not ENV_FILE.exists():
        ENV_FILE.write_text(f"TRINO_SHARED_SECRET={secrets.token_hex(32)}\n", encoding="utf-8", newline="\n")
    if not KEYSTORE_FILE.exists():
        _make_certificate()


def _make_certificate() -> None:
    key = SECRETS / "trino.key"
    subprocess.run(
        ["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "30", "-subj", "/CN=localhost",
         "-addext", "subjectAltName=DNS:localhost,IP:127.0.0.1", "-keyout", str(key), "-out", str(CERT_FILE)],
        check=True, capture_output=True,
    )  # fmt: skip
    KEYSTORE_FILE.write_bytes(CERT_FILE.read_bytes() + key.read_bytes())
    key.unlink()


def ssl_context() -> ssl.SSLContext:
    """Trusts only the stack's own certificate."""
    return ssl.create_default_context(cafile=str(CERT_FILE))


def _b64(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


def token(user: str, *, ttl: int = 600, key: bytes | None = None) -> str:
    """HS256 JWT for `user`; `key` overrides the checkout's key (tests use it for a token signed by someone else)."""
    secret = key if key is not None else base64.b64decode(KEY_FILE.read_text(encoding="utf-8"))
    head = _b64(json.dumps({"alg": "HS256", "typ": "JWT"}).encode())
    body = _b64(json.dumps({"sub": user, "exp": int(time.time()) + ttl}).encode())
    signature = hmac.new(secret, f"{head}.{body}".encode(), hashlib.sha256).digest()
    return f"{head}.{body}.{_b64(signature)}"


if __name__ == "__main__":
    init()
    print(f"credentials in {SECRETS}")
