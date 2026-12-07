"""Credentials for the Trino stack (#379, #436): an RSA key and user passwords per checkout, tokens from the issuer.

    uv run python -m trino_lakehouse.auth      # creates etc/secrets/ (gitignored) once; run before `compose up`

The identity provider is `issuer.py` (a Compose service). Trino verifies bearer tokens against its public key
(a JWKS URL, no secret on Trino's side) and takes the user from `sub`; the groups of that user come from `groups.txt`
(made here from `GROUPS`), so the file rules key on groups (D136, D157). Trino enforces authentication only on HTTPS, so the same command
makes a self-signed certificate for 127.0.0.1 that the client trusts. Nothing here is in git: a fresh set is
generated on each machine and in each CI job.
"""

import json
import os
import secrets
import ssl
import subprocess
import time
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any

from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding, rsa

from trino_lakehouse.issuer import b64url

SECRETS = Path(__file__).parent / "etc" / "secrets"
ISSUER_FILE = SECRETS / "issuer.json"  # RSA key, issuer/audience, users with passwords and groups (read by issuer.py)
ENV_FILE = SECRETS / "trino.env"
CERT_FILE = SECRETS / "trino.crt"
KEYSTORE_FILE = SECRETS / "trino.pem"  # certificate + private key, the PEM keystore Trino reads

# `iss` and the JWKS host as Trino sees them (the Compose network); the client reaches the issuer on the published port
ISSUER = "http://issuer:8000"
AUDIENCE = "trino"
ISSUER_URL = os.environ.get("TRINO_ISSUER_URL", "http://127.0.0.1:8091")
GROUP_FILE = SECRETS / "groups.txt"
GROUPS = {"analyst": "analysts", "admin": "admins"}  # user -> group (the group file of Trino)


def init() -> None:
    """Create the issuer's RSA key and the users' passwords, the nodes' shared secret and the certificate, if missing."""
    SECRETS.mkdir(parents=True, exist_ok=True)
    if not ISSUER_FILE.exists():
        key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        numbers = key.private_numbers()
        config = {
            "issuer": ISSUER,
            "audience": AUDIENCE,
            "kid": secrets.token_hex(8),
            "n": numbers.public_numbers.n,
            "e": numbers.public_numbers.e,
            "d": numbers.d,
            "pem": key.private_bytes(
                serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()
            ).decode(),
            "users": {name: {"password": secrets.token_urlsafe(24)} for name in GROUPS},
        }
        ISSUER_FILE.write_text(json.dumps(config), encoding="utf-8", newline="\n")
    groups = "".join(f"{group}:{user}\n" for user, group in GROUPS.items())
    GROUP_FILE.write_text(groups, encoding="utf-8", newline="\n")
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


def _config() -> dict[str, Any]:
    return json.loads(ISSUER_FILE.read_text(encoding="utf-8"))


def token(user: str) -> str:
    """A token for `user` from the issuer (the way a real client gets one): username + password, signed by the provider."""
    form = urllib.parse.urlencode({"username": user, "password": _config()["users"][user]["password"]}).encode()
    with urllib.request.urlopen(urllib.request.Request(f"{ISSUER_URL}/token", data=form), timeout=30) as response:
        return json.load(response)["access_token"]


def forge(
    user: str,
    *,
    key: rsa.RSAPrivateKey | None = None,
    ttl: int = 600,
    issuer: str = ISSUER,
    audience: str = AUDIENCE,
) -> str:
    """A token signed here, not by the issuer, for the tests of what Trino must refuse.

    With no `key` it uses the issuer's own private key (so only the claim under test is wrong, not the signature);
    pass another key for a token signed by a stranger.
    """
    config = _config()
    if key is None:
        loaded = serialization.load_pem_private_key(config["pem"].encode(), password=None)
        assert isinstance(loaded, rsa.RSAPrivateKey)
        key = loaded
    now = int(time.time())
    claims = {"iss": issuer, "aud": audience, "sub": user,
              "iat": now, "exp": now + ttl}  # fmt: skip
    head = b64url(json.dumps({"alg": "RS256", "typ": "JWT", "kid": config["kid"]}).encode())
    signing_input = f"{head}.{b64url(json.dumps(claims).encode())}"
    signature = key.sign(signing_input.encode(), padding.PKCS1v15(), hashes.SHA256())
    return f"{signing_input}.{b64url(signature)}"


if __name__ == "__main__":
    init()
    print(f"credentials in {SECRETS}")
