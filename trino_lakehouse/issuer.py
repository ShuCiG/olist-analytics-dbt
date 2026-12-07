"""Minimal token issuer for the Trino stack (#436): the identity provider that replaces the shared HMAC key.

Runs inside the Compose network (`python:3.12-slim`, standard library only, no build step):

    python issuer.py /secrets/issuer.json

It does what an OIDC provider does for a machine client and nothing else:

- `GET /.well-known/openid-configuration` and `GET /jwks.json`: the public key, so Trino verifies tokens without
  ever holding a secret (the JWKS URL replaces `jwt.key`).
- `POST /token` (`username`, `password` as a form): a signed RS256 JWT with `iss`, `aud`, `sub`, `exp`.

The private key never leaves `issuer.json` (made per checkout and per CI job by `auth.py`, gitignored). The RSA
signature is `pow(padded_digest, d, n)`, which is all RS256 is; `tests/test_trino_issuer.py` checks it against the
`cryptography` library. A stand-in for a real provider (Keycloak, Entra ID, Okta): swapping one in changes the
`jwt.key-file` URL, the issuer and the audience in `etc/config.properties`.
"""

import base64
import hashlib
import hmac
import json
import sys
import time
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs

# DER prefix of the DigestInfo for SHA-256 (RFC 8017, section 9.2)
SHA256_DIGEST_INFO = bytes.fromhex("3031300d060960864801650304020105000420")
TOKEN_TTL = 600


def b64url(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


def b64url_int(value: int) -> str:
    return b64url(value.to_bytes((value.bit_length() + 7) // 8, "big"))


def sign_rs256(signing_input: bytes, n: int, d: int) -> bytes:
    """RSASSA-PKCS1-v1_5 with SHA-256: pad the digest to the key size, then raise it to the private exponent."""
    size = (n.bit_length() + 7) // 8
    digest_info = SHA256_DIGEST_INFO + hashlib.sha256(signing_input).digest()
    padded = b"\x00\x01" + b"\xff" * (size - len(digest_info) - 3) + b"\x00" + digest_info
    return pow(int.from_bytes(padded, "big"), d, n).to_bytes(size, "big")


@dataclass(frozen=True)
class Config:
    issuer: str
    audience: str
    kid: str
    n: int
    e: int
    d: int
    users: dict[str, dict[str, Any]]  # name -> {"password": str}

    @staticmethod
    def load(path: Path) -> "Config":
        raw = json.loads(path.read_text(encoding="utf-8"))
        return Config(raw["issuer"], raw["audience"], raw["kid"], raw["n"], raw["e"], raw["d"], raw["users"])

    def jwks(self) -> dict[str, Any]:
        key = {
            "kty": "RSA",
            "use": "sig",
            "alg": "RS256",
            "kid": self.kid,
            "n": b64url_int(self.n),
            "e": b64url_int(self.e),
        }
        return {"keys": [key]}

    def mint(self, user: str, *, now: int | None = None) -> str:
        issued = int(time.time()) if now is None else now
        head = b64url(json.dumps({"alg": "RS256", "typ": "JWT", "kid": self.kid}).encode())
        claims = {
            "iss": self.issuer,
            "aud": self.audience,
            "sub": user,
            "iat": issued,
            "exp": issued + TOKEN_TTL,
        }
        body = b64url(json.dumps(claims).encode())
        signature = sign_rs256(f"{head}.{body}".encode(), self.n, self.d)
        return f"{head}.{body}.{b64url(signature)}"

    def authenticate(self, user: str, password: str) -> bool:
        record = self.users.get(user)
        # compare even for an unknown user, so the time does not tell which names exist
        expected = record["password"] if record else "\0" * 32
        return hmac.compare_digest(password.encode(), expected.encode()) and record is not None


def make_handler(config: Config) -> type[BaseHTTPRequestHandler]:
    class Handler(BaseHTTPRequestHandler):
        def _send(self, status: int, payload: dict[str, Any]) -> None:
            body = json.dumps(payload).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self) -> None:
            if self.path == "/jwks.json":
                self._send(200, config.jwks())
            elif self.path == "/.well-known/openid-configuration":
                self._send(
                    200,
                    {
                        "issuer": config.issuer,
                        "jwks_uri": f"{config.issuer}/jwks.json",
                        "token_endpoint": f"{config.issuer}/token",
                        "id_token_signing_alg_values_supported": ["RS256"],
                    },
                )
            else:
                self._send(404, {"error": "not_found"})

        def do_POST(self) -> None:
            if self.path != "/token":
                self._send(404, {"error": "not_found"})
                return
            length = int(self.headers.get("Content-Length", "0"))
            form = parse_qs(self.rfile.read(min(length, 4096)).decode())
            user = form.get("username", [""])[0]
            password = form.get("password", [""])[0]
            if not config.authenticate(user, password):
                self._send(401, {"error": "invalid_client"})
                return
            self._send(200, {"access_token": config.mint(user), "token_type": "Bearer", "expires_in": TOKEN_TTL})

        def log_message(self, format: str, *args: Any) -> None:
            sys.stderr.write(f"issuer: {format % args}\n")
            sys.stderr.flush()

    return Handler


if __name__ == "__main__":
    loaded = Config.load(Path(sys.argv[1]))
    ThreadingHTTPServer(("0.0.0.0", 8000), make_handler(loaded)).serve_forever()
