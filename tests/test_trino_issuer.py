"""Token issuer of the Trino stack (#436): the standard-library RS256 signature, the JWKS and the password check.

No Docker: `trino_lakehouse/issuer.py` is the code the Compose service runs, so these tests are what stands
between a wrong signature and a Trino that refuses every token (or accepts a forged one).
"""

import base64
import json
from collections.abc import Iterator
from http.server import ThreadingHTTPServer
from threading import Thread
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

import pytest
from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.asymmetric import padding, rsa

from trino_lakehouse import issuer


@pytest.fixture(scope="module")
def key() -> rsa.RSAPrivateKey:
    return rsa.generate_private_key(public_exponent=65537, key_size=2048)


@pytest.fixture(scope="module")
def config(key: rsa.RSAPrivateKey) -> issuer.Config:
    numbers = key.private_numbers()
    return issuer.Config(
        issuer="http://issuer:8000",
        audience="trino",
        kid="k1",
        n=numbers.public_numbers.n,
        e=numbers.public_numbers.e,
        d=numbers.d,
        users={
            "analyst": {"password": "pw-a", "groups": ["analysts"]},
            "admin": {"password": "pw-b", "groups": ["admins"]},
        },
    )


def _unb64(part: str) -> bytes:
    return base64.urlsafe_b64decode(part + "=" * (-len(part) % 4))


def test_signature_verifies_with_the_cryptography_library(config: issuer.Config, key: rsa.RSAPrivateKey) -> None:
    head, body, signature = config.mint("analyst", now=1_000).split(".")
    key.public_key().verify(_unb64(signature), f"{head}.{body}".encode(), padding.PKCS1v15(), hashes.SHA256())


def test_a_changed_claim_breaks_the_signature(config: issuer.Config, key: rsa.RSAPrivateKey) -> None:
    head, body, signature = config.mint("analyst", now=1_000).split(".")
    claims = json.loads(_unb64(body))
    claims["sub"] = "admin"
    tampered = issuer.b64url(json.dumps(claims).encode())
    with pytest.raises(InvalidSignature):
        key.public_key().verify(_unb64(signature), f"{head}.{tampered}".encode(), padding.PKCS1v15(), hashes.SHA256())


def test_claims_carry_issuer_audience_subject_and_expiry(config: issuer.Config) -> None:
    head, body, _ = config.mint("admin", now=1_000).split(".")
    assert json.loads(_unb64(head)) == {"alg": "RS256", "typ": "JWT", "kid": "k1"}
    assert json.loads(_unb64(body)) == {
        "iss": "http://issuer:8000",
        "aud": "trino",
        "sub": "admin",
        "iat": 1_000,
        "exp": 1_000 + issuer.TOKEN_TTL,
    }


def test_jwks_publishes_the_public_key_and_nothing_private(config: issuer.Config, key: rsa.RSAPrivateKey) -> None:
    (jwk,) = config.jwks()["keys"]
    assert set(jwk) == {"kty", "use", "alg", "kid", "n", "e"}
    public = key.public_key().public_numbers()
    assert int.from_bytes(_unb64(jwk["n"]), "big") == public.n
    assert int.from_bytes(_unb64(jwk["e"]), "big") == public.e


def test_wrong_and_unknown_credentials_are_refused(config: issuer.Config) -> None:
    assert config.authenticate("analyst", "pw-a")
    assert not config.authenticate("analyst", "pw-b")
    assert not config.authenticate("nobody", "")
    assert not config.authenticate("nobody", "\0" * 32)


@pytest.fixture
def server(config: issuer.Config) -> Iterator[str]:
    httpd = ThreadingHTTPServer(("127.0.0.1", 0), issuer.make_handler(config))
    Thread(target=httpd.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{httpd.server_address[1]}"
    httpd.shutdown()


def test_token_endpoint_over_http(server: str) -> None:
    form = urlencode({"username": "analyst", "password": "pw-a"}).encode()
    with urlopen(Request(f"{server}/token", data=form), timeout=10) as response:
        answer = json.load(response)
    assert answer["token_type"] == "Bearer"
    assert json.loads(_unb64(answer["access_token"].split(".")[1]))["sub"] == "analyst"


def test_token_endpoint_answers_401_to_a_wrong_password(server: str) -> None:
    form = urlencode({"username": "analyst", "password": "nope"}).encode()
    with pytest.raises(HTTPError) as refused:
        urlopen(Request(f"{server}/token", data=form), timeout=10)
    assert refused.value.code == 401


def test_jwks_and_discovery_endpoints(server: str) -> None:
    with urlopen(f"{server}/jwks.json", timeout=10) as response:
        assert json.load(response)["keys"][0]["kid"] == "k1"
    with urlopen(f"{server}/.well-known/openid-configuration", timeout=10) as response:
        assert json.load(response)["jwks_uri"] == "http://issuer:8000/jwks.json"
