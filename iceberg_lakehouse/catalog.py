"""Set up Apache Polaris for the spike: the catalog, one principal per engine and its grants (stdlib only).

Spark and Trino manage the whole catalog. ClickHouse may only read the `sales` namespace, so the spike can check
that the catalog, not the engine, keeps it away from `restricted`.
"""

import json
import urllib.parse
import urllib.request
from typing import Any

BASE = "http://127.0.0.1:8181/api"
CATALOG = "lake"
READ_PRIVILEGES = ("NAMESPACE_READ_PROPERTIES", "TABLE_LIST", "TABLE_READ_PROPERTIES", "TABLE_READ_DATA")


def _call(method: str, url: str, token: str | None, body: dict[str, Any] | None = None) -> dict[str, Any]:
    headers = {"Accept": "application/json", "Polaris-Realm": "POLARIS"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    data = None
    if body is not None:
        headers["Content-Type"] = "application/json"
        data = json.dumps(body).encode()
    request = urllib.request.Request(url, data=data, headers=headers, method=method)
    with urllib.request.urlopen(request, timeout=60) as response:
        text = response.read()
    return json.loads(text) if text else {}


def token(client_id: str, client_secret: str) -> str:
    form = urllib.parse.urlencode(
        {
            "grant_type": "client_credentials",
            "client_id": client_id,
            "client_secret": client_secret,
            "scope": "PRINCIPAL_ROLE:ALL",
        }
    ).encode()
    request = urllib.request.Request(f"{BASE}/catalog/v1/oauth/tokens", data=form, method="POST")
    with urllib.request.urlopen(request, timeout=60) as response:
        return json.load(response)["access_token"]


def _principal(root: str, engine: str) -> tuple[str, str]:
    """Create the principal of `engine` with a principal role and a catalog role of the same name."""
    management = f"{BASE}/management/v1"
    created = _call("POST", f"{management}/principals", root, {"principal": {"name": engine}})
    _call("POST", f"{management}/principal-roles", root, {"principalRole": {"name": f"{engine}_role"}})
    _call("POST", f"{management}/catalogs/{CATALOG}/catalog-roles", root, {"catalogRole": {"name": f"{engine}_cat"}})
    _call(
        "PUT", f"{management}/principals/{engine}/principal-roles", root, {"principalRole": {"name": f"{engine}_role"}}
    )
    _call(
        "PUT",
        f"{management}/principal-roles/{engine}_role/catalog-roles/{CATALOG}",
        root,
        {"catalogRole": {"name": f"{engine}_cat"}},
    )
    credentials = created["credentials"]
    return credentials["clientId"], credentials["clientSecret"]


def _grant(root: str, engine: str, grant: dict[str, Any]) -> None:
    url = f"{BASE}/management/v1/catalogs/{CATALOG}/catalog-roles/{engine}_cat/grants"
    _call("PUT", url, root, {"grant": grant})


def create() -> dict[str, str]:
    """Create everything once; returns `engine -> "client_id:client_secret"`."""
    root = token("root", "s3cr3t")
    _call(
        "POST",
        f"{BASE}/management/v1/catalogs",
        root,
        {
            "catalog": {
                "name": CATALOG,
                "type": "INTERNAL",
                "properties": {"default-base-location": "s3://lake"},
                "storageConfigInfo": {
                    "storageType": "S3",
                    "allowedLocations": ["s3://lake"],
                    "endpoint": "http://rustfs:9000",
                    "endpointInternal": "http://rustfs:9000",
                    "pathStyleAccess": True,
                    "region": "us-west-2",
                },
            }
        },
    )
    for namespace in ("sales", "restricted"):
        _call("POST", f"{BASE}/catalog/v1/{CATALOG}/namespaces", root, {"namespace": [namespace]})
    credentials = {}
    for engine in ("spark", "trino", "clickhouse"):
        credentials[engine] = ":".join(_principal(root, engine))
    for engine in ("spark", "trino"):
        _grant(root, engine, {"type": "catalog", "privilege": "CATALOG_MANAGE_CONTENT"})
    _grant(root, "clickhouse", {"type": "catalog", "privilege": "NAMESPACE_LIST"})
    for privilege in READ_PRIVILEGES:
        _grant(root, "clickhouse", {"type": "namespace", "namespace": ["sales"], "privilege": privilege})
    return credentials


def vended_credentials(credential: str, namespace: str, table: str) -> dict[str, str]:
    """The temporary storage keys the catalog hands the principal `credential` when it loads one table."""
    bearer = token(*credential.split(":", 1))
    request = urllib.request.Request(
        f"{BASE}/catalog/v1/{CATALOG}/namespaces/{namespace}/tables/{table}",
        headers={"Authorization": f"Bearer {bearer}", "X-Iceberg-Access-Delegation": "vended-credentials"},
    )
    with urllib.request.urlopen(request, timeout=60) as response:
        config = json.load(response)["config"]
    return {
        "AWS_ACCESS_KEY_ID": config["s3.access-key-id"],
        "AWS_SECRET_ACCESS_KEY": config["s3.secret-access-key"],
        "AWS_SESSION_TOKEN": config["s3.session-token"],
    }
