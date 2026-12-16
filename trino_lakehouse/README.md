# Trino over Delta tables

Query layer over the Delta tables of the Spark work (#357): a fifth engine next to DuckDB, BigQuery, Databricks and
Snowflake, plus column-level access control. Decisions: D136, D157.

| Piece | File |
|---|---|
| Trino 470 + Hive Metastore (Compose) | `docker-compose.yml`, `etc/catalog/delta.properties` |
| Spark writes Delta, Trino registers it | `lake.py` |
| Access rules (file-based), groups | `etc/rules.json`, `etc/access-control.properties`, `etc/group-provider.properties` |
| Identity provider (token endpoint + JWKS) | `issuer.py`, Compose service `issuer` |
| Authentication (JWT over TLS) | `etc/config.properties`, `auth.py` |
| Stdlib REST client | `client.py` |
| Tests | `test_trino.py` |

```bash
uv run python -m trino_lakehouse.auth                                 # once: issuer key + users + self-signed certificate (gitignored)
docker compose -f trino_lakehouse/docker-compose.yml up -d --wait     # first start ~5 min
uv run python -m trino_lakehouse.lake --csv-dir <folder with the Olist CSVs>
uv run pytest trino_lakehouse
```

## Access rules

| Group (user in the demo) | May read |
|---|---|
| `analysts` (`analyst`) | `orders` without `customer_id`; `customers` of state SP only (row filter), `customer_unique_id` as a SHA-256 hash (mask), without `customer_id` and the location columns; all of `order_payments` |
| `admins` (`admin`) | everything, unmasked and unfiltered; runs `register_table` |
| no group | nothing |

Queries (`system.runtime.queries`, web UI, `/v1/query`): everyone runs them, only `admins` view or kill those of
others; SQL text carries literals (#481).

Identity: every request carries a bearer token (RS256 JWT) over HTTPS. The `issuer` service signs it after a username
and password and publishes the public key as a JWKS; Trino fetches the key from that URL, checks issuer and audience,
and takes the user from `sub`. The groups of that user come from Trino's file group provider (`groups.txt`, written by
`auth.py`; Trino 470 cannot read groups from a token), and the file rules match on the group. A missing, forged, expired or foreign-issuer token gets 401, and an `analyst` token with
`X-Trino-User: admin` is refused ("cannot impersonate"). The key, the passwords and the certificate are made by
`auth.py` per checkout and per CI job, nothing secret is in git.

The tests: 401 without a token, with another key, an expired one, another issuer and another audience; a valid token of a user in no group reads nothing; admins and analysts see different columns; the header cannot override the token;
the hashed id of the analyst equals SHA-256 of the admin's raw id and still counts distinct customers; the analyst's
`customers` count equals the admin's count for SP and is smaller than all; `sum(payment_value)` through Trino = `sum(fct_orders.paid_amount)` from the dbt build (when
`data/olist.duckdb` has the marts) and = the sum read from the CSV; each PII column is denied to `analyst` by name;
`SHOW COLUMNS` hides them; `admin` reads them.

Limits (D136, D157): the issuer is a stand-in for a real provider (two demo users, no refresh); the plain-HTTP port 8080 and
the issuer's port inside the Compose network are not TLS; the certificate is self-signed.
