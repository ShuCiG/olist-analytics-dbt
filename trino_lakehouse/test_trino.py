"""Trino over the Delta tables (#363, #379, #436): metric parity, issuer-signed identities and groups, column denial,
masking, row filter.

Needs the Compose stack and the loaded tables:
    uv run python -m trino_lakehouse.auth
    docker compose -f trino_lakehouse/docker-compose.yml up -d --wait
    (load: see trino_lakehouse/README.md)
    uv run pytest trino_lakehouse

The dbt value comes from the built DuckDB marts (`OLIST_DBT_DUCKDB`, default data/olist.duckdb); the test is skipped
when that file has no `marts.fct_orders`.
"""

import hashlib
import os
import urllib.error
import urllib.parse
import urllib.request
import uuid
from decimal import Decimal
from pathlib import Path

import duckdb
import pytest
from cryptography.hazmat.primitives.asymmetric import rsa

from trino_lakehouse import auth, client

ROOT = Path(__file__).parent.parent
DUCKDB = Path(os.environ.get("OLIST_DBT_DUCKDB", ROOT / "data" / "olist.duckdb"))

PII = {
    "customers": ["customer_id", "customer_zip_code_prefix", "customer_city", "customer_state"],
    "orders": ["customer_id"],
}


@pytest.fixture(scope="module", autouse=True)
def stack() -> None:
    try:
        client.execute("select 1", "admin")
    except OSError:
        pytest.skip("Trino is not running (docker compose -f trino_lakehouse/docker-compose.yml up -d --wait)")


def dbt_paid_amount() -> Decimal:
    if not DUCKDB.exists():
        pytest.skip(f"no dbt DuckDB at {DUCKDB}")
    with duckdb.connect(str(DUCKDB), read_only=True) as con:
        try:
            row = con.sql("select sum(paid_amount) from marts.fct_orders").fetchone()
        except duckdb.CatalogException:
            pytest.skip("marts.fct_orders is not built in the DuckDB file")
    assert row is not None
    return Decimal(row[0])


def test_total_paid_through_trino_equals_dbt() -> None:
    """Revenue-side metric, same raw rows: Trino on Delta vs `sum(fct_orders.paid_amount)` from dbt."""
    rows = client.execute("select sum(payment_value) from delta.olist.order_payments", "analyst")
    assert Decimal(str(rows[0][0])) == dbt_paid_amount()


def test_total_paid_through_trino_equals_the_csv() -> None:
    """The same sum read straight from the dump by DuckDB (runs in CI, where no dbt build exists)."""
    csv_dir = os.environ.get("OLIST_CSV_DIR")
    if not csv_dir:
        pytest.skip("OLIST_CSV_DIR not set")
    path = Path(csv_dir) / "olist_order_payments_dataset.csv"
    total = duckdb.sql(f"select sum(payment_value::decimal(18,2)) from read_csv('{path.as_posix()}')").fetchone()
    assert total is not None
    rows = client.execute("select sum(payment_value) from delta.olist.order_payments", "analyst")
    assert Decimal(str(rows[0][0])) == Decimal(total[0])


def test_payment_type_split_adds_up_through_trino() -> None:
    by_type = client.execute(
        "select payment_type, count(*), sum(payment_value) from delta.olist.order_payments group by 1", "analyst"
    )
    total = client.execute("select count(*), sum(payment_value) from delta.olist.order_payments", "analyst")[0]
    assert sum(r[1] for r in by_type) == total[0]
    assert sum(Decimal(str(r[2])) for r in by_type) == Decimal(str(total[1]))


@pytest.mark.parametrize(("table", "column"), [(t, c) for t, cols in PII.items() for c in cols])
def test_analyst_is_denied_each_pii_column(table: str, column: str) -> None:
    with pytest.raises(client.TrinoError, match="Access Denied"):
        client.execute(f"select {column} from delta.olist.{table} limit 1", "analyst")


@pytest.mark.parametrize("table", list(PII))
def test_analyst_star_hides_pii_columns(table: str) -> None:
    """`select *` and DESCRIBE must not leak the column names' values either."""
    visible = [r[0] for r in client.execute(f"show columns from delta.olist.{table}", "analyst")]
    assert not set(PII[table]) & set(visible)


def test_analyst_still_reads_the_allowed_columns() -> None:
    rows = client.execute("select count(*), count(order_id) from delta.olist.orders", "analyst")
    assert rows[0][0] == rows[0][1] > 0


def test_admin_reads_the_pii_columns() -> None:
    rows = client.execute("select count(distinct customer_unique_id) from delta.olist.customers", "admin")
    assert rows[0][0] > 90_000


def test_request_without_a_token_is_rejected() -> None:
    with pytest.raises(client.TrinoError, match="HTTP 401"):
        client.execute("select 1", "admin", bearer="")


def test_token_signed_with_another_key_is_rejected() -> None:
    """A well-formed token with the right claims, signed by a stranger's RSA key: the JWKS does not verify it."""
    forged = auth.forge("admin", key=rsa.generate_private_key(public_exponent=65537, key_size=2048))
    with pytest.raises(client.TrinoError, match="HTTP 401"):
        client.execute("select 1", "admin", bearer=forged)


def test_expired_token_is_rejected() -> None:
    with pytest.raises(client.TrinoError, match="HTTP 401"):
        client.execute("select 1", "admin", bearer=auth.forge("admin", ttl=-60))


def test_token_of_another_issuer_is_rejected() -> None:
    """Signed with the right key, but claiming to come from somewhere else."""
    with pytest.raises(client.TrinoError, match="HTTP 401"):
        client.execute("select 1", "admin", bearer=auth.forge("admin", issuer="http://elsewhere:8000"))


def test_token_for_another_audience_is_rejected() -> None:
    with pytest.raises(client.TrinoError, match="HTTP 401"):
        client.execute("select 1", "admin", bearer=auth.forge("admin", audience="another-service"))


def test_issuer_refuses_a_wrong_password() -> None:
    form = urllib.parse.urlencode({"username": "admin", "password": "not-the-password"}).encode()
    with pytest.raises(urllib.error.HTTPError) as refused:
        urllib.request.urlopen(urllib.request.Request(f"{auth.ISSUER_URL}/token", data=form), timeout=30)
    assert refused.value.code == 401


def test_a_valid_token_of_a_user_in_no_group_reads_nothing() -> None:
    """Signed by the issuer's key with every claim right, but the user is in no group of Trino's group file."""
    token = auth.forge("stranger")
    with pytest.raises(client.TrinoError, match="Access Denied"):
        client.execute("select count(*) from delta.olist.order_payments", "stranger", bearer=token)


def test_admins_and_analysts_see_different_columns() -> None:
    admin = {r[0] for r in client.execute("show columns from delta.olist.customers", "admin")}
    analyst = {r[0] for r in client.execute("show columns from delta.olist.customers", "analyst")}
    assert set(PII["customers"]) <= admin
    assert not set(PII["customers"]) & analyst
    assert analyst < admin


def test_analyst_token_cannot_claim_to_be_admin_in_the_header() -> None:
    """The old harness trusted X-Trino-User; now the header must match the signed `sub`."""
    with pytest.raises(client.TrinoError, match="cannot impersonate user admin"):
        client.execute("select count(*) from delta.olist.customers", "analyst", claimed_user="admin")


def test_unique_id_is_masked_for_the_analyst_and_raw_for_the_admin() -> None:
    admin_ids = {
        r[0]
        for r in client.execute(
            "select distinct customer_unique_id from delta.olist.customers where customer_state = 'SP'", "admin"
        )
    }
    analyst_ids = {
        r[0] for r in client.execute("select distinct customer_unique_id from delta.olist.customers", "analyst")
    }
    assert not admin_ids & analyst_ids
    assert analyst_ids == {hashlib.sha256(i.encode()).hexdigest() for i in admin_ids}


def test_masked_id_still_counts_distinct_customers() -> None:
    """Hashing keeps the join key and distinct counts usable: the point of masking over denying."""
    sql = "select count(distinct customer_unique_id) from delta.olist.customers"
    masked = client.execute(sql, "analyst")[0][0]
    raw = client.execute(sql + " where customer_state = 'SP'", "admin")[0][0]
    assert masked == raw > 0


def test_row_filter_limits_the_analyst_to_one_state() -> None:
    analyst = client.execute("select count(*) from delta.olist.customers", "analyst")[0][0]
    sp = client.execute("select count(*) from delta.olist.customers where customer_state = 'SP'", "admin")[0][0]
    everyone = client.execute("select count(*) from delta.olist.customers", "admin")[0][0]
    assert analyst == sp
    assert 0 < sp < everyone


def test_analyst_cannot_read_other_users_queries() -> None:
    """`system.runtime.queries` carries the SQL text with its literals (#481): an analyst gets only their own."""
    marker = f"marker-{uuid.uuid4().hex}"
    client.execute(f"select '{marker} of admin'", "admin")
    client.execute(f"select '{marker} of analyst'", "analyst")
    sql = f"select distinct user from system.runtime.queries where query like 'select ''{marker} of %'"
    assert client.execute(sql, "analyst") == [["analyst"]]
    assert sorted(client.execute(sql, "admin")) == [["admin"], ["analyst"]]
