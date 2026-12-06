"""ingestion/holidays_feed.py: the shape checks and the fallback, on recorded answers (no network)."""

import pytest
import requests

from ingestion import holidays_feed as feed
from observability import logs


def brasilapi(year: int, n: int = 12) -> list[dict]:
    return [{"date": f"{year}-{m:02d}-05", "name": f"Dia {m}", "type": "national", "weekday": "x"} for m in range(1, n + 1)]


def nager(year: int, n: int = 12) -> list[dict]:
    return [
        {"date": f"{year}-{m:02d}-05", "localName": f"Dia {m}", "name": f"Day {m}", "global": m != 12, "counties": None}
        for m in range(1, n + 1)
    ]


class FakeSession:
    """Answers by URL; a value that is an exception is raised."""

    def __init__(self, answers: dict[str, object]) -> None:
        self.answers = answers
        self.asked: list[str] = []

    def get(self, url: str, timeout: tuple[int, int]) -> "FakeSession":
        self.asked.append(url)
        answer = self.answers[url.split("/")[2]]
        if isinstance(answer, Exception):
            raise answer
        self.body = answer
        return self

    def raise_for_status(self) -> None:
        pass

    def json(self) -> object:
        return self.body


def session(brasil: object, naeger: object = None) -> requests.Session:
    return FakeSession({"brasilapi.com.br": brasil, "date.nager.at": naeger if naeger is not None else nager(2018)})  # type: ignore[return-value]


def test_primary_source_rows_are_tagged_and_sorted() -> None:
    rows = feed.fetch_year(2018, session(list(reversed(brasilapi(2018)))))
    assert len(rows) == 12
    assert rows[0] == {
        "holiday_date": "2018-01-05", "holiday_name": "Dia 1", "holiday_type": "national", "holiday_year": "2018", "source": "brasilapi"
    }
    assert [r["holiday_date"] for r in rows] == sorted(r["holiday_date"] for r in rows)


def test_fallback_when_the_primary_is_down(capsys: pytest.CaptureFixture[str]) -> None:
    logs.configure()
    rows = feed.fetch_year(2018, session(requests.ConnectionError("boom")))
    assert {r["source"] for r in rows} == {"nager"}
    assert len(rows) == 11  # the regional (not global) holiday is left out
    assert "feed_fallback_used" in capsys.readouterr().err


@pytest.mark.parametrize(
    "bad",
    [
        {"message": "rate limited"},  # not a list
        brasilapi(2018, 3),  # cut-off answer
        brasilapi(2019),  # wrong year
        [{"date": "2018-02-30", "name": "x", "type": "national"}] * 1 + brasilapi(2018)[:9],  # impossible date
        [{"name": "no date"}],  # missing key
        [{"date": "2018-01-01", "name": " ", "type": "national"}, *brasilapi(2018)[1:]],  # no name
    ],
)
def test_bad_answer_from_both_sources_raises(bad: object) -> None:
    with pytest.raises(feed.HolidaysError, match="no holidays for 2018: brasilapi: .*; nager: "):
        feed.fetch_year(2018, session(bad, requests.Timeout("slow")))


def test_bad_primary_answer_falls_back() -> None:
    rows = feed.fetch_year(2018, session({"message": "oops"}))
    assert {r["source"] for r in rows} == {"nager"}


def test_two_holidays_on_one_day_are_joined() -> None:
    body = [*brasilapi(2018), {"date": "2018-01-05", "name": "Outro", "type": "national"}]
    rows = feed.fetch_year(2018, session(body))
    assert len(rows) == 12
    assert rows[0]["holiday_name"] == "Dia 1 / Outro"


def test_fetch_years_is_all_or_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[int] = []

    def fake(year: int, _session: object) -> list[dict[str, str]]:
        calls.append(year)
        if year == 2019:
            raise feed.HolidaysError("no holidays for 2019")
        return [{"holiday_year": str(year)}]

    monkeypatch.setattr(feed, "fetch_year", fake)
    monkeypatch.setattr(feed, "make_session", lambda: object())
    with pytest.raises(feed.HolidaysError):
        feed.fetch_years([2018, 2019, 2020])
    assert calls == [2018, 2019]


def test_session_retries_server_errors_with_backoff() -> None:
    adapter = feed.make_session().get_adapter("https://brasilapi.com.br")
    retry = adapter.max_retries  # type: ignore[attr-defined]
    assert retry.total == 4
    assert 503 in retry.status_forcelist and 429 in retry.status_forcelist


def test_retry_after_is_capped_and_logged(capsys: pytest.CaptureFixture[str]) -> None:
    logs.configure()
    from urllib3.response import HTTPResponse

    retry = feed.CappedRetry(total=4, respect_retry_after_header=True)
    answer = HTTPResponse(status=429, headers={"Retry-After": "3600"})
    assert retry.get_retry_after(answer) == feed.MAX_RETRY_WAIT
    assert feed.CappedRetry(total=4).get_retry_after(HTTPResponse(status=429, headers={"Retry-After": "7"})) == 7
    assert "feed_retry_after_capped" in capsys.readouterr().err


def test_backoff_is_capped() -> None:
    retry = feed.CappedRetry(total=4, backoff_factor=1000, backoff_max=feed.MAX_RETRY_WAIT)
    retry = retry.increment(method="GET", url="/x") .increment(method="GET", url="/x")
    assert retry.get_backoff_time() == feed.MAX_RETRY_WAIT


def test_session_stops_asking_after_its_budget() -> None:
    session = feed.make_session(budget=-1.0)
    with pytest.raises(feed.FeedBudgetExceeded, match="time budget of -1 s"):
        session.get("https://brasilapi.com.br/api/feriados/v1/2018")


def test_budget_error_reaches_the_feed_error_with_the_feed_named() -> None:
    session = feed.make_session(budget=-1.0)
    with pytest.raises(feed.HolidaysError, match="brasilapi: FeedBudgetExceeded.*nager: FeedBudgetExceeded"):
        feed.fetch_year(2018, session)


def test_retry_sleeps_at_most_the_cap(monkeypatch: pytest.MonkeyPatch) -> None:
    from urllib3.response import HTTPResponse

    slept: list[float] = []
    monkeypatch.setattr("urllib3.util.retry.time.sleep", slept.append)
    retry = feed.CappedRetry(total=4, respect_retry_after_header=True, backoff_factor=1)
    retry.sleep(HTTPResponse(status=429, headers={"Retry-After": "3600"}))
    assert slept == [feed.MAX_RETRY_WAIT]
