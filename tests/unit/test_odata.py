"""ODataExtractor against a real local OData service (tests/mocks/odata_server.py), no urllib mocks."""

import json
import urllib.error

import pytest

from tests.mocks.odata_server import CUSTOMERS, ODataMock
from workbench.extract import IntegrityError, ODataExtractor, retry


@pytest.fixture(autouse=True)
def waits(monkeypatch):
    """Retry waits are recorded instead of slept."""
    recorded: list[float] = []
    monkeypatch.setattr(retry, "_sleep", recorded.append)
    return recorded


@pytest.fixture(params=["v4", "v2"])
def service(request):
    mock = ODataMock([dict(r) for r in CUSTOMERS], page_size=20, version=request.param).start()
    yield mock
    mock.stop()


def test_reads_every_page_and_drops_service_annotations(service):
    records = ODataExtractor(service.url).records()
    assert len(records) == 45  # 3 pages of 20, 20, 5
    assert records[0] == {"CustomerID": "C001", "CompanyName": "Company 1", "Country": "Australia"}
    assert sum("$skiptoken" in path for path in service.requests) == 2


def test_lands_json_lines_and_checks_the_service_count(service, tmp_path):
    landed = ODataExtractor(service.url).land(tmp_path / "batch")
    assert landed.file_name == "Customers.jsonl"
    lines = landed.path.read_text(encoding="utf-8").splitlines()
    assert len(lines) == 45 and json.loads(lines[44])["CustomerID"] == "C045"


def test_count_mismatch_fails_landing_and_writes_nothing(service, tmp_path):
    service.count_override = 46
    with pytest.raises(IntegrityError, match="counts 46"):
        ODataExtractor(service.url).land(tmp_path / "batch")
    assert not (tmp_path / "batch").exists()


def test_fingerprint_is_stable_for_the_same_data_and_changes_with_it(service):
    first = ODataExtractor(service.url).fingerprint()
    assert first.startswith("sha256:")
    assert ODataExtractor(service.url).fingerprint() == first
    service.rows[10]["Country"] = "France"
    assert ODataExtractor(service.url).fingerprint() != first


def test_one_extractor_reads_the_source_once(service, tmp_path):
    extractor = ODataExtractor(service.url)
    extractor.fingerprint()
    extractor.land(tmp_path / "batch")
    data_requests = [p for p in service.requests if "$count" not in p]
    assert len(data_requests) == 3


def test_a_feed_uri_with_select_and_filter_lands_with_the_count_verified(service, tmp_path):
    uri = service.url + "?$select=CustomerID,Country&$filter=CustomerID%20ge%20'C031'&sap-client=100"
    landed = ODataExtractor(uri).land(tmp_path / "batch")
    lines = landed.path.read_text(encoding="utf-8").splitlines()
    assert len(lines) == 15 and json.loads(lines[0]) == {"CustomerID": "C031", "Country": "Australia"}
    (count_request,) = [p for p in service.requests if "/$count" in p]
    assert "$filter" in count_request and "sap-client=100" in count_request and "$select" not in count_request


def test_a_filtered_feed_uri_still_fails_on_a_count_mismatch(service, tmp_path):
    service.count_override = 14
    uri = service.url + "?$select=CustomerID&$filter=CustomerID%20ge%20'C031'&$orderby=CustomerID%20asc"
    with pytest.raises(IntegrityError, match="counts 14"):
        ODataExtractor(uri).land(tmp_path / "batch")


def test_a_dropped_connection_is_retried_and_the_landing_succeeds(service, tmp_path, waits):
    service.fail_once("drop")
    landed = ODataExtractor(service.url).land(tmp_path / "batch")
    assert len(landed.path.read_text(encoding="utf-8").splitlines()) == 45
    assert waits == [1.0]


def test_retry_after_is_honoured(service, waits):
    service.fail_once(429, retry_after="7")
    assert len(ODataExtractor(service.url).records()) == 45
    assert waits == [7.0]


def test_a_failure_that_persists_fails_after_three_retries(service, waits):
    for _ in range(4):
        service.fail_once(503)
    with pytest.raises(urllib.error.HTTPError, match="503"):
        ODataExtractor(service.url).records()
    assert waits == [1.0, 2.0, 4.0]


def test_rejects_non_http_uris():
    with pytest.raises(ValueError):
        ODataExtractor("ftp://example.test/Customers")


ORDERS_V4 = [{"OrderID": i, "ModifiedAt": f"2026-12-0{1 + i % 5}T00:00:00Z", "Total": i * 10} for i in range(1, 31)]


@pytest.fixture
def orders():
    mock = ODataMock([dict(r) for r in ORDERS_V4], entity_set="Orders", page_size=7).start()
    yield mock
    mock.stop()


def test_high_water_mark_is_captured_with_one_small_request(orders):
    extractor = ODataExtractor(orders.url)
    assert extractor.high_water_mark("OrderID", "integer") == "30"
    assert extractor.high_water_mark("ModifiedAt", "timestamp") == "2026-12-05T00:00:00Z"
    assert all("$top=1" in p for p in orders.requests)


def test_a_windowed_read_pages_and_counts_inside_the_window(orders, tmp_path):
    from workbench.extract.window import Window

    windowed = ODataExtractor(orders.url).windowed(Window("OrderID", "integer", "11", "25"))
    assert [r["OrderID"] for r in windowed.records()] == list(range(11, 26))  # 15 rows over 3 pages
    windowed.land(tmp_path / "b")  # the $count check uses the same $filter, so it agrees
    assert any("$count" in p and "$filter" in p for p in orders.requests)


def test_a_window_is_combined_with_a_filter_already_in_the_feed_uri(orders):
    from workbench.extract.window import Window

    extractor = ODataExtractor(orders.url + "?$filter=Total ge 200").windowed(
        Window("OrderID", "integer", None, "25", upper_inclusive=False)
    )
    assert [r["OrderID"] for r in extractor.records()] == list(range(20, 25))


def test_v2_services_get_v2_literals():
    from workbench.extract.window import Window

    rows = [{"ID": i, "Changed": f"/Date({1765238400000 + i * 3600_000})/"} for i in range(10)]
    mock = ODataMock(rows, entity_set="Items", version="v2").start()
    try:
        extractor = ODataExtractor(mock.url)
        top = extractor.high_water_mark("Changed", "timestamp")
        assert top == "2025-12-09T09:00:00Z"
        windowed = extractor.windowed(Window("Changed", "timestamp", "2025-12-09T07:00:00Z", top))
        assert [r["ID"] for r in windowed.records()] == [7, 8, 9]
        assert "datetime'2025-12-09T07:00:00'" in windowed.uri.replace("%27", "'")
    finally:
        mock.stop()
