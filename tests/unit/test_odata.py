"""ODataExtractor against a real local OData service (tests/mocks/odata_server.py), no urllib mocks."""

import hashlib
import json
import random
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


# --- fingerprint properties, over seeded random records -------------------------------------
TEXTS = ["", "plain", "Zürich", "東京", "naïve", "é", "é", "rocket 🚀", 'quote " and \\', "line\nbreak", " "]
NAMES = ["Name", "Straße", "名前", "Città", "Notes", "Amount", "Flag", "Tags", "Address"]


def _random_value(rng: random.Random, depth: int = 0):
    kinds = ["str", "int", "float", "bool", "null"] + (["list", "dict"] if depth < 2 else [])
    kind = rng.choice(kinds)
    if kind == "str":
        return rng.choice(TEXTS) + rng.choice(["", str(rng.randint(0, 99))])
    if kind == "int":
        return rng.randint(-(10**12), 10**12)
    if kind == "float":
        return round(rng.uniform(-1e6, 1e6), rng.randint(0, 6))
    if kind == "bool":
        return rng.random() < 0.5
    if kind == "null":
        return None
    if kind == "list":
        return [_random_value(rng, depth + 1) for _ in range(rng.randint(0, 3))]
    return {rng.choice(NAMES): _random_value(rng, depth + 1) for _ in range(rng.randint(0, 3))}


def _random_records(seed: int) -> list[dict]:
    rng = random.Random(seed)
    return [
        {"ID": i, **{name: _random_value(rng) for name in rng.sample(NAMES, rng.randint(1, len(NAMES)))}}
        for i in range(rng.randint(1, 8))
    ]


def _changed(value, rng: random.Random):
    """`value` with one leaf changed, so it serialises differently (nested values change deep down)."""
    if isinstance(value, bool):
        return not value
    if isinstance(value, (int, float)):
        return value + 1
    if isinstance(value, str):
        return value + "·"
    if value is None:
        return ""
    if isinstance(value, list):
        if not value:
            return [None]
        i = rng.randrange(len(value))
        return [*value[:i], _changed(value[i], rng), *value[i + 1 :]]
    if not value:
        return {"Name": None}
    key = rng.choice(list(value))
    return {**value, key: _changed(value[key], rng)}


def _fingerprint(rows: list[dict], version: str = "v4") -> str:
    mock = ODataMock(rows, page_size=3, version=version).start()
    try:
        return ODataExtractor(mock.url).fingerprint()
    finally:
        mock.stop()


SEEDS = range(5)


@pytest.mark.parametrize("seed", SEEDS)
def test_fingerprint_ignores_key_order(seed):
    rows = _random_records(seed)
    rng = random.Random(seed)

    def shuffled(value):
        if isinstance(value, dict):
            items = list(value.items())
            rng.shuffle(items)
            return {k: shuffled(v) for k, v in items}
        if isinstance(value, list):
            return [shuffled(v) for v in value]  # list order is data, so it stays
        return value

    assert _fingerprint([shuffled(r) for r in rows]) == _fingerprint(rows)


@pytest.mark.parametrize("seed", SEEDS)
def test_fingerprint_ignores_service_annotations(seed):
    rows = _random_records(seed)
    annotated = [
        {
            "@odata.id": f"Customers({r['ID']})",
            **r,
            "@odata.editLink": f"Customers({r['ID']})",
            "__metadata": {"uri": "x", "etag": str(seed)},
            "Orders": {"__deferred": {"uri": f"Customers({r['ID']})/Orders"}},
        }
        for r in rows
    ]
    plain = _fingerprint(rows)
    assert _fingerprint(annotated) == plain
    assert _fingerprint(rows, version="v2") == plain  # v2 adds __metadata and deferred links of its own


@pytest.mark.parametrize("seed", SEEDS)
def test_fingerprint_changes_when_any_value_changes(seed):
    rows = _random_records(seed)
    rng = random.Random(seed)
    original = _fingerprint(rows)
    seen = {original}
    for i, row in enumerate(rows):
        for key in row:
            changed = [dict(r) for r in rows]
            changed[i][key] = _changed(row[key], rng)
            seen.add(_fingerprint(changed))
    assert len(seen) == 1 + sum(len(r) for r in rows)  # every change gives its own fingerprint


def test_fingerprint_keeps_unicode_as_is_and_matches_the_landed_bytes(tmp_path):
    rows = [{"ID": 1, "Name": "é"}, {"ID": 2, "名前": {"Città": ["Zürich", "東京", "🚀"]}}]
    mock = ODataMock(rows, page_size=1).start()
    try:
        extractor = ODataExtractor(mock.url)
        fingerprint = extractor.fingerprint()
        landed = extractor.land(tmp_path / "batch")
    finally:
        mock.stop()
    body = landed.path.read_bytes()
    assert fingerprint == "sha256:" + hashlib.sha256(body).hexdigest()
    assert "東京" in body.decode("utf-8")  # written as UTF-8, not \u escapes
    composed = [{"ID": 1, "Name": "é"}, rows[1]]  # looks the same, but isn't normalised away
    assert _fingerprint(composed) != fingerprint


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
