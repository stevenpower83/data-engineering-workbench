"""ODataExtractor against a real local OData service (tests/mocks/odata_server.py), no urllib mocks."""

import json

import pytest

from tests.mocks.odata_server import CUSTOMERS, ODataMock
from workbench.extract import IntegrityError, ODataExtractor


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


def test_rejects_non_http_uris():
    with pytest.raises(ValueError):
        ODataExtractor("ftp://example.test/Customers")
