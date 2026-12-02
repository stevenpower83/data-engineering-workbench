import base64
import hashlib
import json
from datetime import date

import pytest

from workbench.identity import FingerprintError, batch_id, fingerprint_from_headers
from workbench.landing import LandingZone, Manifest


def test_content_md5_is_preferred():
    md5 = base64.b64encode(hashlib.md5(b"abc").digest()).decode()
    fp = fingerprint_from_headers({"Content-MD5": md5, "ETag": '"x"', "Content-Length": "3"})
    assert fp == "md5:" + hashlib.md5(b"abc").hexdigest()


def test_etag_and_length_fallback():
    assert fingerprint_from_headers({"etag": '"0x8D"', "content-length": "10"}) == "etag:0x8D:bytes:10"


def test_unidentifiable_source_is_an_error():
    with pytest.raises(FingerprintError):
        fingerprint_from_headers({"Content-Length": "10"})


def test_batch_id_is_stable_and_content_sensitive():
    a = batch_id("orders", "https://x/o.parquet", "md5:aa")
    assert a == batch_id("orders", "https://x/o.parquet", "md5:aa")
    assert a != batch_id("orders", "https://x/o.parquet", "md5:bb")
    assert len(a) == 16


def test_landing_layout_and_manifest(tmp_path):
    zone = LandingZone(local_root=tmp_path)
    folder = zone.batch_folder("shop", "orders", "abc123", date(2026, 12, 2))
    assert folder == "Files/landing/shop/orders/ingest_date=2026-12-02/batch_id=abc123"
    manifest = Manifest(
        feed="orders",
        system="shop",
        batch_id="abc123",
        source_uri="https://x",
        source_fingerprint="md5:aa",
        file_name="o.parquet",
        bytes=3,
        md5="aa",
        landed_at="2026-12-02T00:00:00+00:00",
        pipeline_run_id="run-1",
    )
    relative = zone.write_manifest(folder, manifest)
    written = json.loads(zone.local_path(relative).read_text())
    assert written["batch_id"] == "abc123" and written["pipeline_run_id"] == "run-1"
