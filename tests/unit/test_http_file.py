"""HttpFileExtractor against a real local HTTP server (no mocks of urllib)."""

import base64
import hashlib
import threading
import urllib.error
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from workbench.extract import HttpFileExtractor, IntegrityError, retry

PAYLOAD = b"PAR1" + b"x" * 5000


def _server(md5_header: str, failures: list | None = None):
    """Serves PAYLOAD; each entry in `failures` fails one request first (a status code, or "drop")."""
    failures = failures if failures is not None else []

    class Handler(BaseHTTPRequestHandler):
        def _failed(self) -> bool:
            if not failures:
                return False
            failure = failures.pop(0)
            if failure == "drop":
                self.close_connection = True
            else:
                self.send_response(failure)
                self.send_header("Content-Length", "0")
                self.end_headers()
            return True

        def _headers(self):
            self.send_response(200)
            self.send_header("Content-Length", str(len(PAYLOAD)))
            self.send_header("Content-MD5", md5_header)
            self.end_headers()

        def do_HEAD(self):
            if not self._failed():
                self._headers()

        def do_GET(self):
            if not self._failed():
                self._headers()
                self.wfile.write(PAYLOAD)

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


GOOD_MD5 = base64.b64encode(hashlib.md5(PAYLOAD).digest()).decode()


@pytest.fixture(autouse=True)
def waits(monkeypatch):
    """Retry waits are recorded instead of slept."""
    recorded: list[float] = []
    monkeypatch.setattr(retry, "_sleep", recorded.append)
    return recorded


@pytest.fixture
def good_server():
    server = _server(GOOD_MD5)
    yield f"http://127.0.0.1:{server.server_port}/data/orders.parquet"
    server.shutdown()


@pytest.fixture
def corrupt_server():
    server = _server(base64.b64encode(hashlib.md5(b"something else").digest()).decode())
    yield f"http://127.0.0.1:{server.server_port}/data/orders.parquet"
    server.shutdown()


def test_fingerprint_and_land(good_server, tmp_path):
    extractor = HttpFileExtractor(good_server)
    assert extractor.fingerprint() == "md5:" + hashlib.md5(PAYLOAD).hexdigest()
    landed = extractor.land(tmp_path / "batch")
    assert landed.file_name == "orders.parquet"
    assert landed.path.read_bytes() == PAYLOAD
    assert landed.bytes == len(PAYLOAD)


def test_md5_mismatch_fails_and_leaves_no_file(corrupt_server, tmp_path):
    with pytest.raises(IntegrityError, match="MD5 mismatch"):
        HttpFileExtractor(corrupt_server).land(tmp_path / "batch")
    assert not (tmp_path / "batch" / "orders.parquet").exists()


@pytest.mark.parametrize("failure", [429, 502, 503, 504, "drop"])
def test_a_transient_failure_is_retried(failure, tmp_path, waits):
    failures: list = []
    server = _server(GOOD_MD5, failures)
    try:
        extractor = HttpFileExtractor(f"http://127.0.0.1:{server.server_port}/data/orders.parquet")
        failures.append(failure)  # the HEAD fails once
        assert extractor.fingerprint() == "md5:" + hashlib.md5(PAYLOAD).hexdigest()
        failures.append(failure)  # the GET fails once
        assert extractor.land(tmp_path / "batch").path.read_bytes() == PAYLOAD
    finally:
        server.shutdown()
    assert waits == [1.0, 1.0]


def test_a_client_error_is_not_retried(tmp_path, waits):
    server = _server(GOOD_MD5, failures=[404])
    try:
        with pytest.raises(urllib.error.HTTPError, match="404"):
            HttpFileExtractor(f"http://127.0.0.1:{server.server_port}/data/orders.parquet").land(tmp_path / "b")
    finally:
        server.shutdown()
    assert waits == []
