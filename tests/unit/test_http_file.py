"""HttpFileExtractor against a real local HTTP server (no mocks of urllib)."""

import base64
import hashlib
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from workbench.extract import HttpFileExtractor, IntegrityError

PAYLOAD = b"PAR1" + b"x" * 5000


def _server(md5_header: str):
    class Handler(BaseHTTPRequestHandler):
        def _headers(self):
            self.send_response(200)
            self.send_header("Content-Length", str(len(PAYLOAD)))
            self.send_header("Content-MD5", md5_header)
            self.end_headers()

        def do_HEAD(self):
            self._headers()

        def do_GET(self):
            self._headers()
            self.wfile.write(PAYLOAD)

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


@pytest.fixture
def good_server():
    server = _server(base64.b64encode(hashlib.md5(PAYLOAD).digest()).decode())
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
