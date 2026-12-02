"""A small OData service for tests and local runs: one entity set, server-side paging, $count.

Serves the v4 payload shape by default, or SAP Gateway's v2 shape with `version="v2"`.

    uv run python tests/mocks/odata_server.py          # http://127.0.0.1:8765/odata/Customers
"""

from __future__ import annotations

import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

CUSTOMERS = [
    {"CustomerID": f"C{i:03d}", "CompanyName": f"Company {i}", "Country": "Australia" if i % 2 else "Germany"}
    for i in range(1, 46)
]


class ODataMock:
    """Serves `rows` at /odata/<entity_set>, `page_size` per page. `rows` can be changed between runs."""

    def __init__(
        self, rows: list[dict], entity_set: str = "Customers", page_size: int = 20, version: str = "v4", port: int = 0
    ):
        self.rows, self.entity_set, self.page_size, self.version = rows, entity_set, page_size, version
        self.count_override: int | None = None  # set to make $count disagree with the data
        self.requests: list[str] = []
        mock = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                mock.requests.append(self.path)
                url = urlparse(self.path)
                if url.path == f"/odata/{mock.entity_set}/$count":
                    count = mock.count_override if mock.count_override is not None else len(mock.rows)
                    return self._send(str(count).encode(), "text/plain")
                if url.path != f"/odata/{mock.entity_set}":
                    self.send_error(404)
                    return None
                skip = int(parse_qs(url.query).get("$skiptoken", ["0"])[0])
                page = mock.rows[skip : skip + mock.page_size]
                more = skip + mock.page_size < len(mock.rows)
                next_link = f"{mock.entity_set}?$skiptoken={skip + mock.page_size}" if more else None
                return self._send(json.dumps(mock.payload(page, next_link)).encode(), "application/json")

            def _send(self, body: bytes, content_type: str):
                self.send_response(200)
                self.send_header("Content-Type", content_type)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *args):
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", port), Handler)

    def payload(self, page: list[dict], next_link: str | None) -> dict:
        if self.version == "v2":
            rows = [
                {"__metadata": {"type": "Mock.Customer"}, **r, "Orders": {"__deferred": {"uri": "x"}}} for r in page
            ]
            d: dict = {"results": rows}
            if next_link:
                d["__next"] = f"http://127.0.0.1:{self.port}/odata/{next_link}"  # v2 sends absolute links
            return {"d": d}
        body: dict = {"@odata.context": "$metadata#Customers", "value": [{"@odata.etag": 'W/"1"', **r} for r in page]}
        if next_link:
            body["@odata.nextLink"] = next_link  # v4 services often send relative links
        return body

    @property
    def port(self) -> int:
        return self.server.server_port

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self.port}/odata/{self.entity_set}"

    def start(self) -> ODataMock:
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        return self

    def stop(self) -> None:
        self.server.shutdown()


if __name__ == "__main__":
    mock = ODataMock(CUSTOMERS, port=8765)
    print(f"serving {mock.url}")
    mock.server.serve_forever()
