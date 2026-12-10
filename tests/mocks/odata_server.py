"""A small OData service for tests and local runs: one entity set, server-side paging, $count.

Serves the v4 payload shape by default, or SAP Gateway's v2 shape with `version="v2"`. Supports the
query options bounded reads use: `$filter` with `ge`/`gt`/`le`/`lt` terms joined by `and`
(integers, v4 timestamps or v2 `datetime'…'` literals), `$orderby <col> desc|asc`, `$top`, `$select`.
Like strict services, `/$count` rejects `$select`, `$orderby`, `$top`, `$skip` and `$expand` (400).
`fail_once()` makes the next request fail with a status code or a dropped connection.

    uv run python tests/mocks/odata_server.py          # http://127.0.0.1:8765/odata/Customers
"""

from __future__ import annotations

import json
import operator
import re
import threading
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, quote, urlencode, urlparse

_TERM = re.compile(r"^\(?\s*(\w+)\s+(ge|gt|le|lt|eq)\s+(.+?)\s*\)?$")
_OPS = {"ge": operator.ge, "gt": operator.gt, "le": operator.le, "lt": operator.lt, "eq": operator.eq}
_NOT_ON_COUNT = {"$select", "$orderby", "$top", "$skip", "$expand", "$skiptoken"}


def _value(raw):
    """A comparable value from a literal or a stored property (int, ISO timestamp, v2 forms)."""
    if isinstance(raw, (int, float)):
        return raw
    text = str(raw).strip()
    if text.startswith("datetime'"):
        return datetime.fromisoformat(text[9:-1]).replace(tzinfo=timezone.utc)
    legacy = re.match(r"^/Date\((-?\d+)\)/$", text)
    if legacy:
        return datetime.fromtimestamp(int(legacy.group(1)) / 1000, tz=timezone.utc)
    if re.match(r"^-?\d+$", text):
        return int(text)
    if text.startswith("'"):
        return text.strip("'")
    try:
        return datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return text


def _matches(row: dict, expression: str) -> bool:
    for term in re.split(r"\)?\s+and\s+\(?", expression.strip().strip("()")):
        match = _TERM.match(term.strip())
        if not match:
            raise ValueError(f"mock can't evaluate $filter term {term!r}")
        column, op, literal = match.groups()
        if row.get(column) is None or not _OPS[op](_value(row[column]), _value(literal)):
            return False
    return True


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
        self.failures: list[tuple[int | str, str | None]] = []  # queued by fail_once()
        mock = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                mock.requests.append(self.path)
                if mock.failures:
                    failure, retry_after = mock.failures.pop(0)
                    if failure == "drop":  # close the connection without a response
                        self.close_connection = True
                        return None
                    self.send_response(int(failure))
                    if retry_after is not None:
                        self.send_header("Retry-After", retry_after)
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return None
                url = urlparse(self.path)
                query = {k: v[0] for k, v in parse_qs(url.query).items()}
                rows = [r for r in mock.rows if _matches(r, query["$filter"])] if "$filter" in query else mock.rows
                if url.path == f"/odata/{mock.entity_set}/$count":
                    if set(query) & _NOT_ON_COUNT:  # strict services reject these on $count
                        self.send_error(400)
                        return None
                    count = mock.count_override if mock.count_override is not None else len(rows)
                    return self._send(str(count).encode(), "text/plain")
                if url.path != f"/odata/{mock.entity_set}":
                    self.send_error(404)
                    return None
                if "$orderby" in query:
                    column, _, direction = query["$orderby"].partition(" ")
                    rows = sorted(rows, key=lambda r: _value(r[column]), reverse=direction == "desc")
                if "$top" in query:
                    rows = rows[: int(query["$top"])]
                if "$select" in query:
                    rows = [{c: r.get(c) for c in query["$select"].split(",")} for r in rows]
                skip = int(query.get("$skiptoken", "0"))
                page = rows[skip : skip + mock.page_size]
                more = skip + mock.page_size < len(rows)
                kept = {k: v for k, v in query.items() if k != "$skiptoken"}
                follow = urlencode({**kept, "$skiptoken": skip + mock.page_size}, quote_via=quote, safe="$'(),:")
                next_link = f"{mock.entity_set}?{follow}" if more else None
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

    def fail_once(self, failure: int | str = 503, retry_after: str | None = None) -> None:
        """Fail the next request with HTTP `failure` (and `Retry-After`), or drop it with `"drop"`."""
        self.failures.append((failure, retry_after))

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
