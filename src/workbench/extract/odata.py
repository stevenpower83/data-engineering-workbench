"""Extractor for an OData entity set (SAP Gateway, Dynamics, Business Central, any OData service)."""

from __future__ import annotations

import hashlib
import json
import logging
import urllib.request
from pathlib import Path, PurePosixPath
from urllib.parse import parse_qsl, quote, urlencode, urljoin, urlparse

from workbench.extract.http_file import IntegrityError, LandedFile
from workbench.extract.retry import urlopen
from workbench.extract.window import Window, canonical, odata_filter

log = logging.getLogger(__name__)
MAX_PAGES = 10_000  # a guard against a service that never stops returning next links


class ODataExtractor:
    """One OData entity set, read page by page following the service's next links.

    Handles both payload shapes: OData v4 (`value`, `@odata.nextLink`) and v2, which SAP Gateway
    serves (`d.results`, `d.__next`). Service annotations (`@odata.*`, `__metadata`, deferred
    navigation links) are dropped; every property the service sends is kept.

    An entity set has no content hash or ETag, so the fingerprint is a SHA-256 of the records
    themselves: the same data always gives the same batch, and new or changed rows give a new one.
    Landing writes the records as JSON Lines and checks the count against `$count` when the service
    supports it. Feed config: `source.type: odata`, `source.uri` (the entity set URL, which may carry
    `$select`/`$filter`), `source.format: json`.
    """

    # Capabilities (docs/patterns.md): pages are separate requests, so records inserted or deleted
    # while paging can shift between pages. A delivery isn't a guaranteed consistent snapshot,
    # which matters before treating a missing key as a delete. Watermark and range reads add a
    # $filter on the window (workbench.extract.window), in the service's OData version.
    extract_modes = ("snapshot", "watermark", "range")
    consistent_snapshot = False
    reconcile_modes = ("keys", "ranges")  # keys(): $select on the keys; ranges: $count per window

    def __init__(self, uri: str, timeout: int = 60, *, window: Window | None = None, v2: bool | None = None):
        if urlparse(uri).scheme not in ("http", "https"):
            raise ValueError(f"not an http(s) uri: {uri!r}")
        self.base_uri = uri
        self.timeout = timeout
        self.window = window
        self._v2 = v2
        self.uri = _with_query(uri, {"$filter": self._filter()}) if window else uri
        self._records: list[dict] | None = None

    # --- bounded reads -----------------------------------------------------------------------
    def is_v2(self) -> bool:
        """Whether the service speaks OData v2 (SAP Gateway), from the shape of one record."""
        if self._v2 is None:
            payload = self._get(_with_query(self.base_uri, {"$top": "1"}))
            self._v2 = "value" not in payload
        return self._v2

    def _filter(self) -> str:
        assert self.window is not None
        window = odata_filter(self.window, self.is_v2())
        existing = dict(parse_qsl(urlparse(self.base_uri).query)).get("$filter")
        return f"({existing}) and ({window})" if existing and window else (existing or window)

    def high_water_mark(self, column: str, kind: str) -> str | None:
        """The greatest value of `column` now, captured before reading so the window has a stable top."""
        payload = self._get(_with_query(self.base_uri, {"$orderby": f"{column} desc", "$top": "1", "$select": column}))
        self._v2 = "value" not in payload
        rows, _ = _page(payload)
        if not rows or rows[0].get(column) is None:
            return None
        return canonical(kind, rows[0][column])

    def keys(self, columns: tuple[str, ...]) -> list[tuple]:
        """Every key in the entity set (within the feed URI's own filter), reading only the key columns."""
        reader = ODataExtractor(_with_query(self.base_uri, {"$select": ",".join(columns)}), self.timeout)
        return [tuple(r.get(c) for c in columns) for r in reader.records()]

    def windowed(self, window: Window) -> ODataExtractor:
        """The same entity set, read only inside `window`."""
        return ODataExtractor(self.base_uri, self.timeout, window=window, v2=self.is_v2())

    @property
    def entity_set(self) -> str:
        return PurePosixPath(urlparse(self.uri).path).name or "entities"

    @property
    def file_name(self) -> str:
        return f"{self.entity_set}.jsonl"

    def _get(self, url: str) -> dict:
        request = urllib.request.Request(url, headers={"Accept": "application/json"})
        with urlopen(request, timeout=self.timeout) as response:
            return json.load(response)

    def records(self) -> list[dict]:
        """Every record in the entity set, following next links (cached for this run)."""
        if self._records is not None:
            return self._records
        records: list[dict] = []
        url: str | None = self.uri
        pages = 0
        while url:
            pages += 1
            if pages > MAX_PAGES:
                raise RuntimeError(f"{self.uri}: more than {MAX_PAGES} pages; check the service's paging")
            payload = self._get(url)
            rows, next_link = _page(payload)
            records += [_clean(row) for row in rows]
            url = urljoin(url, next_link) if next_link else None
        log.info("read %s records from %s in %s page(s)", len(records), self.entity_set, pages)
        self._records = records
        return records

    def _lines(self) -> list[bytes]:
        return [
            json.dumps(r, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode() for r in self.records()
        ]

    def fingerprint(self) -> str:
        """SHA-256 of the records in canonical form (keys sorted), in the order the service returns them."""
        digest = hashlib.sha256()
        for line in self._lines():
            digest.update(line + b"\n")
        return "sha256:" + digest.hexdigest()

    def source_count(self) -> int | None:
        """The service's own count of the entity set (`$count`, within the window's $filter if any),
        or None if it doesn't support it. Only `$filter` and `$search` carry over from the feed URI:
        options like `$select`, `$orderby`, `$top` and `$skip` aren't valid on `/$count`, and some
        services reject them. Custom options (no `$`, such as SAP's `sap-client`) are kept."""
        parsed = urlparse(self.uri)
        query = [
            (k, v)
            for k, v in parse_qsl(parsed.query, keep_blank_values=True)
            if not k.startswith("$") or k in ("$filter", "$search")
        ]
        count_url = parsed._replace(
            path=parsed.path.rstrip("/") + "/$count", query=urlencode(query, quote_via=quote, safe="$'(),:")
        ).geturl()
        try:
            request = urllib.request.Request(count_url, headers={"Accept": "text/plain"})
            with urlopen(request, timeout=self.timeout) as response:
                return int(response.read().decode().strip())
        except (OSError, ValueError):
            return None

    def land(self, folder: Path) -> LandedFile:
        """Write the records as JSON Lines into `folder`, verifying the count against `$count`."""
        lines = self._lines()
        expected = self.source_count()
        if expected is not None and expected != len(lines):
            raise IntegrityError(f"{self.uri}: read {len(lines)} records, the service counts {expected}")
        folder.mkdir(parents=True, exist_ok=True)
        target = folder / self.file_name
        body = b"".join(line + b"\n" for line in lines)
        target.write_bytes(body)
        md5 = hashlib.md5(body).hexdigest()
        log.info("landed %s (%s records, %s bytes, md5 %s)", target.name, len(lines), len(body), md5)
        return LandedFile(path=target, file_name=target.name, bytes=len(body), md5=md5)


def _with_query(uri: str, params: dict[str, str]) -> str:
    """`uri` with query options set (replacing any of the same name), percent-encoded for OData."""
    parsed = urlparse(uri)
    query = dict(parse_qsl(parsed.query, keep_blank_values=True))
    query.update({k: v for k, v in params.items() if v})
    return parsed._replace(query=urlencode(query, quote_via=quote, safe="$'(),:")).geturl()


def _page(payload: dict) -> tuple[list[dict], str | None]:
    """Rows and the next link from one page, in v4 or v2 shape."""
    if "value" in payload:
        return payload["value"], payload.get("@odata.nextLink")
    d = payload.get("d")
    if isinstance(d, dict) and "results" in d:
        return d["results"], d.get("__next")
    if isinstance(d, list):  # v2 without server paging
        return d, None
    raise ValueError("not an OData collection payload (expected `value` or `d.results`)")


def _clean(row: dict) -> dict:
    """Drop service annotations and deferred navigation links; keep every data property."""
    return {
        k: v
        for k, v in row.items()
        if not k.startswith("@odata.") and k != "__metadata" and not (isinstance(v, dict) and "__deferred" in v)
    }
