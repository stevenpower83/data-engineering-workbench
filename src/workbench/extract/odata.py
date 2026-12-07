"""Extractor for an OData entity set (SAP Gateway, Dynamics, Business Central, any OData service)."""

from __future__ import annotations

import hashlib
import json
import logging
import urllib.request
from pathlib import Path, PurePosixPath
from urllib.parse import urljoin, urlparse

from workbench.extract.http_file import IntegrityError, LandedFile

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
    # which matters before treating a missing key as a delete.
    extract_modes = ("snapshot",)
    consistent_snapshot = False

    def __init__(self, uri: str, timeout: int = 60):
        if urlparse(uri).scheme not in ("http", "https"):
            raise ValueError(f"not an http(s) uri: {uri!r}")
        self.uri = uri
        self.timeout = timeout
        self._records: list[dict] | None = None

    @property
    def entity_set(self) -> str:
        return PurePosixPath(urlparse(self.uri).path).name or "entities"

    @property
    def file_name(self) -> str:
        return f"{self.entity_set}.jsonl"

    def _get(self, url: str) -> dict:
        request = urllib.request.Request(url, headers={"Accept": "application/json"})
        with urllib.request.urlopen(request, timeout=self.timeout) as response:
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
        """The service's own count of the entity set (`$count`), or None if it doesn't support it."""
        parsed = urlparse(self.uri)
        count_url = parsed._replace(path=parsed.path.rstrip("/") + "/$count").geturl()
        try:
            request = urllib.request.Request(count_url, headers={"Accept": "text/plain"})
            with urllib.request.urlopen(request, timeout=self.timeout) as response:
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
