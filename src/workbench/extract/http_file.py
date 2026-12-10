"""Extractor for a file published at an HTTP(S) URL (object storage, file shares behind HTTP)."""

from __future__ import annotations

import base64
import hashlib
import logging
import urllib.request
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from urllib.parse import urlparse

from workbench.extract.retry import urlopen
from workbench.identity import fingerprint_from_headers

log = logging.getLogger(__name__)
_CHUNK = 1024 * 1024


class IntegrityError(RuntimeError):
    """The landed bytes don't match what the source said it served."""


@dataclass(frozen=True)
class LandedFile:
    path: Path
    file_name: str
    bytes: int
    md5: str


class HttpFileExtractor:
    """A single file served over HTTP(S), such as a blob in object storage or a published export.

    Identifies content from response headers (Content-MD5, else ETag + Content-Length) without
    downloading it, and lands it with an integrity check against those headers.
    Feed config: `source.type: http_file`, `source.uri`, `source.format`.
    """

    # Capabilities (docs/patterns.md): one request returns one whole object, so a delivery is a
    # consistent snapshot of that object. Whether the object is the source's complete population
    # is a source contract (`source.contract.delivery`), not something the extractor can know.
    extract_modes = ("snapshot",)
    consistent_snapshot = True
    reconcile_modes: tuple[str, ...] = ()  # one object: a missing-key delete (complete snapshot) covers it

    def __init__(self, uri: str, timeout: int = 60):
        if urlparse(uri).scheme not in ("http", "https"):
            raise ValueError(f"not an http(s) uri: {uri!r}")
        self.uri = uri
        self.timeout = timeout

    @property
    def file_name(self) -> str:
        return PurePosixPath(urlparse(self.uri).path).name or "payload"

    def fingerprint(self) -> str:
        """Identify the content with an HTTP HEAD request (no download)."""
        request = urllib.request.Request(self.uri, method="HEAD")
        with urlopen(request, timeout=self.timeout) as response:
            return fingerprint_from_headers(dict(response.headers))

    def land(self, folder: Path) -> LandedFile:
        """Stream the file into `folder`, verifying Content-MD5 and Content-Length when served."""
        folder.mkdir(parents=True, exist_ok=True)
        target = folder / self.file_name
        digest, size = hashlib.md5(), 0
        with urlopen(self.uri, timeout=self.timeout) as response, open(target, "wb") as out:
            expected_md5 = response.headers.get("Content-MD5")
            expected_len = response.headers.get("Content-Length")
            while chunk := response.read(_CHUNK):
                digest.update(chunk)
                size += len(chunk)
                out.write(chunk)
        md5 = digest.hexdigest()
        if expected_md5 and base64.b64decode(expected_md5).hex() != md5:
            target.unlink(missing_ok=True)
            raise IntegrityError(f"MD5 mismatch for {self.uri}: got {md5}")
        if expected_len and int(expected_len) != size:
            target.unlink(missing_ok=True)
            raise IntegrityError(f"length mismatch for {self.uri}: got {size}, expected {expected_len}")
        log.info("landed %s (%s bytes, md5 %s)", target.name, size, md5)
        return LandedFile(path=target, file_name=target.name, bytes=size, md5=md5)
