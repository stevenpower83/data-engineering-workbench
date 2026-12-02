"""Batch identity: the same source content always maps to the same batch id.

This is what distinguishes "the same file submitted twice" from "a genuinely new batch".
A non-empty target table proves nothing about a particular file; the batch id does.
"""

from __future__ import annotations

import base64
import hashlib
from collections.abc import Mapping


class FingerprintError(RuntimeError):
    """The source exposes nothing that identifies its content."""


def fingerprint_from_headers(headers: Mapping[str, str]) -> str:
    """Content identity from HTTP response headers, without downloading the content.

    Prefers Content-MD5 (a real content hash); falls back to ETag + Content-Length.
    """
    lowered = {k.lower(): v for k, v in headers.items()}
    if lowered.get("content-md5"):
        return "md5:" + base64.b64decode(lowered["content-md5"]).hex()
    etag, length = lowered.get("etag"), lowered.get("content-length")
    if etag and length:
        return f"etag:{etag.strip(chr(34))}:bytes:{length}"
    raise FingerprintError("source exposes neither Content-MD5 nor ETag + Content-Length")


def batch_id(feed: str, source_uri: str, fingerprint: str) -> str:
    return hashlib.sha256(f"{feed}|{source_uri}|{fingerprint}".encode()).hexdigest()[:16]
