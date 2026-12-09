"""Source extractors: source -> landing. They know nothing about the bronze target.

`EXTRACTORS` is the registry the feed config validates against: a feed's `source.type`
must be one of its keys. Adding a source type means adding a class here (see
docs/extending.md); tests/unit/test_contracts.py checks every entry.
"""

from __future__ import annotations

from pathlib import Path
from typing import Protocol

from workbench.extract.http_file import HttpFileExtractor, IntegrityError, LandedFile
from workbench.extract.odata import ODataExtractor
from workbench.extract.window import Window


class Extractor(Protocol):
    """What the runner needs from a source: identify its content, then land it.

    Each class also declares `extract_modes` (what it can retrieve, see workbench.patterns) and
    `consistent_snapshot` (whether one delivery is a single consistent read).
    """

    extract_modes: tuple[str, ...]
    consistent_snapshot: bool
    reconcile_modes: tuple[str, ...]  # keys (needs keys()) and/or ranges (needs windowed counts)

    def fingerprint(self) -> str: ...

    def land(self, folder: Path) -> LandedFile: ...


class BoundedExtractor(Extractor, Protocol):
    """A source that can also read a window: `extract_modes` includes watermark or range."""

    def high_water_mark(self, column: str, kind: str) -> str | None: ...

    def windowed(self, window: Window) -> BoundedExtractor: ...

    def source_count(self) -> int | None: ...

    def keys(self, columns: tuple[str, ...]) -> list[tuple]: ...


EXTRACTORS: dict[str, type] = {
    "http_file": HttpFileExtractor,
    "odata": ODataExtractor,
}

__all__ = [
    "EXTRACTORS",
    "BoundedExtractor",
    "Extractor",
    "HttpFileExtractor",
    "IntegrityError",
    "LandedFile",
    "ODataExtractor",
]
