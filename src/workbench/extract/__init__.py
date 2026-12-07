"""Source extractors: source -> landing. They know nothing about the bronze target.

`EXTRACTORS` is the registry the feed config validates against: a feed's `source.type`
must be one of its keys. Adding a source type means adding a class here (see
docs/extending.md); tests/unit/test_contracts.py checks every entry.
"""

from pathlib import Path
from typing import Protocol

from workbench.extract.http_file import HttpFileExtractor, IntegrityError, LandedFile
from workbench.extract.odata import ODataExtractor


class Extractor(Protocol):
    """What the runner needs from a source: identify its content, then land it.

    Each class also declares `extract_modes` (what it can retrieve, see workbench.patterns) and
    `consistent_snapshot` (whether one delivery is a single consistent read).
    """

    extract_modes: tuple[str, ...]
    consistent_snapshot: bool

    def fingerprint(self) -> str: ...

    def land(self, folder: Path) -> LandedFile: ...


EXTRACTORS: dict[str, type] = {
    "http_file": HttpFileExtractor,
    "odata": ODataExtractor,
}

__all__ = ["EXTRACTORS", "Extractor", "HttpFileExtractor", "IntegrityError", "LandedFile", "ODataExtractor"]
