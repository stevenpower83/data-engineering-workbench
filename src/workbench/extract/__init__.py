"""Source extractors: source -> landing. They know nothing about the bronze target.

`EXTRACTORS` is the registry the feed config validates against: a feed's `source.type`
must be one of its keys. Adding a source type means adding a class here (see
docs/extending.md); tests/unit/test_contracts.py checks every entry.
"""

from workbench.extract.http_file import HttpFileExtractor, IntegrityError, LandedFile

EXTRACTORS: dict[str, type] = {
    "http_file": HttpFileExtractor,
}

__all__ = ["EXTRACTORS", "HttpFileExtractor", "IntegrityError", "LandedFile"]
