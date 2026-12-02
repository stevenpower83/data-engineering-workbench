"""Landing zone conventions: an immutable folder per batch, plus a manifest.

    Files/landing/{system}/{feed}/ingest_date=YYYY-MM-DD/batch_id={id}/{file}
    Files/landing/{system}/{feed}/ingest_date=YYYY-MM-DD/batch_id={id}/_manifest.json

A batch folder is written once and never modified. Bronze can be rebuilt from landing alone.
Paths are kept relative to the lakehouse root ("Files/..."), which Spark resolves against
the notebook's default lakehouse; `LandingZone.local_path` maps them to the local mount for
plain-Python file I/O.
"""
from __future__ import annotations

import json
from dataclasses import asdict, dataclass
from datetime import date
from pathlib import Path, PurePosixPath

MANIFEST_NAME = "_manifest.json"


@dataclass(frozen=True)
class Manifest:
    feed: str
    system: str
    batch_id: str
    source_uri: str
    source_fingerprint: str
    file_name: str
    bytes: int
    md5: str
    landed_at: str
    pipeline_run_id: str

    def to_json(self) -> str:
        return json.dumps(asdict(self), indent=2)


@dataclass(frozen=True)
class LandingZone:
    local_root: Path                 # e.g. /lakehouse/default in a Fabric notebook
    prefix: str = "Files/landing"

    def batch_folder(self, system: str, feed: str, batch_id: str, ingest_date: date) -> str:
        return str(PurePosixPath(self.prefix, system, feed,
                                 f"ingest_date={ingest_date.isoformat()}", f"batch_id={batch_id}"))

    def local_path(self, relative: str) -> Path:
        return Path(self.local_root, *PurePosixPath(relative).parts)

    def write_manifest(self, folder: str, manifest: Manifest) -> str:
        relative = str(PurePosixPath(folder, MANIFEST_NAME))
        target = self.local_path(relative)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(manifest.to_json(), encoding="utf-8")
        return relative
