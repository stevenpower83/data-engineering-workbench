"""Offline checks: every repository rule here is enforced, never just a convention.

Runs without credentials or network, so CI and `pre-commit` run it on every change.
Each check returns a list of problems; an empty list means the rule holds.

| Rule | Check |
|---|---|
| Feed files parse, and their names match the file | check_feeds |
| Feed files reference feeds/feed.schema.json and validate against it | check_feed_schema |
| Environment files parse, list existing feeds, use a known Spark size | check_environments |
| Every Fabric item folder has a .platform matching its folder name and type | check_items |
| Logical IDs are unique; no other GUIDs or emails are committed in item files | check_items |
| Every __PLACEHOLDER__ in an item is defined in parameter.yml | check_placeholders |
| Notebooks follow the standard: title, parameters cell, one library call, no outputs | check_notebooks |
| Pipeline notebook activities reference notebooks in this repo | check_pipelines |
| Pipeline activity names use only characters Fabric accepts | check_pipelines |
| Generated definitions are up to date with fabric/generate.py | check_generated |
"""

from __future__ import annotations

import json
import re
from pathlib import Path

import jsonschema
import yaml

from deploy.settings import ENVIRONMENTS, FABRIC, FEEDS, environment_names, parse_environment
from workbench.config import ConfigError, load_feed, placeholder_names

GUID = re.compile(r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}")
EMAIL = re.compile(r"[\w.+-]+@[\w-]+\.[\w.]+")
PLACEHOLDER = re.compile(r"__[A-Z][A-Z0-9_]*__")
ZERO_GUID = "00000000-0000-0000-0000-000000000000"
ITEM_TYPES = {"Lakehouse", "Warehouse", "Environment", "Notebook", "DataPipeline"}


def item_folders(root: Path = FABRIC) -> list[Path]:
    return sorted(p for p in root.iterdir() if p.is_dir() and "." in p.name)


def _platform(folder: Path) -> dict:
    return json.loads((folder / ".platform").read_text(encoding="utf-8"))


def check_feeds() -> list[str]:
    problems = []
    for path in sorted(FEEDS.glob("*.yml")):
        text = path.read_text(encoding="utf-8")
        try:
            feed = load_feed(path, env={name: "placeholder" for name in placeholder_names(text)})
        except ConfigError as exc:
            problems.append(f"feeds/{path.name}: {exc}")
            continue
        if feed.name != path.stem:
            problems.append(f"feeds/{path.name}: name {feed.name!r} must match the file name")
    return problems


FEED_SCHEMA = FEEDS / "feed.schema.json"
SCHEMA_COMMENT = f"# yaml-language-server: $schema=./{FEED_SCHEMA.name}"


def check_feed_schema(feeds: Path = FEEDS) -> list[str]:
    validator = jsonschema.Draft7Validator(json.loads(FEED_SCHEMA.read_text(encoding="utf-8")))
    problems = []
    for path in sorted(feeds.glob("*.yml")):
        text = path.read_text(encoding="utf-8")
        if text.splitlines()[:1] != [SCHEMA_COMMENT]:
            problems.append(f"feeds/{path.name}: first line must be `{SCHEMA_COMMENT}` (editor validation)")
        for error in sorted(validator.iter_errors(yaml.safe_load(text)), key=lambda e: list(e.absolute_path)):
            where = ".".join(str(p) for p in error.absolute_path) or "feed"
            problems.append(f"feeds/{path.name}: {where}: {error.message} ({FEED_SCHEMA.name})")
    return problems


def check_environments() -> list[str]:
    problems = []
    for name in environment_names():
        text = (ENVIRONMENTS / f"{name}.yml").read_text(encoding="utf-8")
        try:
            parse_environment(name, text, {n: "placeholder" for n in placeholder_names(text)})
        except ConfigError as exc:
            problems.append(f"environments/{name}.yml: {exc}")
    if not environment_names():
        problems.append("environments/: no environment files")
    return problems


def check_items(root: Path = FABRIC) -> list[str]:
    problems: list[str] = []
    seen: dict[str, str] = {}
    for folder in item_folders(root):
        name, _, item_type = folder.name.rpartition(".")
        if item_type not in ITEM_TYPES:
            problems.append(f"{folder.name}: unsupported item type {item_type!r}")
            continue
        if not (folder / ".platform").exists():
            problems.append(f"{folder.name}: missing .platform")
            continue
        meta = _platform(folder)
        if meta["metadata"] != {"type": item_type, "displayName": name}:
            problems.append(f"{folder.name}: .platform metadata does not match the folder name")
        lid = meta["config"]["logicalId"]
        if lid in seen:
            problems.append(f"{folder.name}: logicalId duplicates {seen[lid]}")
        seen[lid] = folder.name
        for file in folder.rglob("*"):
            if file.is_file() and file.suffix in {".json", ".ipynb", ".yml", ".py", ".platform", ""}:
                text = file.read_text(encoding="utf-8", errors="replace")
                for guid in set(GUID.findall(text)) - {lid, ZERO_GUID} - set(_logical_ids(root)):
                    problems.append(
                        f"{file.relative_to(root)}: committed GUID {guid[:8]}… (use a parameter.yml placeholder)"
                    )
                if EMAIL.search(text):
                    problems.append(f"{file.relative_to(root)}: contains an email address")
    return problems


def _logical_ids(root: Path) -> list[str]:
    return [_platform(f)["config"]["logicalId"] for f in item_folders(root) if (f / ".platform").exists()]


def check_placeholders(root: Path = FABRIC) -> list[str]:
    defined = set(PLACEHOLDER.findall((root / "parameter.yml").read_text(encoding="utf-8")))
    defined.discard("__ENVIRONMENT__")
    problems = []
    for folder in item_folders(root):
        for file in folder.rglob("*"):
            if file.is_file():
                used = set(PLACEHOLDER.findall(file.read_text(encoding="utf-8", errors="replace")))
                for name in sorted(used - defined):
                    problems.append(f"{file.relative_to(root)}: {name} is not defined in parameter.yml")
    return problems


def check_notebooks(root: Path = FABRIC) -> list[str]:
    problems = []
    for folder in item_folders(root):
        if not folder.name.endswith(".Notebook"):
            continue
        rel = f"{folder.name}/notebook-content.ipynb"
        cells = json.loads((folder / "notebook-content.ipynb").read_text(encoding="utf-8"))["cells"]
        if not cells or cells[0]["cell_type"] != "markdown" or not "".join(cells[0]["source"]).startswith("# "):
            problems.append(f"{rel}: first cell must be a markdown title (# ...)")
        if len(cells) < 2 or "parameters" not in cells[1].get("metadata", {}).get("tags", []):
            problems.append(f"{rel}: second cell must be the tagged parameters cell")
        for i, c in enumerate(cells):
            if c["cell_type"] == "code" and (c.get("outputs") or c.get("execution_count")):
                problems.append(f"{rel}: cell {i} has saved outputs (strip them)")
        code = "".join("".join(c["source"]) for c in cells if c["cell_type"] == "code")
        if "from workbench" not in code:
            problems.append(f"{rel}: notebooks call the workbench library rather than holding logic")
        if "/Users/" in code or "/Workspace/" in code:
            problems.append(f"{rel}: hard-coded user or workspace path")
    return problems


def check_pipelines(root: Path = FABRIC) -> list[str]:
    notebooks = {_platform(f)["config"]["logicalId"] for f in item_folders(root) if f.name.endswith(".Notebook")}
    problems = []
    for folder in item_folders(root):
        if not folder.name.endswith(".DataPipeline"):
            continue
        text = (folder / "pipeline-content.json").read_text(encoding="utf-8")
        for match in re.finditer(r'"notebookId":\s*"([^"]+)"', text):
            if match.group(1) not in notebooks:
                problems.append(f"{folder.name}: notebookId {match.group(1)[:8]}… is not a notebook in fabric/")
        # Fabric rejects names with characters such as ( ) ? at publish or run time, not when edited.
        for name in _activity_names(json.loads(text)):
            if not ACTIVITY_NAME.fullmatch(name):
                problems.append(f"{folder.name}: activity name {name!r} may only use letters, digits, spaces, _ and -")
    return problems


ACTIVITY_NAME = re.compile(r"[A-Za-z0-9 _-]{1,55}")


def _activity_names(node) -> list[str]:
    names = []
    if isinstance(node, dict):
        if "type" in node and "name" in node and isinstance(node["name"], str) and "typeProperties" in node:
            names.append(node["name"])
        for value in node.values():
            names += _activity_names(value)
    elif isinstance(node, list):
        for value in node:
            names += _activity_names(value)
    return names


def check_generated(root: Path = FABRIC) -> list[str]:
    import importlib.util

    spec = importlib.util.spec_from_file_location("fabric_generate", root / "generate.py")
    if spec is None or spec.loader is None:
        return ["fabric/generate.py: cannot be loaded"]
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    expected = {
        **{f"{name}.Notebook/notebook-content.ipynb": content for name, content in module.NOTEBOOKS.items()},
        **{f"{name}.DataPipeline/pipeline-content.json": content for name, content in module.PIPELINES.items()},
    }
    return [
        f"fabric/{rel}: out of date; run `uv run python fabric/generate.py`"
        for rel, content in expected.items()
        if json.loads((root / rel).read_text(encoding="utf-8")) != content
    ]


CHECKS = (
    check_feeds,
    check_feed_schema,
    check_environments,
    check_items,
    check_placeholders,
    check_notebooks,
    check_pipelines,
    check_generated,
)


def run_all() -> list[str]:
    return [problem for check in CHECKS for problem in check()]
