"""Pure modules must import without Spark; Spark modules import it lazily.

Run in an environment without pyspark: importing every module must succeed.
"""

import ast
import importlib
import pkgutil
from pathlib import Path

import workbench

PURE = {
    "workbench.config",
    "workbench.patterns",
    "workbench.rowhash",
    "workbench.identity",
    "workbench.landing",
    "workbench.extract",
    "workbench.extract.http_file",
    "workbench.extract.retry",
    "workbench.schema",
    "workbench.fabric",
    "workbench.dbt_cloud",
}


def _modules():
    return [m.name for m in pkgutil.walk_packages(workbench.__path__, "workbench.")]


def test_every_module_imports_without_spark():
    for name in _modules():
        importlib.import_module(name)


def test_no_top_level_pyspark_imports():
    root = Path(workbench.__file__).parent
    for path in root.rglob("*.py"):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for node in tree.body:  # top level only
            names = (
                [a.name for a in node.names]
                if isinstance(node, ast.Import)
                else [node.module or ""]
                if isinstance(node, ast.ImportFrom)
                else []
            )
            assert not any(n.startswith("pyspark") for n in names), f"top-level pyspark import in {path}"


def test_pure_modules_do_not_import_spark_modules():
    spark_modules = {
        "workbench.audit",
        "workbench.control",
        "workbench.strategies",
        "workbench.runner",
        "workbench.apply",
    }
    root = Path(workbench.__file__).parent
    for name in PURE:
        rel = Path(*name.split(".")[1:])
        path = root / rel / "__init__.py" if (root / rel).is_dir() else root / rel.with_suffix(".py")
        tree = ast.parse(path.read_text(encoding="utf-8"))
        imported = {n.module for n in ast.walk(tree) if isinstance(n, ast.ImportFrom) and n.module}
        assert not imported & spark_modules, f"{name} imports {imported & spark_modules}"
