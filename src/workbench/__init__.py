"""Reusable ingestion building blocks for the data engineering workbench.

Layering (enforced by tests/unit/test_layering.py):
    config, identity, landing, extract  -> pure Python, no Spark
    audit, schema, control, strategies, runner -> use Spark, imported lazily
"""

__version__ = "0.5.0"
