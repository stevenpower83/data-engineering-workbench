import pytest

from deploy.render import spark_compute
from deploy.settings import SPARK_SIZES, parse_environment
from workbench.config import ConfigError, resolve_placeholders

ENV = """
workspace: ${WS}
capacity: ${CAP:-}
spark: {size: small}
feeds: [jaffle_orders]
"""


def test_environment_resolves_placeholders_and_defaults():
    env = parse_environment("lab", ENV, {"WS": "my-ws"})
    assert env.workspace == "my-ws" and env.capacity is None
    assert env.parameter_key == "LAB" and env.spark_size == "small"


def test_missing_required_placeholder_is_reported():
    with pytest.raises(ConfigError, match="WS"):
        parse_environment("lab", ENV, {})


def test_unknown_feed_is_rejected():
    with pytest.raises(ConfigError, match="missing"):
        parse_environment("lab", ENV.replace("jaffle_orders", "nope"), {"WS": "w"})


def test_default_syntax():
    assert resolve_placeholders("a=${X:-1} b=${Y}", {"Y": "2"}) == "a=1 b=2"


@pytest.mark.parametrize("size", sorted(SPARK_SIZES))
def test_spark_compute_renders_each_size(size):
    text = spark_compute(size)
    assert "runtime_version" in text and f"max_executors: {SPARK_SIZES[size]['max_executors']}" in text


def test_feeds_are_rendered_with_placeholders_resolved(monkeypatch):
    from deploy.commands import render_feed
    from workbench.config import parse_feed

    monkeypatch.setenv("DRILL_ORDERS_URI", "https://example.test/v2.parquet")
    rendered = render_feed("jaffle_orders_drill")
    assert "${" not in rendered
    assert parse_feed(rendered, env={}).source.uri == "https://example.test/v2.parquet"


def test_drill_fixtures_use_spark_readable_timestamps():
    """Spark rejects INT64 TIMESTAMP(NANOS); fixtures must use micro- or millisecond precision."""
    from pathlib import Path

    pq = pytest.importorskip("pyarrow.parquet")
    for path in Path(__file__).parents[1].glob("fixtures/drill/*.parquet"):
        schema = pq.ParquetFile(path).schema
        for i in range(len(schema)):
            assert "nanoseconds" not in str(schema.column(i).logical_type), f"{path.name}: {schema.column(i).name}"
