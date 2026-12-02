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


def test_drill_fixtures_match_the_source_types():
    """Fixtures must use the real source file's physical types.

    Two drill runs proved why: nanosecond INT64 timestamps are unreadable by Spark, and INT64
    timestamps without a timezone read as timestamp_ntz, which bronze's schema policy rejects as a
    type change. The source stores ORDER_DATE as INT96.
    """
    from pathlib import Path

    pq = pytest.importorskip("pyarrow.parquet")
    expected = [("ID", "INT64"), ("USER_ID", "INT64"), ("ORDER_DATE", "INT96"), ("STATUS", "BYTE_ARRAY")]
    for path in sorted(Path(__file__).parents[1].glob("fixtures/drill/*.parquet")):
        actual = [(c.name, c.physical_type) for c in pq.ParquetFile(path).schema]
        assert actual == expected, f"{path.name}: {actual}"
