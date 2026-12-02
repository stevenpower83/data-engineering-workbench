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
