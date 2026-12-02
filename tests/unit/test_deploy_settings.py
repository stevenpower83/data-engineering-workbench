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


SCHEDULED = (
    ENV
    + """
schedule:
  daily_at: ["06:00", "18:30"]
  time_zone: AUS Eastern Standard Time
  feeds: [jaffle_orders]
"""
)


def test_schedule_is_parsed_and_rendered_as_a_daily_fabric_schedule():
    from datetime import datetime, timezone

    from deploy.commands import schedule_body

    env = parse_environment("lab", SCHEDULED, {"WS": "w"})
    assert env.schedule is not None and env.schedule.enabled and env.schedule.feeds == ("jaffle_orders",)
    body = schedule_body(env, now=datetime(2026, 12, 3, tzinfo=timezone.utc))
    assert body["enabled"] is True
    assert body["configuration"] == {
        "type": "Daily",
        "times": ["06:00", "18:30"],
        "localTimeZoneId": "AUS Eastern Standard Time",
        "startDateTime": "2026-12-03T00:00:00",
        "endDateTime": "2027-12-03T00:00:00",
    }


@pytest.mark.parametrize(
    "change, message",
    [
        (('["06:00", "18:30"]', '["6am"]'), "HH:MM"),
        (("feeds: [jaffle_orders]\n", "feeds: [jaffle_customers]\n"), "unknown"),
    ],
)
def test_schedule_rejects_bad_times_and_feeds_not_deployed(change, message):
    # replace only inside the schedule block, so the environment's own feed list stays valid
    head, schedule = SCHEDULED.split("schedule:")
    with pytest.raises(ConfigError, match=message):
        parse_environment("lab", head + "schedule:" + schedule.replace(*change), {"WS": "w"})


def test_no_schedule_section_means_no_schedule():
    assert parse_environment("lab", ENV, {"WS": "w"}).schedule is None


ALERTED = (
    ENV
    + """
alert:
  email: ${ALERT_EMAIL:-}
  outlook_connection: ${ALERT_CONN:-}
"""
)
CONN = "00000000-0000-0000-0000-000000000001"


def test_alert_unset_means_no_alert_activities():
    assert parse_environment("lab", ALERTED, {"WS": "w"}).alert is None


def test_alert_renders_email_then_fail_on_the_loops_failure_path():
    from deploy.render import alert_activities

    env = parse_environment(
        "lab", ALERTED, {"WS": "w", "ALERT_EMAIL": "a@example.com; b@example.com", "ALERT_CONN": CONN}
    )
    assert env.alert is not None and env.alert.emails == ("a@example.com", "b@example.com")
    email, fail = alert_activities(env.alert)
    assert email["type"] == "Office365Email" and email["typeProperties"]["to"] == "a@example.com;b@example.com"
    assert email["dependsOn"] == [{"activity": "Each feed", "dependencyConditions": ["Failed"]}]
    assert email["externalReferences"] == {"connection": CONN}
    # without Fail, a handled failure would leave the run marked Succeeded
    assert fail["type"] == "Fail"
    assert fail["dependsOn"] == [{"activity": "Alert on failure", "dependencyConditions": ["Completed"]}]


@pytest.mark.parametrize(
    "values, message",
    [
        ({"ALERT_EMAIL": "a@example.com"}, "connection id"),
        ({"ALERT_CONN": CONN}, "addresses"),
        ({"ALERT_EMAIL": " ; ", "ALERT_CONN": CONN}, "addresses"),
    ],
)
def test_alert_needs_both_an_address_and_a_connection(values, message):
    with pytest.raises(ConfigError, match=message):
        parse_environment("lab", ALERTED, {"WS": "w", **values})
