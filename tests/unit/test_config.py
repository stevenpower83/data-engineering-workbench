from pathlib import Path

import pytest

from workbench.config import ConfigError, load_feed, parse_feed

REPO = Path(__file__).resolve().parents[2]

VALID = """
name: orders
system: shop
source: {type: http_file, uri: "${SRC_URI}", format: parquet}
bronze: {table: shop.orders, strategy: append_batch, key: ID}
"""


def test_repo_feeds_are_valid():
    feeds = sorted((REPO / "feeds").glob("*.yml"))
    assert feeds, "no feed files found"
    for path in feeds:
        assert load_feed(path, env={}).name == path.stem


def test_placeholders_resolve_from_env():
    feed = parse_feed(VALID, env={"SRC_URI": "https://example.test/o.parquet"})
    assert feed.source.uri == "https://example.test/o.parquet"
    assert feed.bronze.schema == "shop"
    assert feed.bronze.key == ("ID",)


def test_missing_placeholder_is_an_error():
    with pytest.raises(ConfigError, match="SRC_URI"):
        parse_feed(VALID, env={})


@pytest.mark.parametrize(
    "bad, message",
    [
        (VALID.replace("shop.orders", "orders"), "schema.table"),
        (VALID.replace("append_batch", "teleport"), "bronze.strategy"),
        (VALID.replace("parquet", "xlsx"), "source.format"),
        (VALID.replace("name: orders", "name: or-ders"), "feed.name"),
        (VALID.replace("system: shop\n", ""), "feed.system"),
    ],
)
def test_invalid_feeds_are_rejected(bad, message):
    with pytest.raises(ConfigError, match=message):
        parse_feed(bad, env={"SRC_URI": "https://example.test/o.parquet"})
