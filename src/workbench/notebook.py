"""Shared setup for the Fabric notebooks, so each notebook is parameters plus one library call."""

from __future__ import annotations

import logging
from pathlib import Path

import workbench
from workbench.config import FeedConfig, PlatformConfig, load_feed, load_platform
from workbench.landing import LandingZone

LAKEHOUSE_MOUNT = Path("/lakehouse/default")  # default lakehouse mount inside a Fabric notebook
FEED_CONFIG_FOLDER = "Files/config/feeds"  # `deploy` uploads feeds/*.yml here

_QUIET_LOGGERS = ("py4j", "azure", "urllib3")


def setup(feed: str, pipeline_run_id: str, lakehouse_root: Path = LAKEHOUSE_MOUNT) -> tuple[FeedConfig, LandingZone]:
    """Configure logging, load the feed's metadata and return (feed config, landing zone)."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s", force=True)
    for name in _QUIET_LOGGERS:
        logging.getLogger(name).setLevel(logging.WARNING)
    config = load_feed(Path(lakehouse_root, *FEED_CONFIG_FOLDER.split("/"), f"{feed}.yml"))
    logging.getLogger("workbench").info(
        "workbench %s | feed %s | run %s", workbench.__version__, config.name, pipeline_run_id
    )
    return config, LandingZone(local_root=lakehouse_root)


PLATFORM_CONFIG = "Files/config/platform.yml"  # `deploy` renders this from environments/<env>.yml


def platform(lakehouse_root: Path = LAKEHOUSE_MOUNT) -> PlatformConfig:
    """This environment's runtime settings (dbt job, secret location)."""
    return load_platform(Path(lakehouse_root, *PLATFORM_CONFIG.split("/")))
