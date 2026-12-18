"""uv run python -m deploy <command> [--env NAME] [--feed NAME]"""

from __future__ import annotations

import argparse
import sys

from deploy import commands
from deploy.fabric_api import FabricError
from workbench.config import ConfigError

COMMANDS = {
    "validate": (commands.cmd_validate, "check repository rules offline (no sign-in needed)"),
    "doctor": (commands.cmd_doctor, "check tools, sign-in, workspace, capacity and settings (read-only)"),
    "plan": (commands.cmd_plan, "show what deploy would create or update (read-only)"),
    "bootstrap": (commands.cmd_bootstrap, "create the workspace if missing and apply workspace settings"),
    "deploy": (commands.cmd_deploy, "build the library, publish Fabric items and upload feed metadata"),
    "run": (
        commands.cmd_run,
        "run one feed (pl_ingest_feed), or all scheduled feeds (pl_run_feeds), and print the evidence",
    ),
    "verify": (
        commands.cmd_verify,
        "run one feed end to end, then check the control tables and bronze agree with the run",
    ),
    "status": (commands.cmd_status, "show recent pipeline runs with activities and evidence (read-only)"),
}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m deploy", description="Workbench deployment CLI")
    sub = parser.add_subparsers(dest="command", required=True)
    for name, (_, help_text) in COMMANDS.items():
        p = sub.add_parser(name, help=help_text, description=help_text)
        if name != "validate":
            p.add_argument("--env", default="lab", help="environment file in environments/ (default: lab)")
        if name == "deploy":
            p.add_argument(
                "--config-only",
                action="store_true",
                help="only upload feed metadata and platform settings (no item publish)",
            )
        if name == "status":
            p.add_argument("--last", type=int, default=3, help="number of recent runs (default: 3)")
            p.add_argument(
                "--scheduled",
                action="store_true",
                help="show pl_run_feeds runs (all feeds) instead of single-feed runs",
            )
            p.add_argument("--json", action="store_true", help="print the runs, activities and evidence as JSON")
        if name == "verify":
            p.add_argument("--feed", required=True, help="feed name (a file in feeds/)")
        if name == "run":
            p.add_argument(
                "--feed", help="feed name (a file in feeds/); omit to run pl_run_feeds (the scheduled feeds)"
            )
            p.add_argument(
                "--expect",
                choices=["landed", "loaded", "skipped", "resumed", "resume_downstream"],
                help="fail unless the run ends with this outcome",
            )
    args = parser.parse_args(argv)
    try:
        return COMMANDS[args.command][0](args)
    except (ConfigError, FabricError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
