"""Deploy the workbench to a Fabric workspace.

    1. Build the `workbench` wheel and stage it as an Environment custom library.
    2. Publish item definitions in fabric/ with fabric-cicd (IDs resolved via fabric/parameter.yml).
    3. Upload feed metadata (feeds/*.yml) to lh_bronze Files/config/feeds/.

Usage (PowerShell):
    $env:FABRIC_WORKSPACE = '<workspace name>'
    uv run --group deploy python deploy/deploy_fabric.py

Authentication: Azure CLI (`az login`) locally; in CI, swap AzureCliCredential for a
service principal credential. The identity needs Contributor (or higher) on the workspace.
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import shutil
import subprocess
import urllib.request
from pathlib import Path

from azure.identity import AzureCliCredential

REPO = Path(__file__).resolve().parents[1]
FABRIC_DIR = REPO / "fabric"
LIBRARY_DIR = FABRIC_DIR / "env_workbench.Environment" / "Libraries" / "CustomLibraries"
ITEM_TYPES = ["Lakehouse", "Environment", "Notebook", "DataPipeline"]
FABRIC_API = "https://api.fabric.microsoft.com/v1"
ONELAKE = "https://onelake.dfs.fabric.microsoft.com"

log = logging.getLogger("deploy")


def build_wheel() -> Path:
    dist = REPO / "dist"
    shutil.rmtree(dist, ignore_errors=True)
    subprocess.run(["uv", "build", "--wheel", "--out-dir", str(dist)], cwd=REPO, check=True)
    (wheel,) = dist.glob("de_workbench-*.whl")
    shutil.rmtree(LIBRARY_DIR, ignore_errors=True)
    LIBRARY_DIR.mkdir(parents=True)
    shutil.copy2(wheel, LIBRARY_DIR / wheel.name)
    log.info("staged %s as an Environment custom library", wheel.name)
    return wheel


def workspace_id(credential, name: str) -> str:
    token = credential.get_token("https://api.fabric.microsoft.com/.default").token
    request = urllib.request.Request(f"{FABRIC_API}/workspaces",
                                     headers={"Authorization": f"Bearer {token}"})
    with urllib.request.urlopen(request) as response:
        workspaces = json.load(response)["value"]
    matches = [w["id"] for w in workspaces if w["displayName"] == name]
    if len(matches) != 1:
        raise SystemExit(f"expected one workspace named {name!r}, found {len(matches)}")
    return matches[0]


def publish_items(credential, ws_id: str, environment: str) -> None:
    from fabric_cicd import FabricWorkspace, publish_all_items

    workspace = FabricWorkspace(
        workspace_id=ws_id,
        environment=environment,
        repository_directory=str(FABRIC_DIR),
        item_type_in_scope=ITEM_TYPES,
        token_credential=credential,
    )
    publish_all_items(workspace)


def upload_feeds(credential, workspace_name: str) -> None:
    from azure.storage.filedatalake import DataLakeServiceClient

    filesystem = DataLakeServiceClient(ONELAKE, credential=credential) \
        .get_file_system_client(workspace_name)
    for feed in sorted((REPO / "feeds").glob("*.yml")):
        target = f"lh_bronze.Lakehouse/Files/config/feeds/{feed.name}"
        filesystem.get_file_client(target).upload_data(feed.read_bytes(), overwrite=True)
        log.info("uploaded %s", target)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--workspace", default=os.environ.get("FABRIC_WORKSPACE"),
                        help="target workspace name (default: $FABRIC_WORKSPACE)")
    parser.add_argument("--environment", default="LAB", help="parameter.yml environment key")
    parser.add_argument("--skip-items", action="store_true", help="only upload feed metadata")
    args = parser.parse_args()
    if not args.workspace:
        parser.error("set --workspace or $FABRIC_WORKSPACE")

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s",
                        datefmt="%H:%M:%S")
    credential = AzureCliCredential()
    ws_id = workspace_id(credential, args.workspace)
    if not args.skip_items:
        build_wheel()
        publish_items(credential, ws_id, args.environment)
    upload_feeds(credential, args.workspace)
    log.info("deploy complete")


if __name__ == "__main__":
    main()
