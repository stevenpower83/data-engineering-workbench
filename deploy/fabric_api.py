"""Minimal Fabric REST client used by the deploy commands (read paths are side-effect free)."""

from __future__ import annotations

import json
import time
import urllib.error
import urllib.request
from typing import Any

API = "https://api.fabric.microsoft.com/v1"
SCOPE = "https://api.fabric.microsoft.com/.default"
TERMINAL = {"Completed", "Failed", "Cancelled", "Deduped"}


class FabricError(RuntimeError):
    pass


class FabricClient:
    def __init__(self, credential: Any):
        self.credential = credential
        self._token: str | None = None

    def _headers(self) -> dict[str, str]:
        if self._token is None:
            self._token = self.credential.get_token(SCOPE).token
        return {"Authorization": f"Bearer {self._token}", "Content-Type": "application/json"}

    def request(self, method: str, path: str, body: Any = None) -> tuple[Any, dict[str, str]]:
        url = path if path.startswith("http") else f"{API}{path}"
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(url, data=data, method=method, headers=self._headers())
        try:
            with urllib.request.urlopen(req, timeout=60) as response:
                raw = response.read()
                return (json.loads(raw) if raw else None), dict(response.headers)
        except urllib.error.HTTPError as exc:
            detail = exc.read().decode(errors="replace")[:500]
            raise FabricError(f"{method} {path} -> HTTP {exc.code}: {detail}") from None
        except urllib.error.URLError as exc:
            raise FabricError(f"{method} {path} -> network error: {exc.reason}") from None

    def get(self, path: str) -> Any:
        return self.request("GET", path)[0]

    def list_all(self, path: str) -> list[dict]:
        items, url = [], path
        while url:
            page = self.get(url)
            items += page.get("value", [])
            token = page.get("continuationToken")
            url = f"{path}{'&' if '?' in path else '?'}continuationToken={token}" if token else ""
        return items

    # --- workspace and items -------------------------------------------------------------
    def workspace_id(self, name: str) -> str | None:
        matches = [w["id"] for w in self.list_all("/workspaces") if w["displayName"] == name]
        if len(matches) > 1:
            raise FabricError(f"more than one workspace named {name!r}")
        return matches[0] if matches else None

    def workspace(self, workspace_id: str) -> dict:
        return self.get(f"/workspaces/{workspace_id}")

    def create_workspace(self, name: str, capacity_id: str) -> str:
        created, _ = self.request("POST", "/workspaces", {"displayName": name, "capacityId": capacity_id})
        return created["id"]

    def capacities(self) -> list[dict]:
        return self.list_all("/capacities")

    def items(self, workspace_id: str) -> list[dict]:
        return self.list_all(f"/workspaces/{workspace_id}/items")

    def item_id(self, workspace_id: str, name: str, item_type: str) -> str | None:
        for item in self.items(workspace_id):
            if item["displayName"] == name and item["type"] == item_type:
                return item["id"]
        return None

    # --- Spark settings ---------------------------------------------------------------------
    def spark_settings(self, workspace_id: str) -> dict:
        return self.get(f"/workspaces/{workspace_id}/spark/settings")

    def enable_pipeline_high_concurrency(self, workspace_id: str) -> None:
        self.request(
            "PATCH",
            f"/workspaces/{workspace_id}/spark/settings",
            {"highConcurrency": {"notebookPipelineRunEnabled": True}},
        )

    # --- pipeline runs ----------------------------------------------------------------------
    def run_pipeline(
        self, workspace_id: str, pipeline_id: str, parameters: dict, timeout_s: int = 1800, poll_s: int = 15
    ) -> dict:
        _, headers = self.request(
            "POST",
            f"/workspaces/{workspace_id}/items/{pipeline_id}/jobs/instances?jobType=Pipeline",
            {"executionData": {"parameters": parameters}},
        )
        location = headers.get("Location") or headers.get("location")
        if not location:
            raise FabricError("pipeline run accepted but no job location returned")
        # Poll through the public API by job id rather than following the returned URL,
        # which isn't guaranteed to be reachable from every client.
        job_id = location.rstrip("/").rsplit("/", 1)[-1]
        return self.wait_for_job(workspace_id, pipeline_id, job_id, timeout_s, poll_s)

    def wait_for_job(
        self, workspace_id: str, item_id: str, job_id: str, timeout_s: int = 1800, poll_s: int = 15
    ) -> dict:
        deadline = time.monotonic() + timeout_s
        while True:
            job = self.get(f"/workspaces/{workspace_id}/items/{item_id}/jobs/instances/{job_id}")
            if job.get("status") in TERMINAL:
                return job
            if time.monotonic() > deadline:
                raise FabricError(f"pipeline run still {job.get('status')} after {timeout_s}s")
            time.sleep(poll_s)

    def activity_runs(self, workspace_id: str, run_id: str, after: str, before: str) -> list[dict]:
        body = {
            "filters": [],
            "orderBy": [{"orderBy": "ActivityRunStart", "order": "ASC"}],
            "lastUpdatedAfter": after,
            "lastUpdatedBefore": before,
        }
        result, _ = self.request(
            "POST", f"/workspaces/{workspace_id}/datapipelines/pipelineruns/{run_id}/queryactivityruns", body
        )
        return result.get("value", [])
