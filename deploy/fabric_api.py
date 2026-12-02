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
RETRY_ATTEMPTS = 5
RETRYABLE_STATUS = {429, 500, 502, 503, 504}


def backoff(attempt: int) -> float:
    """Exponential backoff: 2, 4, 8, 16 seconds (capped at 30)."""
    return float(min(2**attempt, 30))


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

    def request(
        self, method: str, path: str, body: Any = None, *, attempts: int | None = None
    ) -> tuple[Any, dict[str, str]]:
        """Send a request. GETs are retried on transient failures; other methods are not,
        because retrying a POST (such as starting a pipeline) could repeat its effect."""
        url = path if path.startswith("http") else f"{API}{path}"
        data = json.dumps(body).encode() if body is not None else None
        tries = attempts if attempts is not None else (RETRY_ATTEMPTS if method == "GET" else 1)
        for attempt in range(1, tries + 1):
            req = urllib.request.Request(url, data=data, method=method, headers=self._headers())
            try:
                with urllib.request.urlopen(req, timeout=60) as response:
                    raw = response.read()
                    return (json.loads(raw) if raw else None), dict(response.headers)
            except urllib.error.HTTPError as exc:
                detail = exc.read().decode(errors="replace")[:500]
                if exc.code in RETRYABLE_STATUS and attempt < tries:
                    retry_after = exc.headers.get("Retry-After", "")
                    time.sleep(int(retry_after) if retry_after.isdigit() else backoff(attempt))
                    continue
                raise FabricError(f"{method} {path} -> HTTP {exc.code}: {detail}") from None
            except urllib.error.URLError as exc:
                if attempt < tries:
                    time.sleep(backoff(attempt))
                    continue
                raise FabricError(f"{method} {path} -> network error after {tries} attempt(s): {exc.reason}") from None
        raise AssertionError("unreachable")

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

    def schedules(self, workspace_id: str, item_id: str, job_type: str = "Pipeline") -> list[dict]:
        return self.list_all(f"/workspaces/{workspace_id}/items/{item_id}/jobs/{job_type}/schedules")

    def put_schedule(self, workspace_id: str, item_id: str, body: dict, job_type: str = "Pipeline") -> str:
        """Create the item's schedule, or update the first existing one (so redeploys don't add more)."""
        base = f"/workspaces/{workspace_id}/items/{item_id}/jobs/{job_type}/schedules"
        existing = self.schedules(workspace_id, item_id, job_type)
        if existing:
            self.request("PATCH", f"{base}/{existing[0]['id']}", body)
            return "updated"
        self.request("POST", base, body)
        return "created"

    def job_runs(self, workspace_id: str, item_id: str) -> list[dict]:
        """Job instances for an item, newest first."""
        runs = self.list_all(f"/workspaces/{workspace_id}/items/{item_id}/jobs/instances")
        return sorted(runs, key=lambda r: r.get("startTimeUtc") or "", reverse=True)

    def activity_runs(self, workspace_id: str, run_id: str, after: str, before: str) -> list[dict]:
        body = {
            "filters": [],
            "orderBy": [{"orderBy": "ActivityRunStart", "order": "ASC"}],
            "lastUpdatedAfter": after,
            "lastUpdatedBefore": before,
        }
        result, _ = self.request(
            "POST",
            f"/workspaces/{workspace_id}/datapipelines/pipelineruns/{run_id}/queryactivityruns",
            body,
            attempts=RETRY_ATTEMPTS,  # a read-only query, safe to retry
        )
        return result.get("value", [])
