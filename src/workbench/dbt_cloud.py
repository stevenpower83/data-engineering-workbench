"""Trigger a dbt Cloud job and wait for its result (dbt Cloud Administrative API v2).

Used by the pipeline's "Transform (dbt)" step: ingestion hands over to dbt, and the
run's outcome (and failing step) flows back into the pipeline run's evidence.
"""

from __future__ import annotations

import json
import logging
import re
import time
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from typing import Any

log = logging.getLogger(__name__)

SUCCESS, ERROR, CANCELLED = 10, 20, 30
_TERMINAL = {SUCCESS, ERROR, CANCELLED}


class DbtCloudError(RuntimeError):
    pass


@dataclass(frozen=True)
class RunResult:
    run_id: int
    status: str
    succeeded: bool
    duration: str
    url: str
    steps: list[dict] = field(default_factory=list)


def normalise_host(host: str) -> str:
    """Accept `ab123.us1.dbt.com`, `https://ab123.us1.dbt.com/` or similar."""
    return re.sub(r"^https?://", "", host.strip()).strip("/")


class DbtCloudClient:
    def __init__(self, host: str, account_id: int | str, token: str):
        self.host = normalise_host(host)
        self.account_id = int(account_id)
        self._token = token

    def _call(self, method: str, path: str, body: Any = None, attempts: int = 4) -> Any:
        url = f"https://{self.host}/api/v2/accounts/{self.account_id}{path}"
        data = json.dumps(body).encode() if body is not None else None
        for attempt in range(1, attempts + 1):
            req = urllib.request.Request(
                url,
                data=data,
                method=method,
                headers={
                    "Authorization": f"Token {self._token}",
                    "Accept": "application/json",
                    "Content-Type": "application/json",
                },
            )
            try:
                with urllib.request.urlopen(req, timeout=60) as response:
                    return json.load(response).get("data")
            except urllib.error.HTTPError as exc:
                retryable = exc.code in (429, 500, 502, 503, 504) and method == "GET"
                if retryable and attempt < attempts:
                    time.sleep(2**attempt)
                    continue
                detail = exc.read().decode(errors="replace")[:300].replace(self._token, "<token>")
                raise DbtCloudError(f"{method} {path} -> HTTP {exc.code}: {detail}") from None
            except urllib.error.URLError as exc:
                if method == "GET" and attempt < attempts:
                    time.sleep(2**attempt)
                    continue
                raise DbtCloudError(f"{method} {path} -> network error: {exc.reason}") from None
        raise AssertionError("unreachable")

    def trigger_job(self, job_id: int, cause: str) -> int:
        run = self._call("POST", f"/jobs/{job_id}/run/", {"cause": cause[:255]})
        return int(run["id"])

    def wait_for_run(self, run_id: int, timeout_s: int = 3600, poll_s: int = 15) -> RunResult:
        deadline = time.monotonic() + timeout_s
        while True:
            run = self._call("GET", f'/runs/{run_id}/?include_related=["run_steps"]')
            if run.get("status") in _TERMINAL:
                steps = [
                    {"name": s.get("name"), "status": s.get("status_humanized")} for s in run.get("run_steps") or []
                ]
                return RunResult(
                    run_id=run_id,
                    status=run.get("status_humanized") or str(run.get("status")),
                    succeeded=run.get("status") == SUCCESS,
                    duration=run.get("duration_humanized") or "",
                    url=run.get("href") or "",
                    steps=steps,
                )
            if time.monotonic() > deadline:
                raise DbtCloudError(f"dbt run {run_id} still running after {timeout_s}s")
            time.sleep(poll_s)

    def run_job(self, job_id: int, cause: str, timeout_s: int = 3600) -> RunResult:
        run_id = self.trigger_job(job_id, cause)
        log.info("dbt job %s started: run %s", job_id, run_id)
        result = self.wait_for_run(run_id, timeout_s=timeout_s)
        log.info("dbt run %s finished: %s in %s", run_id, result.status, result.duration)
        return result
