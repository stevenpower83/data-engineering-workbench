"""Fabric platform calls the pipeline needs, using the Fabric REST API.

The token is supplied by the caller: in a Fabric notebook,
`notebookutils.credentials.getToken("pbi")` (accepted by the Fabric REST API);
locally, any credential with the Fabric API scope.
"""

from __future__ import annotations

import json
import logging
import time
import urllib.error
import urllib.request
from typing import Any

API = "https://api.fabric.microsoft.com/v1"
log = logging.getLogger(__name__)


class FabricApiError(RuntimeError):
    pass


def _request(method: str, url: str, token: str, body: Any = None) -> tuple[Any, dict[str, str], int]:
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        url,
        data=data,
        method=method,
        headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=60) as response:
            raw = response.read()
            return (json.loads(raw) if raw else None), dict(response.headers), response.status
    except urllib.error.HTTPError as exc:
        raise FabricApiError(
            f"{method} {url} -> HTTP {exc.code}: {exc.read().decode(errors='replace')[:300]}"
        ) from None


def sql_endpoint_id(token: str, workspace_id: str, lakehouse_id: str, api: str = API) -> str:
    """The SQL analytics endpoint that belongs to a lakehouse."""
    lakehouse, _, _ = _request("GET", f"{api}/workspaces/{workspace_id}/lakehouses/{lakehouse_id}", token)
    endpoint = ((lakehouse or {}).get("properties") or {}).get("sqlEndpointProperties") or {}
    if not endpoint.get("id"):
        raise FabricApiError(f"lakehouse {lakehouse_id} has no SQL endpoint yet")
    return str(endpoint["id"])


def refresh_sql_endpoint(
    token: str, workspace_id: str, endpoint_id: str, api: str = API, timeout_s: int = 600, poll_s: int = 5
) -> dict:
    """Sync the SQL endpoint's metadata with the lakehouse's Delta tables, and wait for it.

    Readers of the SQL endpoint (dbt, reports) can otherwise briefly miss newly written data.
    """
    body, headers, status = _request(
        "POST", f"{api}/workspaces/{workspace_id}/sqlEndpoints/{endpoint_id}/refreshMetadata", token, {}
    )
    if status == 200:
        return {"status": "Succeeded", "tables": len((body or {}).get("value", []))}
    location = headers.get("Location") or headers.get("location")
    if not location:
        raise FabricApiError(f"refresh accepted (HTTP {status}) without an operation location")
    deadline = time.monotonic() + timeout_s
    while True:
        operation, _, _ = _request("GET", location, token)
        state = (operation or {}).get("status")
        if state in ("Succeeded", "Failed", "Cancelled"):
            if state != "Succeeded":
                raise FabricApiError(f"SQL endpoint refresh {state}: {operation}")
            log.info("SQL endpoint metadata refreshed")
            return {"status": state}
        if time.monotonic() > deadline:
            raise FabricApiError(f"SQL endpoint refresh still {state} after {timeout_s}s")
        time.sleep(poll_s)
