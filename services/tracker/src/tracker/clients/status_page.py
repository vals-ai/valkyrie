from typing import Any, Literal

import httpx

from tracker import config

STATUS_PAGE_TIMEOUT = httpx.Timeout(10, connect=3)
RECENT_REPORTS = 50
MONITORS_PER_PAGE = 250

ResourceStatus = Literal["resolved", "degraded", "downtime"]


class StatusPageUnavailableError(Exception):
    pass


def status_page_transport() -> httpx.BaseTransport:
    return httpx.HTTPTransport()


def _request(
    method: str, path: str, body: dict[str, Any] | None = None, params: dict[str, int] | None = None
) -> dict[str, Any]:
    if config.STATUS_PAGE_API_TOKEN is None:
        raise StatusPageUnavailableError("Incident posting is not configured on this Tracker.")
    with httpx.Client(
        base_url=config.STATUS_PAGE_API_URL,
        headers={"Authorization": f"Bearer {config.STATUS_PAGE_API_TOKEN}"},
        timeout=STATUS_PAGE_TIMEOUT,
        transport=status_page_transport(),
    ) as client:
        try:
            response = client.request(method, path, json=body, params=params)
        except httpx.TransportError as error:
            raise StatusPageUnavailableError(f"status.vals.ai is unreachable: {error!r}") from error
    if response.status_code >= 400:
        raise StatusPageUnavailableError(f"status.vals.ai rejected {method} {path} with {response.status_code}.")
    return response.json()


def _page(path: str) -> str:
    return f"/status-pages/{config.STATUS_PAGE_ID}{path}"


def list_resources() -> list[dict[str, Any]]:
    return _request("GET", _page("/resources"))["data"]


def list_monitors() -> list[dict[str, Any]]:
    monitors: list[dict[str, Any]] = []
    page = 1
    while True:
        body = _request("GET", "/monitors", params={"per_page": MONITORS_PER_PAGE, "page": page})
        monitors.extend(body["data"])
        if not body.get("pagination", {}).get("next"):
            return monitors
        page += 1


def list_reports() -> list[dict[str, Any]]:
    first = _request("GET", _page("/status-reports"), params={"per_page": RECENT_REPORTS})
    last = int(httpx.URL(first["pagination"].get("last") or "?page=1").params.get("page", "1"))
    if last <= 1:
        return first["data"]
    pages = [
        _request("GET", _page("/status-reports"), params={"per_page": RECENT_REPORTS, "page": page})
        for page in (last - 1, last)
    ]
    return [report for page in pages for report in page["data"]]


def list_updates(report_id: str) -> list[dict[str, Any]]:
    return _request("GET", _page(f"/status-reports/{report_id}/status-updates"))["data"]


def create_report(title: str, message: str, affected: list[dict[str, str]], notify: bool) -> dict[str, Any]:
    body = {
        "title": title,
        "message": message,
        "report_type": "manual",
        "affected_resources": affected,
        "notify_subscribers": notify,
    }
    return _request("POST", _page("/status-reports"), body)["data"]


def add_update(report_id: str, message: str, affected: list[dict[str, str]], notify: bool) -> dict[str, Any]:
    body = {"message": message, "affected_resources": affected, "notify_subscribers": notify}
    return _request("POST", _page(f"/status-reports/{report_id}/status-updates"), body)["data"]
