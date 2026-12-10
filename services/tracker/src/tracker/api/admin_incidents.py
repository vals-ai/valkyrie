import logging
from datetime import datetime
from typing import Annotated, Any

from fastapi import APIRouter, HTTPException, Path
from pydantic import BaseModel, Field

from tracker import config
from tracker.api.admin import STAFF_ONLY, StaffLogin
from tracker.clients import status_page
from tracker.clients.status_page import ResourceStatus, StatusPageUnavailableError
from tracker.types import ErrorMessage

router = APIRouter(prefix="/admin/incidents", tags=["admin"])
logger = logging.getLogger(__name__)

SHOWN_INCIDENTS = 10
UNAVAILABLE = {
    "model": ErrorMessage,
    "description": "Incident posting is not configured or status.vals.ai is unavailable.",
}


class IncidentResource(BaseModel):
    resource_id: str
    status: ResourceStatus


class StatusPageResource(BaseModel):
    id: str
    name: str


class Monitor(BaseModel):
    id: str
    name: str
    url: str | None
    status: str
    last_checked_at: datetime | None
    public: bool


class IncidentUpdate(BaseModel):
    id: str
    message: str
    published_at: datetime
    affected: list[IncidentResource]


class Incident(BaseModel):
    id: str
    title: str
    state: str
    starts_at: datetime
    ends_at: datetime | None
    resolved: bool
    affected: list[IncidentResource]
    updates: list[IncidentUpdate]


class AdminIncidentsResponse(BaseModel):
    configured: bool
    resources: list[StatusPageResource]
    incidents: list[Incident]
    monitors: list[Monitor]


class IncidentPost(BaseModel):
    message: str = Field(min_length=1, max_length=2000, description="Public text shown on status.vals.ai.")
    affected: list[IncidentResource] = Field(min_length=1, description="Status page services and their new states.")
    notify: bool = Field(default=True, description="Whether status page subscribers are notified.")


class IncidentCreate(IncidentPost):
    title: str = Field(min_length=1, max_length=120, description="Public incident title.")


def _affected(items: list[dict[str, Any]] | None) -> list[IncidentResource]:
    return [
        IncidentResource(resource_id=str(item["status_page_resource_id"]), status=item["status"])
        for item in items or []
        if item.get("status") in ("resolved", "degraded", "downtime")
    ]


def _incident(report: dict[str, Any], updates: list[dict[str, Any]]) -> Incident:
    attributes = report["attributes"]
    affected = _affected(attributes.get("affected_resources"))
    return Incident(
        id=str(report["id"]),
        title=attributes["title"],
        state=attributes.get("aggregate_state") or "unknown",
        starts_at=attributes["starts_at"],
        ends_at=attributes.get("ends_at"),
        resolved=attributes.get("aggregate_state") == "resolved" or all(item.status == "resolved" for item in affected),
        affected=affected,
        updates=sorted(
            (
                IncidentUpdate(
                    id=str(update["id"]),
                    message=update["attributes"]["message"],
                    published_at=update["attributes"]["published_at"],
                    affected=_affected(update["attributes"].get("affected_resources")),
                )
                for update in updates
            ),
            key=lambda update: update.published_at,
            reverse=True,
        ),
    )


def _monitor(item: dict[str, Any], shown: set[str]) -> Monitor:
    attributes = item["attributes"]
    return Monitor(
        id=str(item["id"]),
        name=attributes.get("pronounceable_name") or attributes.get("url") or "Monitor",
        url=attributes.get("url"),
        status="paused" if attributes.get("paused") else attributes.get("status") or "unknown",
        last_checked_at=attributes.get("last_checked_at"),
        public=str(item["id"]) in shown,
    )


def _payload(post: IncidentPost) -> list[dict[str, str]]:
    return [{"status_page_resource_id": item.resource_id, "status": item.status} for item in post.affected]


def _report(report_id: str) -> dict[str, Any]:
    report = next((item for item in status_page.list_reports() if str(item["id"]) == report_id), None)
    if report is None:
        raise HTTPException(status_code=404, detail=f"Incident {report_id} was not found.")
    return report


@router.get(
    "",
    response_model=AdminIncidentsResponse,
    responses={404: STAFF_ONLY, 503: UNAVAILABLE},
    description="Return the status.vals.ai services, the most recent incidents with their updates, and every Better Stack monitor.",
)
def list_incidents(_login: StaffLogin) -> AdminIncidentsResponse:
    if config.STATUS_PAGE_API_TOKEN is None:
        return AdminIncidentsResponse(configured=False, resources=[], incidents=[], monitors=[])
    try:
        listed = status_page.list_resources()
        resources = [
            StatusPageResource(id=str(item["id"]), name=item["attributes"].get("public_name") or "Service")
            for item in listed
        ]
        shown = {str(item["attributes"].get("resource_id")) for item in listed}
        monitors = [_monitor(item, shown) for item in status_page.list_monitors()]
        reports = sorted(status_page.list_reports(), key=lambda item: item["attributes"]["starts_at"], reverse=True)
        incidents = [
            _incident(report, status_page.list_updates(str(report["id"]))) for report in reports[:SHOWN_INCIDENTS]
        ]
    except StatusPageUnavailableError as error:
        raise HTTPException(status_code=503, detail=str(error)) from error
    return AdminIncidentsResponse(configured=True, resources=resources, incidents=incidents, monitors=monitors)


@router.post(
    "",
    response_model=Incident,
    status_code=201,
    responses={404: STAFF_ONLY, 503: UNAVAILABLE},
    description="Open a public incident on status.vals.ai for the given services. Subscribers are notified unless `notify` is false.",
)
def create_incident(login: StaffLogin, incident: IncidentCreate) -> Incident:
    try:
        report = status_page.create_report(incident.title, incident.message, _payload(incident), incident.notify)
    except StatusPageUnavailableError as error:
        raise HTTPException(status_code=503, detail=str(error)) from error
    try:
        updates = status_page.list_updates(str(report["id"]))
    except StatusPageUnavailableError:
        updates = []
    logger.info(
        "status_incident_opened", extra={"incident_id": report["id"], "staff_email": login.email if login else None}
    )
    return _incident(report, updates)


@router.post(
    "/{incident_id}/updates",
    response_model=Incident,
    status_code=201,
    responses={404: STAFF_ONLY, 503: UNAVAILABLE},
    description=(
        "Post a public update to an incident on status.vals.ai. "
        "Marking every affected service `resolved` closes the incident."
    ),
)
def post_incident_update(
    login: StaffLogin,
    incident_id: Annotated[str, Path(pattern=r"^\d+$", description="Status report ID on status.vals.ai.")],
    update: IncidentPost,
) -> Incident:
    try:
        report = _report(incident_id)
        posted = status_page.add_update(incident_id, update.message, _payload(update), update.notify)
    except StatusPageUnavailableError as error:
        raise HTTPException(status_code=503, detail=str(error)) from error
    try:
        report = _report(incident_id)
        updates = status_page.list_updates(incident_id)
    except StatusPageUnavailableError:
        updates = [posted]
    logger.info(
        "status_incident_updated", extra={"incident_id": incident_id, "staff_email": login.email if login else None}
    )
    return _incident(report, updates)
