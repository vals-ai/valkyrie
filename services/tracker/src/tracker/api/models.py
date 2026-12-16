from __future__ import annotations

import httpx
from cachetools import TTLCache
from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field

from tracker import config
from tracker.auth.identity import get_current_org
from tracker.clients.projects import ProjectServiceUnavailableError, project_service
from tracker.database.models import Org
from tracker.types import ErrorMessage

router = APIRouter()

MODEL_CATALOG_TTL_SECONDS = 300.0
_model_catalog_cache: TTLCache[bool, tuple[tuple[str, ...], dict[str, str]]] = TTLCache(
    maxsize=4, ttl=MODEL_CATALOG_TTL_SECONDS
)


def clear_model_catalog_cache() -> None:
    _model_catalog_cache.clear()


class ModelsResponse(BaseModel):
    models: list[str]
    labels: dict[str, str] = Field(default_factory=dict)


@router.get(
    "/models",
    response_model=ModelsResponse,
    description="List available model IDs and display labels from the public catalog for the New Run picker. Internal models are included only for `vals.ai` in `dev`.",
    responses={503: {"model": ErrorMessage, "description": "The model catalog service is unavailable."}},
)
def get_models(org: Org = Depends(get_current_org)) -> ModelsResponse:
    include_internal = config.VALKYRIE_STAGE.strip().lower() == "dev" and org.name == "vals.ai"
    cached = _model_catalog_cache.get(include_internal)
    if cached is not None:
        return ModelsResponse(models=list(cached[0]), labels=dict(cached[1]))
    try:
        models, labels = project_service().models(include_internal=include_internal)
    except (KeyError, ValueError, ProjectServiceUnavailableError, httpx.HTTPError):
        raise HTTPException(status_code=503, detail="Model catalog is unavailable") from None
    _model_catalog_cache[include_internal] = (tuple(models), dict(labels))
    return ModelsResponse(models=models, labels=labels)
