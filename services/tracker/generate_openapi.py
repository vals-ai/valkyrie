from copy import deepcopy
import json
from pathlib import Path
from typing import Any

from main import app

OPENAPI_PATH = Path(__file__).with_name("openapi.json")
BEARER_OR_API_KEY: list[dict[str, list[str]]] = [{"BearerAuth": []}, {"ApiKeyAuth": []}]
BEARER_ONLY: list[dict[str, list[str]]] = [{"BearerAuth": []}]
REMOTE_GRADER_WORKER_KEY: list[dict[str, list[str]]] = [{"RemoteGraderWorkerKeyAuth": []}]


def build_openapi() -> dict[str, Any]:
    schema = deepcopy(app.openapi())
    schema["components"]["securitySchemes"] = {
        "BearerAuth": {
            "type": "http",
            "scheme": "bearer",
            "bearerFormat": "JWT",
        },
        "ApiKeyAuth": {
            "type": "apiKey",
            "in": "header",
            "name": "x-api-key",
        },
        "RemoteGraderWorkerKeyAuth": {
            "type": "apiKey",
            "in": "header",
            "name": "X-Remote-Grader-Worker-Key",
        },
    }

    schema["security"] = BEARER_OR_API_KEY
    for operation in schema["paths"]["/raw-key-links"].values():
        operation["security"] = BEARER_ONLY
    schema["paths"]["/health"]["get"]["security"] = []
    schema["paths"]["/health/ready"]["get"]["security"] = []
    schema["paths"]["/auth/cli"]["get"]["security"] = []
    schema["paths"]["/.well-known/openid-configuration"]["get"]["security"] = []
    schema["paths"]["/.well-known/jwks.json"]["get"]["security"] = []
    for path, methods in schema["paths"].items():
        if path == "/projects/{handle}/gateway-session" or path.startswith(
            (
                "/orgs",
                "/access-keys",
                "/admin",
                "/budget/models",
                "/key-requests",
                "/gateway-services",
                "/projects/by-id/{project_id}/key-requests",
                "/projects/by-id/{project_id}/keys",
                "/projects/by-id/{project_id}/personal-keys",
                "/projects/by-id/{project_id}/service-keys",
            )
        ):
            for operation in methods.values():
                operation["security"] = BEARER_ONLY
    for path in (
        "/remote-grader/registrations",
        "/remote-grader/registrations/{registration_id}/lease",
        "/remote-grader/registrations/{registration_id}/stop",
    ):
        schema["paths"][path]["post"]["security"] = REMOTE_GRADER_WORKER_KEY
    return schema


if __name__ == "__main__":
    OPENAPI_PATH.write_text(json.dumps(build_openapi(), indent=2) + "\n")
