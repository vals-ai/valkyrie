from fastapi import HTTPException

from tracker.database.models import AgentLibraryEntry, BenchmarkDefinition, Dataset


def require_mutable(resource: AgentLibraryEntry | BenchmarkDefinition | Dataset | None) -> None:
    if resource is not None and resource.builtin_key is not None:
        raise HTTPException(
            status_code=409, detail="Built-in resources are read-only. Create your own copy to make changes."
        )
