import hashlib
import hmac
from pathlib import Path

from fastapi import HTTPException
from pydantic import BaseModel, ConfigDict, Field


class SelfHostedKey(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: str = Field(min_length=1)
    sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    email: str = Field(min_length=3)
    read_only: bool = False


class SelfHostedKeys(BaseModel):
    model_config = ConfigDict(extra="forbid")

    organization: str = Field(min_length=1)
    keys: list[SelfHostedKey]

    def authenticate(self, token: str, requested_tenant: str | None) -> SelfHostedKey:
        if len(token) < 32:
            raise HTTPException(status_code=401, detail="Invalid API key")
        digest = hashlib.sha256(token.encode()).hexdigest()
        key = next((key for key in self.keys if hmac.compare_digest(key.sha256, digest)), None)
        if key is None:
            raise HTTPException(status_code=401, detail="Invalid API key")
        if requested_tenant is not None and requested_tenant != self.organization:
            raise HTTPException(status_code=403, detail="This key cannot access the requested organization")
        return key


def load_self_hosted_keys(path: str) -> SelfHostedKeys:
    return SelfHostedKeys.model_validate_json(Path(path).read_bytes())
