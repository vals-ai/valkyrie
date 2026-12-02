from typing import TypeVar

import httpx
from pydantic import BaseModel, ValidationError

_Response = TypeVar("_Response", bound=BaseModel)


class SpendUnavailable(RuntimeError):
    pass


def read_response(response: httpx.Response, model: type[_Response]) -> _Response:
    _ = response.raise_for_status()
    try:
        return model.model_validate_json(response.content)
    except ValidationError as error:
        raise SpendUnavailable("Invalid spend source response") from error
