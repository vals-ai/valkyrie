import asyncio
import base64
import json
from collections.abc import Callable
from datetime import datetime, timedelta, timezone

import httpx
import pytest

from valkyrie.sdk import ValkyrieAPIError, ValkyrieClient, ValkyrieConfigError
from valkyrie.sdk.config import ValkyrieConfig

USAGE_URL = "https://usage.test"
START = datetime(2026, 11, 1, 7, tzinfo=timezone.utc)
END = datetime(2026, 12, 1, 8, tzinfo=timezone.utc)


def _jwt(name: str, tracker: str = "bench") -> str:
    claims = base64.urlsafe_b64encode(json.dumps({"env": tracker}).encode()).rstrip(b"=").decode()
    return f"header.{claims}.{name}"


def _token(name: str, lifetime: timedelta) -> httpx.Response:
    expires_at = (datetime.now(timezone.utc) + lifetime).isoformat()
    return httpx.Response(200, json={"token": _jwt(name), "expires_at": expires_at})


@pytest.mark.description(
    "A usage token is reused per project scope and is refreshed once it is within 60 seconds of expiring."
)
async def test_token_is_cached_until_near_expiry(make_client: Callable[..., ValkyrieClient]) -> None:
    lifetimes = iter([timedelta(seconds=30), *[timedelta(minutes=15)] * 3])
    bodies: list[bytes] = []

    def handler(request: httpx.Request) -> httpx.Response:
        bodies.append(request.content)
        return _token(f"t{len(bodies)}", next(lifetimes))

    async with make_client(handler) as client:
        tokens = [(await client.usage.token()).token for _ in range(3)]
        scoped = await client.usage.token(project_ids=["p2", "p1"])
        assert (await client.usage.token(project_ids=["p1", "p2"])).token == scoped.token
        assert (await client.usage.token(project_ids=[])).token == _jwt("t4")

    assert tokens == [_jwt("t1"), _jwt("t2"), _jwt("t2")]
    assert scoped.token == _jwt("t3")
    assert bodies == [b"", b"", b'{"project_ids":["p1","p2"]}', b'{"project_ids":[]}']


@pytest.mark.description("Concurrent calls for the same project scope share one token mint.")
async def test_concurrent_token_calls_share_one_mint(sdk_config: Callable[..., ValkyrieConfig]) -> None:
    mints: list[httpx.Request] = []

    async def handler(request: httpx.Request) -> httpx.Response:
        mints.append(request)
        await asyncio.sleep(0.01)
        return _token(f"t{len(mints)}", timedelta(minutes=15))

    async with ValkyrieClient(sdk_config(), transport=httpx.MockTransport(handler)) as client:
        tokens = await asyncio.gather(*(client.usage.token() for _ in range(5)))

    assert len(mints) == 1
    assert {token.token for token in tokens} == {_jwt("t1")}


@pytest.mark.description(
    "Usage calls POST under the token's Tracker stage with the bearer token, no default `environment` and no Tracker key."
)
async def test_usage_calls_send_the_contract_shape(
    make_client: Callable[..., ValkyrieClient], sdk_config: Callable[..., ValkyrieConfig]
) -> None:
    usage_requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/usage-tokens":
            assert request.headers["X-Api-Key"] == "vals-key"
            return _token("jwt", timedelta(minutes=15))
        usage_requests.append(request)
        if request.url.path.endswith("/views/spend"):
            return httpx.Response(
                200, json={"view": "spend", "tiles": {"total": {"status": 200, "body": {"rows": []}}}}
            )
        return httpx.Response(200, json={"rows": []})

    aggregate = {"range": {"start": "a", "end": "b"}, "groupBy": ["model"], "measures": ["cost"]}
    async with make_client(handler, config=sdk_config(usage_url=f"{USAGE_URL}/")) as client:
        view = await client.usage.view(
            "spend", start=START, end=END, tz="America/Los_Angeles", filters={"includeIgnored": True}
        )
        assert await client.usage.aggregate(aggregate) == {"rows": []}
        assert await client.usage.aggregate({**aggregate, "environment": "prod"}) == {"rows": []}
        assert await client.usage.catalog() == {"rows": []}

    assert view.tiles["total"].status == 200
    assert [(r.method, str(r.url)) for r in usage_requests] == [
        ("POST", f"{USAGE_URL}/bench/views/spend"),
        ("POST", f"{USAGE_URL}/bench/aggregate"),
        ("POST", f"{USAGE_URL}/bench/aggregate"),
        ("POST", f"{USAGE_URL}/bench/catalog"),
    ]
    assert {r.headers["Authorization"] for r in usage_requests} == {f"Bearer {_jwt('jwt')}"}
    assert not any("X-Api-Key" in r.headers for r in usage_requests)
    assert json.loads(usage_requests[0].content) == {
        "range": {"start": "2026-11-01T07:00:00+00:00", "end": "2026-12-01T08:00:00+00:00"},
        "tz": "America/Los_Angeles",
        "filters": {"includeIgnored": True},
    }
    assert json.loads(usage_requests[1].content) == aggregate
    assert json.loads(usage_requests[2].content)["environment"] == "prod"
    assert usage_requests[3].content == b""


@pytest.mark.parametrize("status", [401, 403])
@pytest.mark.description(
    "A rejected Usage call raises `ValkyrieAPIError` carrying the status and the Usage error body."
)
async def test_usage_errors_surface_the_body(
    status: int, make_client: Callable[..., ValkyrieClient], sdk_config: Callable[..., ValkyrieConfig]
) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/usage-tokens":
            return _token("jwt", timedelta(minutes=15))
        return httpx.Response(status, json={"error": "project p9 is outside the token"})

    async with make_client(handler, config=sdk_config(usage_url=USAGE_URL)) as client:
        with pytest.raises(ValkyrieAPIError) as error:
            await client.usage.catalog()

    assert (error.value.status_code, error.value.detail) == (status, {"error": "project p9 is outside the token"})


@pytest.mark.description("A Usage call without a Usage URL raises `ValkyrieConfigError` before any request.")
async def test_usage_requires_a_url(
    make_client: Callable[..., ValkyrieClient], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("VALKYRIE_USAGE_URL", raising=False)

    def handler(request: httpx.Request) -> httpx.Response:
        raise AssertionError(request.url)

    async with make_client(handler) as client:
        with pytest.raises(ValkyrieConfigError, match="VALKYRIE_USAGE_URL"):
            await client.usage.catalog()
