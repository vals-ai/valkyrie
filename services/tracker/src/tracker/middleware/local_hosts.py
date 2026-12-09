import os
from ipaddress import IPv4Address
from typing import TYPE_CHECKING

from starlette.datastructures import Headers
from starlette.middleware.trustedhost import TrustedHostMiddleware

from tracker.local import config as local_config

if TYPE_CHECKING:
    from starlette.types import ASGIApp, Receive, Scope, Send

LOCAL_ALLOWED_HOSTS = ["127.0.0.1", "localhost"]


class LocalTrustedHostMiddleware:
    def __init__(self, app: "ASGIApp"):
        self.app = app
        self.private_hostname = os.environ.get("TRACKER_PRIVATE_HOSTNAME")
        self.trusted = TrustedHostMiddleware(
            app, allowed_hosts=[*LOCAL_ALLOWED_HOSTS, *([self.private_hostname] if self.private_hostname else [])]
        )

    async def __call__(self, scope: "Scope", receive: "Receive", send: "Send") -> None:
        if local_config.resources is None:
            await self.app(scope, receive, send)
            return
        if (
            self.private_hostname
            and scope["type"] == "http"
            and scope["method"] == "GET"
            and scope["path"] == "/health"
        ):
            host = Headers(scope=scope).get("host", "").partition(":")[0]
            try:
                IPv4Address(host)
            except ValueError:
                pass
            else:
                await self.app(scope, receive, send)
                return
        await self.trusted(scope, receive, send)
