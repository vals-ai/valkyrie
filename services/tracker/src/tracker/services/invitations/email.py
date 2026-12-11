from __future__ import annotations

from html import escape
from importlib.resources import files
from string import Template
from urllib.parse import quote

from botocore.exceptions import BotoCoreError, ClientError

from tracker import config
from tracker.clients.email import send_email
from tracker.logging import get_logger
from tracker.observability.sentry import capture_exception
from tracker.repositories.organization_invite import INVITATION_LIFETIME

logger = get_logger(__name__)

_RESOURCES = files("tracker.services.invitations")


def email_invitation(organization: str, email: str, inviter: str | None) -> None:
    if not (config.INVITE_EMAIL_SENDER and config.PLATFORM_URL):
        return
    who = inviter or "An admin"
    link = f"{config.PLATFORM_URL}/?invitation={quote(organization, safe='')}"
    days = INVITATION_LIFETIME.days
    try:
        send_email(
            sender=f"Valkyrie <{config.INVITE_EMAIL_SENDER}>",
            recipient=email,
            subject=f"{who} invited you to join {organization} on Valkyrie",
            text=(
                f"Join {organization} on Valkyrie\n"
                "\n"
                f"{who} invited you to join {organization}. Sign in with {email} to accept.\n"
                f"The invitation expires in {days} days.\n"
                "\n"
                f"Accept invitation: {link}\n"
                "\n"
                f"Using the CLI? Sign in with `valkyrie login`, then run `valkyrie org accept {organization}`.\n"
                "\n"
                "Valkyrie by Vals AI\n"
            ),
            html=Template(_RESOURCES.joinpath("email.html").read_text()).substitute(
                who=escape(who),
                organization=escape(organization),
                email=escape(email),
                link=escape(link),
                platform_url=escape(config.PLATFORM_URL),
                days=days,
            ),
        )
    except (BotoCoreError, ClientError) as error:
        logger.warning("Failed to email the invitation to %s: %s", organization, error)
        capture_exception(error)
