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

_HERO_ID = "valkyrie-hero"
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
                f"{who} has saved you a place in {organization}.\n"
                "Accept your invitation, and the adventure begins.\n"
                "\n"
                f"Accept your invitation (sign in with {email}):\n"
                f"{link}\n"
                "\n"
                "Prefer the command line? The same journey takes two steps in your terminal.\n"
                "\n"
                f"  1. Sign in with {email}\n"
                "     valkyrie login\n"
                "  2. Join the team\n"
                f"     valkyrie org accept {organization}\n"
                "\n"
                f"The invitation expires in {days} days.\n"
                "\n"
                "Valkyrie by Vals AI\n"
            ),
            html=Template(_RESOURCES.joinpath("email.html").read_text()).substitute(
                who=escape(who),
                organization=escape(organization),
                email=escape(email),
                link=escape(link),
                days=days,
                hero_id=_HERO_ID,
            ),
            jpeg_images={_HERO_ID: _RESOURCES.joinpath("hero.jpg").read_bytes()},
        )
    except (BotoCoreError, ClientError) as error:
        logger.warning("Failed to email the invitation to %s: %s", organization, error)
        capture_exception(error)
