import os
import re

import click

from valkyrie.cli.display import command, details, done, emit, format_table, json_option, warn
from valkyrie.cli.tracker_profiles import TrackerProfiles, checked_url


def _name(ctx: click.Context, param: click.Parameter, value: str) -> str:
    if not re.fullmatch(r"[a-z0-9][a-z0-9-]{0,62}", value):
        raise click.BadParameter("use lowercase letters, digits, and hyphens, starting with a letter or digit.")
    return value


def _url(ctx: click.Context, param: click.Parameter, value: str) -> str:
    return checked_url(value)


@click.group(help="Save Valkyrie URLs as named profiles and choose the one commands use by default.")
def profile() -> None:
    pass


@profile.command("list", help="List saved profiles, marking the default and those you are signed in to.")
@json_option()
def profile_list(output_format: str) -> None:
    from valkyrie.sdk import LoginSession

    profiles = TrackerProfiles.load()
    rows = [
        {"name": name, "url": url, "default": name == profiles.default, "logged_in": LoginSession.load(url) is not None}
        for name, url in profiles.trackers.items()
    ]
    if emit(rows, output_format):
        return
    format_table(
        [
            {
                "Name": str(row["name"]),
                "URL": str(row["url"]),
                "Default": "yes" if row["default"] else "",
                "Logged in": "yes" if row["logged_in"] else "",
            }
            for row in rows
        ],
        ["Name", "URL", "Default", "Logged in"],
        item_name="profile",
    )


def _warn_overrides(name: str) -> None:
    if variable := click.get_current_context().meta.get("tracker_env"):
        warn(f"{variable} is set and wins over the default. Unset it to use {name}.")
    if os.environ.get("VALKYRIE_API_KEY", "").strip():
        warn(f"VALKYRIE_API_KEY is set, so requests to {name} send that key instead of your login.")


@profile.command("add", help="Save a Valkyrie URL as a named profile.")
@click.argument("name", callback=_name)
@click.argument("url", callback=_url)
@click.option("--use", "make_default", is_flag=True, help="Also make it the default profile.")
@json_option()
def profile_add(name: str, url: str, make_default: bool, output_format: str) -> None:
    profiles = TrackerProfiles.load()
    profiles.add(name, url)
    if make_default:
        profiles.use(name)
        _warn_overrides(name)
    if emit({"name": name, "url": url, "default": make_default}, output_format):
        return
    if not make_default:
        done(f"Profile {name} saved at {url}.")
        details("", [], [("Make it the default", command("profile", "use", name))], err=True)
        return
    done(f"Profile {name} saved at {url}. Commands now use it by default.")
    ctx = click.get_current_context()
    if ctx.meta.get("tracker") or ctx.meta.get("tracker_env"):
        ctx.meta["tracker"] = name
    details("", [], [("Sign in", command("login"))], err=True)


@profile.command("use", help="Make a saved profile the default for later commands.")
@click.argument("name")
@json_option()
def profile_use(name: str, output_format: str) -> None:
    url = TrackerProfiles.load().use(name)
    _warn_overrides(name)
    if emit({"name": name, "url": url}, output_format):
        return
    done(f"Commands now use {name} at {url} by default.")


@profile.command("remove", help="Remove a saved profile and forget its login.")
@click.argument("name")
@json_option()
def profile_remove(name: str, output_format: str) -> None:
    from valkyrie.sdk import LoginSession

    url = TrackerProfiles.load().remove(name)
    LoginSession.forget(url)
    if emit({"name": name, "url": url}, output_format):
        return
    done(f"Profile {name} at {url} removed.")
