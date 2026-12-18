import click


@click.command(help="Browse runs, tasks and logs in a terminal UI.")
@click.option("--fake", is_flag=True, help="Use built-in sample data instead of the tracker.")
def tui(fake: bool) -> None:
    from valkyrie.cli.tracker_profiles import TrackerProfiles
    from valkyrie.sdk import ValkyrieConfig
    from valkyrie.sdk.errors import ValkyrieConfigError
    from valkyrie.tui.app import ValkyrieApp
    from valkyrie.tui.fake import FakeSource
    from valkyrie.tui.source import RunSource, TrackerSwitcher

    source: RunSource
    switcher = None
    if fake:
        source = FakeSource()
    else:
        url = ValkyrieConfig().url
        profiles = TrackerProfiles.load().trackers
        meta = click.get_current_context().meta
        if (variable := meta.get("tracker_env")) and "tracker" not in meta:
            profiles = {**profiles, variable: url}
        switcher = TrackerSwitcher(profiles)
        try:
            source = switcher.open(url)
        except ValkyrieConfigError as error:
            from valkyrie.cli.display import Failure, command

            raise Failure(str(error), hint=command("tui", "--fake")) from error
    ValkyrieApp(source, switcher=switcher).run()
