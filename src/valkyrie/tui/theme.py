from dataclasses import replace

from textual.theme import Theme

from valkyrie.palette import DARK, LIGHT, Palette

TRANSPARENT = replace(DARK, name="valkyrie-transparent")
THEMES = (DARK, TRANSPARENT, LIGHT)
THEME_BY_NAME = {item.name: item for item in THEMES}


def textual_theme(palette: Palette) -> Theme:
    transparent = palette.name == TRANSPARENT.name
    canvas = "ansi_default" if transparent else palette.background
    surface = "ansi_default" if transparent else palette.surface
    foreground = "ansi_default" if transparent else palette.text
    return Theme(
        name=palette.name,
        primary=palette.accent,
        secondary=palette.border_focus,
        accent=palette.accent,
        foreground=foreground,
        background=canvas,
        surface=surface,
        panel=palette.panel,
        success=palette.finished,
        warning=palette.warning,
        error=palette.error,
        dark=palette.dark,
        variables={
            "border": palette.border_focus,
            "border-blurred": palette.border,
            "text-muted": palette.muted,
            "foreground-muted": palette.muted,
            "block-cursor-background": palette.cursor,
            "block-cursor-foreground": palette.text,
            "block-cursor-text-style": "none",
            "block-cursor-blurred-background": palette.cursor_blurred,
            "block-cursor-blurred-foreground": palette.text,
            "block-cursor-blurred-text-style": "none",
            "block-hover-background": palette.hover,
            "scrollbar": palette.border,
            "scrollbar-hover": palette.faint,
            "scrollbar-active": palette.accent,
            "scrollbar-background": canvas,
            "scrollbar-background-hover": canvas,
            "scrollbar-background-active": canvas,
            "scrollbar-corner-color": canvas,
            "input-selection-background": f"{palette.accent} 30%",
            "screen-selection-foreground": palette.text,
        },
    )


_active = DARK


def palette() -> Palette:
    return _active


def use(name: str) -> None:
    global _active
    _active = THEME_BY_NAME[name]
