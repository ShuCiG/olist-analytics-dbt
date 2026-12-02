"""Altair chart helpers: thin marks, one hue per series, tooltips on every mark.

Colors are the first two slots of a CVD-validated categorical palette, with
separate steps for the light and dark theme (not an automatic flip).
"""

import altair as alt
import pandas as pd
import streamlit as st

_SERIES = {
    "light": ["#2a78d6", "#eb6834"],
    "dark": ["#3987e5", "#d95926"],
}


def series_colors() -> list[str]:
    return _SERIES["dark" if st.context.theme.type == "dark" else "light"]


# Sequential blue ramp (steps 100 -> 700): low values recede toward the surface,
# so the dark theme runs it the other way round
_SEQUENTIAL = ["#cde2fb", "#9ec5f4", "#6da7ec", "#3987e5", "#256abf", "#184f95", "#0d366b"]


def sequential_colors() -> list[str]:
    return _SEQUENTIAL[::-1] if st.context.theme.type == "dark" else _SEQUENTIAL


def _show(chart: alt.Chart | alt.LayerChart | alt.FacetChart, height: int) -> None:
    st.altair_chart(chart.properties(height=height), width="stretch")


def line(
    df: pd.DataFrame,
    y: str,
    title: str,
    fmt: str,
    height: int = 260,
    x: str = "month",
    x_fmt: str = "%b %Y",
    tip_fmt: str = "%B %Y",
) -> None:
    """Single-series line (`month` column on x unless `x` says otherwise) with hover points."""
    base = alt.Chart(df).encode(
        x=alt.X(f"{x}:T", title=None, axis=alt.Axis(format=x_fmt, grid=False)),
        y=alt.Y(f"{y}:Q", title=title, axis=alt.Axis(format=fmt)),
    )
    hover = alt.selection_point(fields=[x], nearest=True, on="pointerover", empty=False)
    color = series_colors()[0]
    chart = alt.layer(
        base.mark_line(color=color, strokeWidth=2),
        base.mark_point(color=color, filled=True, size=64)
        .encode(
            opacity=alt.condition(hover, alt.value(1), alt.value(0)),
            tooltip=[
                alt.Tooltip(f"{x}:T", title="Date" if x != "month" else "Month", format=tip_fmt),
                alt.Tooltip(f"{y}:Q", title=title, format=fmt),
            ],
        )
        .add_params(hover),
    )
    _show(chart, height)


def bar_h(
    df: pd.DataFrame,
    x: str,
    y: str,
    title: str,
    fmt: str,
    extra_tooltip: list[alt.Tooltip] | None = None,
    height: int | None = None,
    label_limit: int = 180,
) -> None:
    """Single-series horizontal bars, sorted by value, largest on top.

    `label_limit`: y-axis labels longer than this many pixels are cut (0: never).
    """
    chart = (
        alt.Chart(df)
        .mark_bar(color=series_colors()[0], cornerRadiusEnd=4, height={"band": 0.7})
        .encode(
            x=alt.X(f"{x}:Q", title=title, axis=alt.Axis(format=fmt)),
            y=alt.Y(f"{y}:N", title=None, sort="-x", axis=alt.Axis(labelOverlap=False, labelLimit=label_limit)),
            tooltip=[
                alt.Tooltip(f"{y}:N", title=y.replace("_", " ").capitalize()),
                alt.Tooltip(f"{x}:Q", title=title, format=fmt),
                *(extra_tooltip or []),
            ],
        )
    )
    _show(chart, height or max(160, 30 * len(df)))


def bar_v(
    df: pd.DataFrame,
    x: str,
    y: str,
    title: str,
    fmt: str,
    order: list[str],
    extra_tooltip: list[alt.Tooltip] | None = None,
    height: int = 260,
) -> None:
    """Single-series vertical bars over an ordered category (bands, buckets), in `order`, not by value."""
    chart = (
        alt.Chart(df)
        .mark_bar(color=series_colors()[0], cornerRadiusEnd=4)
        .encode(
            x=alt.X(f"{x}:N", title=None, sort=order, axis=alt.Axis(labelAngle=0)),
            y=alt.Y(f"{y}:Q", title=title, axis=alt.Axis(format=fmt)),
            tooltip=[
                alt.Tooltip(f"{x}:N", title=x.replace("_", " ").capitalize()),
                alt.Tooltip(f"{y}:Q", title=title, format=fmt),
                *(extra_tooltip or []),
            ],
        )
    )
    _show(chart, height)


def bar_grouped(
    df: pd.DataFrame, x: str, y: str, group: str, title: str, fmt: str, height: int = 260
) -> None:
    """Vertical bars for two groups side by side (legend + fixed colors per group)."""
    groups = list(dict.fromkeys(df[group]))
    chart = (
        alt.Chart(df)
        .mark_bar(cornerRadiusEnd=4)
        .encode(
            x=alt.X(f"{x}:O", title=x.replace("_", " ").capitalize(), axis=alt.Axis(labelAngle=0)),
            xOffset=alt.XOffset(f"{group}:N", sort=groups),
            y=alt.Y(f"{y}:Q", title=title, axis=alt.Axis(format=fmt)),
            color=alt.Color(
                f"{group}:N",
                sort=groups,
                scale=alt.Scale(domain=groups, range=series_colors()[: len(groups)]),
                legend=alt.Legend(title=None, orient="top"),
            ),
            tooltip=[
                alt.Tooltip(f"{group}:N", title="Group"),
                alt.Tooltip(f"{x}:O", title=x.replace("_", " ").capitalize()),
                alt.Tooltip(f"{y}:Q", title=title, format=fmt),
            ],
        )
    )
    _show(chart, height)


def heatmap(
    df: pd.DataFrame, x: str, y: str, value: str, title: str, fmt: str,
    extra_tooltip: list[alt.Tooltip] | None = None, height: int = 420,
) -> None:
    """Cells on an ordinal x and a monthly y (`y` as dates, newest on top), one-hue color scale."""
    chart = (
        alt.Chart(df)
        .mark_rect(cornerRadius=2, stroke=None)
        .encode(
            # Inner padding = a thin surface gap between cells
            x=alt.X(f"{x}:O", title=x.replace("_", " ").capitalize(), axis=alt.Axis(labelAngle=0),
                    scale=alt.Scale(paddingInner=0.08)),
            y=alt.Y(f"yearmonth({y}):O", title=None, sort="descending", axis=alt.Axis(format="%b %Y"),
                    scale=alt.Scale(paddingInner=0.08)),
            color=alt.Color(
                f"{value}:Q",
                scale=alt.Scale(range=sequential_colors()),
                legend=alt.Legend(title=title, format=fmt, orient="top", gradientLength=200),
            ),
            tooltip=[
                alt.Tooltip(f"yearmonth({y}):T", title="Cohort", format="%B %Y"),
                alt.Tooltip(f"{x}:O", title=x.replace("_", " ").capitalize()),
                alt.Tooltip(f"{value}:Q", title=title, format=fmt),
                *(extra_tooltip or []),
            ],
        )
    )
    _show(chart, height)


def curve(df: pd.DataFrame, x: str, y: str, title: str, fmt: str, height: int = 260) -> None:
    """Single-series line over an integer x (e.g. months since first order), points on every step."""
    color = series_colors()[0]
    base = alt.Chart(df).encode(
        x=alt.X(f"{x}:Q", title=x.replace("_", " ").capitalize(), axis=alt.Axis(tickMinStep=1, grid=False)),
        y=alt.Y(f"{y}:Q", title=title, axis=alt.Axis(format=fmt)),
        tooltip=[
            alt.Tooltip(f"{x}:Q", title=x.replace("_", " ").capitalize()),
            alt.Tooltip(f"{y}:Q", title=title, format=fmt),
        ],
    )
    chart = alt.layer(
        base.mark_line(color=color, strokeWidth=2),
        base.mark_point(color=color, filled=True, size=64),
    )
    _show(chart, height)


def forecast(df: pd.DataFrame, title: str, fmt: str, height: int = 300) -> None:
    """Actual vs predicted over weeks (`week_start_date`): actual solid, predicted
    dashed (identity not by color alone) over its prediction interval band.

    Columns: week_start_date, actual_value, predicted_value, predicted_lower_bound,
    predicted_upper_bound.
    """
    actual_color, predicted_color = series_colors()
    long = df.melt(
        id_vars=["week_start_date"], value_vars=["actual_value", "predicted_value"],
        var_name="series", value_name="value",
    ).dropna(subset=["value"])
    long["series"] = long["series"].replace({"actual_value": "Actual", "predicted_value": "Predicted"})
    x = alt.X("week_start_date:T", title=None, axis=alt.Axis(format="%b %Y", grid=False))
    band = (
        alt.Chart(df.dropna(subset=["predicted_value"]))
        .mark_area(color=predicted_color, opacity=0.18)
        .encode(x=x, y=alt.Y("predicted_lower_bound:Q"), y2="predicted_upper_bound:Q")
    )
    lines = (
        alt.Chart(long)
        .mark_line(strokeWidth=2)
        .encode(
            x=x,
            y=alt.Y("value:Q", title=title, axis=alt.Axis(format=fmt)),
            color=alt.Color(
                "series:N",
                scale=alt.Scale(domain=["Actual", "Predicted"], range=[actual_color, predicted_color]),
                legend=alt.Legend(title=None, orient="top"),
            ),
            strokeDash=alt.StrokeDash(
                "series:N", scale=alt.Scale(domain=["Actual", "Predicted"], range=[[1, 0], [6, 3]]), legend=None
            ),
        )
    )
    hover = alt.selection_point(fields=["week_start_date"], nearest=True, on="pointerover", empty=False)
    rule = (
        alt.Chart(df)
        .mark_rule(color="gray")
        .encode(
            x=x,
            opacity=alt.condition(hover, alt.value(0.5), alt.value(0)),
            tooltip=[
                alt.Tooltip("week_start_date:T", title="Week of", format="%d %b %Y"),
                alt.Tooltip("actual_value:Q", title="Actual", format=fmt),
                alt.Tooltip("predicted_value:Q", title="Predicted", format=fmt),
                alt.Tooltip("predicted_lower_bound:Q", title="90 % interval from", format=fmt),
                alt.Tooltip("predicted_upper_bound:Q", title="to", format=fmt),
            ],
        )
        .add_params(hover)
    )
    _show(alt.layer(band, lines, rule), height)
