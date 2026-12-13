"""Streamlit dashboard: rendering only; rows come from views.py, MongoDB reads from store.py.

Start: architecture/RUNNING.md. Design: architecture/dashboard/README.md. Theme: .streamlit/config.toml.
"""

import time

import pandas as pd
import streamlit as st
from pymongo import MongoClient

from gametrend.dashboard import config, live, views
from gametrend.dashboard.store import DashboardStore

TRENDING, DETAILS, OPPORTUNITIES, HEALTH = "Trending now", "Game details", "Steam opportunities", "Health"
PAGES: dict[str, st.Page] = {}          # filled by main(), used by st.switch_page
UNAVAILABLE = views.UNAVAILABLE
PCT = "%+.1f%%"                         # growth values are percentages already
HORIZON_LABELS = {"growth_1h": "Growth 1h", "growth_3h": "Growth 3h", "growth_24h": "Growth 24h"}
BACK_STACK_MAX = 20


@st.cache_resource
def get_store() -> DashboardStore:
    settings = config.settings_from_env()
    return DashboardStore(MongoClient(settings.mongo_uri, tz_aware=True)[settings.database])


def platform_label(platform: str) -> str:
    return config.PLATFORM_LABELS.get(platform, platform)


# ---------------------------------------------------------------- navigation

def _back_stack() -> list:
    return st.session_state.setdefault("back_stack", [])


def _push(from_page: str) -> None:
    stack = _back_stack()
    stack.append((from_page, st.session_state.get("game")))
    del stack[:-BACK_STACK_MAX]


def open_game(platform: str, game_id: int, from_page: str) -> None:
    """Remember where the user came from, then show the game's details."""
    _push(from_page)
    st.session_state["game"] = (platform, int(game_id))
    st.switch_page(PAGES[DETAILS])


def go_back() -> None:
    page, game = _back_stack().pop()
    st.session_state["game"] = game     # None: the Game details page shows only the search box again
    st.switch_page(PAGES[page])


# ---------------------------------------------------------------- shared pieces

def page_header(title: str, icon: str, fresh: views.Freshness) -> None:
    """Title plus the data time and whether it is still moving, on every page."""
    wall = time.monotonic()            # wall clock for the "no new data" badge only (scheduling, not data)
    moved_at = views.data_time_moved_at(st.session_state.get("seen_now"), st.session_state.get("moved_at"),
                                        fresh.data_now, wall)
    st.session_state["seen_now"], st.session_state["moved_at"] = fresh.data_now, moved_at
    with st.container(horizontal=True, vertical_alignment="center"):
        st.title(title, icon=icon, anchor=False)
        if fresh.data_now is None:
            st.badge("No data", icon=":material/error:", color="red")
            return
        st.badge(f"Data time {views.fmt_ts(fresh.data_now)}", icon=":material/schedule:", color="gray")
        if views.is_stale(fresh.data_now, moved_at, wall):
            st.badge(f"No new data for {int((wall - moved_at) // 60)} min", icon=":material/warning:",
                     color="orange", help="The data time has not moved: check ingestion, speed and the mock.")
        else:
            st.badge("Live", icon=":material/sensors:", color="green",
                     help=f"The data time moves forward; the page refreshes every {config.REFRESH_S} s.")


def table(records: list[dict], column_config: dict, *, key: str, alt: str, int_columns=(), height="auto"):
    """A read-only table; missing values show as "unavailable", integer columns stay integers."""
    if not records:
        st.caption("No rows.")
        return
    df = pd.DataFrame(records)
    for col in int_columns:
        if col in df:
            df[col] = pd.to_numeric(df[col]).round().astype("Int64")
    st.dataframe(df, hide_index=True, column_config=column_config, key=key, placeholder=UNAVAILABLE, alt=alt,
                 height=height)


def clicked(key: str) -> int | None:
    """Row of the clicked "details" button of a table, only on the rerun the click triggers."""
    click = st.session_state.get(key)
    return None if click is None else int(click.row)


def details_column(key: str) -> st.column_config.ButtonColumn:
    """Green "Open" buttons: primary buttons take the theme's primaryColor (.streamlit/config.toml). A cell with
    an empty label draws no button and cannot be clicked (views.NO_DETAILS)."""
    return st.column_config.ButtonColumn("Details", key=key, width="small", type="primary")


def game_column(label: str = "Game") -> st.column_config.TextColumn:
    return st.column_config.TextColumn(label, pinned=True, width="large")


def growth_columns() -> dict:
    return {"growth 1h": st.column_config.NumberColumn("Growth 1h", format=PCT),
            "growth 3h": st.column_config.NumberColumn("Growth 3h", format=PCT),
            "growth 24h": st.column_config.NumberColumn("Growth 24h", format=PCT)}


def players_column(label: str = "Players", help: str | None = None) -> st.column_config.NumberColumn:
    return st.column_config.NumberColumn(label, format="localized", help=help)


# ---------------------------------------------------------------- Trending now

def fmt_step(value: int | None) -> str:
    if value is None:
        return "no limit"
    for size, suffix in ((1_000_000, "M"), (1_000, "k")):
        if value >= size:
            return f"{value // size}{suffix}"
    return str(value)


ALL_GENRES = "All genres"
DEFAULT_PLAYERS_RANGE = (config.DEFAULT_MIN_PLAYERS, config.PLAYER_STEPS[-1])   # 1k and more
# Filters kept across pages (Back returns to them as they were): widget key -> default. Streamlit drops the state
# of a widget that a run does not draw, so each change is copied to "keep_<key>" (remember), which is not a
# widget key and stays; the widget starts from it (kept) when it is drawn again.
FILTER_DEFAULTS = {
    "trend_platform": "roblox",
    "genre": ALL_GENRES,
    "steam_horizon": config.DEFAULT_STEAM_HORIZON,
    "players_roblox": DEFAULT_PLAYERS_RANGE,
    "players_steam": DEFAULT_PLAYERS_RANGE,
    "players_opportunities": DEFAULT_PLAYERS_RANGE,
    "opp_horizon": config.DEFAULT_STEAM_HORIZON,
    "opp_free": False,
    "range": config.DEFAULT_HISTORY_RANGE,
    "show_updates": False,
}


def kept(key: str):
    return st.session_state.get(f"keep_{key}", FILTER_DEFAULTS[key])


def remember(key: str) -> None:
    st.session_state[f"keep_{key}"] = st.session_state[key]


def players_slider(key: str) -> tuple[int, int | None]:
    steps = list(config.PLAYER_STEPS)
    key = f"players_{key}"
    low, high = st.select_slider("Current players", steps, value=kept(key), format_func=fmt_step,
                                 key=key, on_change=remember, args=(key,), width=380,
                                 help="Only games whose current player count is in this range; with a narrowed "
                                      "range, games without player data are left out.")
    return low, high


@st.fragment(run_every=config.REFRESH_S)
def trending_body() -> None:
    store = get_store()
    fresh = views.freshness(store.data_times())
    page_header(TRENDING, ":material/trending_up:", fresh)
    with st.container(horizontal=True, vertical_alignment="bottom"):
        platform = st.segmented_control("Platform", list(views.PLATFORMS), format_func=platform_label,
                                        default=kept("trend_platform"), required=True, key="trend_platform",
                                        on_change=remember, args=("trend_platform",))
        genre = None
        if platform == "roblox":
            games = store.games("roblox")
            options = [ALL_GENRES] + views.genre_options(games)
            index = options.index(kept("genre")) if kept("genre") in options else 0   # a genre no longer in data
            genre = st.selectbox("Genre", options, index=index, key="genre", on_change=remember, args=("genre",),
                                 width=260)
            genre = None if genre == ALL_GENRES else genre
        else:
            games = store.games("steam")
            horizon = st.segmented_control("Rank by", list(config.STEAM_HORIZONS), format_func=HORIZON_LABELS.get,
                                           default=kept("steam_horizon"), required=True, key="steam_horizon",
                                           on_change=remember, args=("steam_horizon",))
        low, high = players_slider(platform)
    now = fresh.latest.get(platform)
    rows = views.trend_rows(views.current_docs(store.recent_metrics(platform, now), now) if now else {}, games)
    rows = views.filter_rows(rows, genre, low, high)
    leader = live.live_tiles(views.trend_tiles(views.trend_summary(rows), platform,
                                               int(config.TRENDING_WINDOW.total_seconds() // 60)),
                             key=f"tiles_{platform}")
    if leader is not None:
        open_game(platform, int(leader), TRENDING)
    ranked = views.rank_roblox(rows) if platform == "roblox" else views.rank_steam(rows, horizon)

    with st.container(border=True):
        if platform == "roblox":
            st.markdown("**Top Roblox games by trend score**")
            st.caption(f"Data time Roblox: {views.fmt_ts(now)}.")
        else:
            st.markdown(f"**Top Steam games by {HORIZON_LABELS[horizon].lower()}**")
            st.caption(f"Data time Steam: {views.fmt_ts(now)}.")
        scores = [r.trend_score for r in ranked if r.trend_score is not None]
        columns = [{"id": "game", "label": "Game", "kind": "text", "width": "minmax(220px, 3fr)"},
                   {"id": "players", "label": "Players", "kind": "int", "width": "minmax(90px, 1fr)"}]
        if platform == "roblox":
            columns += [{"id": "trend score", "label": "Trend score", "kind": "bar", "width": "minmax(150px, 1.6fr)",
                         "max": max(scores + [1.0]),
                         "help": "Players against the expected-players model: above 1 means above expected "
                                 "activity."},
                        {"id": "genre", "label": "Genre", "kind": "text", "width": "minmax(110px, 1.2fr)"}]
        columns += [{"id": h, "label": h.capitalize(), "kind": "pct", "width": "minmax(90px, 1fr)"}
                    for h in ("growth 1h", "growth 3h", "growth 24h")]
        columns += [{"id": "projection +3h", "label": "Projection +3h", "kind": "int", "width": "minmax(110px, 1fr)",
                     "help": "Players expected in 3 hours."},
                    {"id": "details", "label": "Details", "kind": "button", "width": "90px"}]
        picked = live.live_table(columns, views.live_rows(ranked, platform), key=f"trend_table_{platform}",
                                 height=560)
        if picked is not None:
            open_game(platform, int(picked), TRENDING)


def trending_page() -> None:
    trending_body()


# ---------------------------------------------------------------- Game details

def _pick_game(key: str, options: dict) -> None:
    picked = st.session_state.get(key)
    if picked is not None and picked != st.session_state.get("game"):
        _push(DETAILS)
        st.session_state["game"] = picked


def game_search(store: DashboardStore, selected) -> None:
    opts = views.game_options({p: store.games(p) for p in views.PLATFORMS})
    labels = {(o.platform, o.id): o.label for o in opts}
    if selected is not None and selected not in labels:
        labels[selected] = f"{selected[0]} {selected[1]} ({selected[0]})"
    keys = list(labels)
    key = f"game_pick_{selected}"       # a new widget per selected game, so it always shows the current one
    st.selectbox("Find a game", keys, index=keys.index(selected) if selected in labels else None,
                 format_func=labels.get, key=key, placeholder="Type a Roblox or Steam game name",
                 on_change=_pick_game, args=(key, labels), label_visibility="collapsed", width=420)


UPDATE_COLOR = "#71727F"        # neutral grey, as the "single search reading" badge: not a data series
SURFACE_COLORS = {"light": "#FFFFFF", "dark": "#0B0C11"}   # backgroundColor of .streamlit/config.toml


def player_chart(store: DashboardStore, platform: str, game_id: int, now) -> None:
    with st.container(border=True):
        with st.container(horizontal=True, vertical_alignment="center"):
            st.markdown("**Players**")
            length = st.segmented_control("Range", list(config.HISTORY_RANGES), default=kept("range"),
                                          required=True, key="range", on_change=remember, args=("range",),
                                          label_visibility="collapsed")
            show_updates = st.toggle("Show updates", value=kept("show_updates"), key="show_updates",
                                     on_change=remember, args=("show_updates",),
                                     help="Grey diamonds on the line where the game was updated.")
        if now is None:
            st.caption("Player history unavailable.")
            return
        points = store.history(platform, game_id, *views.history_range(now, config.HISTORY_RANGES[length]))
        if not points:
            st.caption("Player history unavailable.")
            return
        proj = views.projection_point(store.latest_document(platform, game_id))
        markers = views.update_markers(points) if show_updates else []
        players = {"type": "line", "name": "Players", "encode": {"x": "time", "y": "players"},
                   "showSymbol": False, "connectNulls": False}
        on_line = [m for m in markers if m.players is not None]
        if on_line:
            # small neutral diamonds on the line, ringed in the surface colour; the exact time in the tooltip
            players["markPoint"] = {
                "symbol": "diamond", "symbolSize": 11, "label": {"show": False},
                "itemStyle": {"color": UPDATE_COLOR, "borderColor": SURFACE_COLORS.get(st.context.theme.type, SURFACE_COLORS["light"]), "borderWidth": 2},
                "tooltip": {"trigger": "item", "formatter": "{b}"},
                "data": [{"name": views.fmt_update(m.updated), "coord": [m.ts, m.players]} for m in on_line]}
        series = [players]
        if proj is not None:
            series.append({"type": "line", "name": "Projection +3h", "encode": {"x": "time", "y": "projection"},
                           "connectNulls": True, "symbolSize": 8, "lineStyle": {"type": "dashed"}})
        st.echarts_chart({
            "useUTC": True,             # data time is UTC; without it ECharts labels the axis in the browser's zone
            "tooltip": {"trigger": "axis", "valueFormatter": "%,d"},
            "legend": {"bottom": 0},
            "grid": {"left": 8, "right": 16, "top": 16, "bottom": 72, "containLabel": True},
            "dataset": {"source": pd.DataFrame(views.chart_rows(points, proj))},
            "xAxis": {"type": "time", "axisLabel": {"hideOverlap": True, "formatter": {
                "year": "{yyyy}", "month": "{MMM} {yyyy}", "day": "{d} {MMM} {yyyy}",
                "hour": "{HH}:{mm}", "minute": "{HH}:{mm}"}}},
            "yAxis": {"type": "value", "min": 0},
            "dataZoom": [{"type": "inside"}, {"type": "slider", "bottom": 28, "height": 18}],
            "series": series,
        }, height=400, key=f"chart_{platform}_{game_id}",
            alt=f"Players over the last {length}" + (" with the 3-hour projection" if proj else ""))
        notes = ["Times in UTC.",
                 "Projection unavailable." if proj is None else "Dashed: projection 3 hours after the latest bucket."]
        if on_line:
            notes.append(f"Grey diamonds: game updates ({len(on_line)} in this range; hover for the time).")
        st.caption(" ".join(notes))


def saturation_line(sat: views.Saturation) -> None:
    st.markdown(f"**{sat.matched}** matched games · **{views.fmt_int(sat.known_players)}** players known · "
                f"{sat.without_players} without player data · {sat.untracked} single search readings")


def matched_section(store: DashboardStore, matches: list[dict], name: str, exclude: int | None = None) -> None:
    ids = [int(m["roblox_id"]) for m in matches]
    roblox_games = store.games("roblox", ids)
    rows = views.matched_rows(matches, roblox_games, store.latest_with_players("roblox", list(roblox_games)),
                              exclude=exclude)
    saturation_line(views.saturation(rows))
    key = f"open_{name}"
    table(views.matched_table(rows), {
        "game": game_column("Roblox game"),
        "source": st.column_config.MultiselectColumn(
            "Source", options=[views.TRACKED, views.SEARCH_ONLY], color=["primary", "#71727F"],
            help="Single search reading: an untracked game known only from one search result, without details."),
        "players": players_column(),
        "growth 3h": st.column_config.NumberColumn("Growth 3h", format=PCT),
        "created": st.column_config.TextColumn("Created"),
        "confidence": st.column_config.ProgressColumn("Confidence", format="%.2f", min_value=0, max_value=1),
        "metrics at": st.column_config.TextColumn("Metrics at"),
        "details": details_column(key),
    }, key=f"table_{name}", alt="Possible Roblox counterparts with their players", int_columns=("players",))
    row = clicked(key)
    if row is not None and rows[row].tracked:
        open_game("roblox", rows[row].roblox_id, DETAILS)


def game_metrics(platform: str, latest: dict) -> None:
    with st.container(horizontal=True):
        st.metric("Players", views.fmt_int(latest.get("players")), border=True)
        for field, label in (("growth_1h", "Growth 1h"), ("growth_3h", "Growth 3h"), ("growth_24h", "Growth 24h")):
            st.metric(label, views.fmt_pct(latest.get(field)), border=True)
        if platform == "roblox":
            st.metric("Trend score", views.fmt_float(latest.get("trend_score")), border=True,
                      help="Above 1: more players than the expected-players model predicts.")
        st.metric("Projection +3h", views.fmt_int(latest.get("projection_3h")), border=True)


def counterparts(store: DashboardStore, platform: str, game_id: int) -> None:
    matches = store.matches()
    if platform == "steam":
        with st.container(border=True):
            st.markdown("**Possible Roblox counterparts**")
            matched_section(store, views.matches_by_steam(matches).get(game_id, []), f"matched_steam_{game_id}")
        return
    steam_ids = views.steam_ids_of(matches, game_id)
    if not steam_ids:
        st.markdown("**No Steam match found**")
        return
    st.subheader("Possible Steam counterparts", anchor=False)
    steam_games = store.games("steam", steam_ids)
    by_steam = views.matches_by_steam(matches)
    for sid in steam_ids:
        name = steam_games.get(sid, {}).get("name") or UNAVAILABLE
        with st.container(border=True):
            with st.container(horizontal=True, vertical_alignment="center"):
                st.markdown(f":violet-badge[{platform_label('steam')}] **{name}**")
                if st.button("Open Steam game", key=f"steam_{game_id}_{sid}", icon=":material/open_in_new:",
                             type="primary"):
                    open_game("steam", sid, DETAILS)
            others = [m for m in by_steam.get(sid, []) if int(m["roblox_id"]) != game_id]
            with st.expander(f"Other Roblox games matched to {name} ({len(others)})",
                             icon=":material/group_work:"):
                st.caption("Roblox games, like this one, that may copy the same Steam game.")
                matched_section(store, others, f"others_{game_id}_{sid}")


@st.fragment(run_every=config.REFRESH_S)
def details_body() -> None:
    store = get_store()
    fresh = views.freshness(store.data_times())
    page_header(DETAILS, ":material/sports_esports:", fresh)
    selected = st.session_state.get("game")
    with st.container(horizontal=True, vertical_alignment="center"):
        if _back_stack() and st.button("Back", icon=":material/arrow_back:", key="back",
                                       help=f"Back to {_back_stack()[-1][0]}"):
            go_back()
        game_search(store, selected)
    if selected is None:
        st.caption(f"Find a game above, or open one from {TRENDING} or {OPPORTUNITIES}.")
        return
    platform, game_id = selected
    game = store.game(platform, game_id) or {}
    latest = store.latest_with_players(platform, [game_id]).get(game_id, {})

    with st.container(horizontal=True, vertical_alignment="center"):
        st.subheader(game.get("name") or UNAVAILABLE, anchor=False)
        st.badge(platform_label(platform), color=config.PLATFORM_BADGE[platform])
        if platform == "roblox" and game.get("genre_l1"):
            st.badge(game["genre_l1"], color="gray")
        url = views.store_url(platform, game_id)
        if url:
            st.link_button("Store page", url, icon=":material/storefront:", type="tertiary")
    if platform == "roblox":
        st.caption(f"Created {views.fmt_date(game.get('created'))} · metrics at {views.fmt_ts(latest.get('ts'))} "
                   f"· id {game_id}")
    else:
        st.caption(f"Released {views.fmt_date(game.get('released'))} · metrics at {views.fmt_ts(latest.get('ts'))} "
                   f"· id {game_id}")
    game_metrics(platform, latest)
    if game.get("description"):
        with st.expander("Description", icon=":material/description:"):
            st.write(game["description"])
    player_chart(store, platform, game_id, fresh.latest.get(platform))
    counterparts(store, platform, game_id)


def details_page() -> None:
    details_body()


# ---------------------------------------------------------------- Steam opportunities

@st.fragment(run_every=config.REFRESH_S)
def opportunities_body() -> None:
    store = get_store()
    fresh = views.freshness(store.data_times())
    page_header(OPPORTUNITIES, ":material/rocket_launch:", fresh)
    with st.container(horizontal=True, vertical_alignment="center"):
        horizon = st.segmented_control("Rank by", list(config.STEAM_HORIZONS), format_func=HORIZON_LABELS.get,
                                       default=kept("opp_horizon"), required=True, key="opp_horizon",
                                       on_change=remember, args=("opp_horizon",))
        low, high = players_slider("opportunities")
        only_free = st.toggle("Only games without counterparts", value=kept("opp_free"), key="opp_free",
                              on_change=remember, args=("opp_free",))
    matches = store.matches()
    steam_games = list(store.games("steam").values())
    roblox_games = store.games("roblox", [m["roblox_id"] for m in matches])
    rows = views.opportunity_rows(steam_games, store.latest_with_players("steam", [g["id"] for g in steam_games]),
                                  views.matches_by_steam(matches), roblox_games,
                                  store.latest_with_players("roblox", list(roblox_games)),
                                  fresh.latest.get("steam"), horizon)
    rows = views.filter_rows(rows, low=low, high=high)
    summary = views.opportunity_summary(rows)
    with st.container(horizontal=True):
        st.metric("New Steam games", summary.candidates, border=True,
                  help="Released in the 90 days before the Steam data time, in the players range.")
        st.metric("With Roblox counterparts", summary.with_matches, border=True)
        st.metric("Without counterparts", summary.without_matches, border=True,
                  help="No matched Roblox game: a possible gap on Roblox.")
    if only_free:
        rows = [r for r in rows if r.saturation.matched == 0]
    with st.container(border=True):
        st.markdown(f"**New Steam games by {HORIZON_LABELS[horizon].lower()}**")
        st.caption("Matched games are possible counterparts, not verified clones.")
        key = "open_opportunity"
        table(views.opportunity_table(rows), {
            "game": game_column("Steam game"),
            "released": st.column_config.TextColumn("Released"),
            "players": players_column(),
            **growth_columns(),
            "matched games": st.column_config.ProgressColumn(
                "Matched Roblox games", format="%d", min_value=0,
                max_value=max([r.saturation.matched for r in rows] + [1])),
            "tracked match": st.column_config.TextColumn(
                "Tracked match", help="Yes: at least one matched Roblox game is tracked (metrics and a details "
                                      "page), not only a single search reading."),
            "their players (known)": players_column("Their players (known)"),
            "details": details_column(key),
        }, key="opportunity_table", alt="New Steam games with their Roblox counterparts",
            int_columns=("players", "their players (known)"), height=560)
        row = clicked(key)
        if row is not None:
            open_game("steam", rows[row].steam_id, OPPORTUNITIES)


def opportunities_page() -> None:
    opportunities_body()


# ---------------------------------------------------------------- Health

@st.fragment(run_every=config.REFRESH_S)
def health_body() -> None:
    store = get_store()
    fresh = views.freshness(store.data_times())
    page_header(HEALTH, ":material/monitor_heart:", fresh)
    with st.container(horizontal=True):
        st.metric("Data time", views.fmt_ts(fresh.data_now), border=True,
                  help="Latest observation in game_metrics; with the auto-refresh it must move forward.")
        for platform in views.PLATFORMS:
            st.metric(f"{platform_label(platform)} latest observation", views.fmt_ts(fresh.latest.get(platform)),
                      f"behind data time: {views.fmt_age(fresh.lag.get(platform))}", delta_color="off",
                      border=True)
    st.caption("If the data time stops moving between refreshes, the pipeline has stopped: the lags stay 0 then.")
    models = views.model_rows(store.model_coeffs())
    health = views.health_rows(store.model_health(), models)
    with st.container(border=True):
        st.markdown("**Models in use**")
        table(views.model_table(models, health), {
            "model": st.column_config.TextColumn("Model"),
            "platform": st.column_config.TextColumn("Platform"),
            "in use": st.column_config.TextColumn("In use"),
            "trained on": st.column_config.TextColumn("Trained on (data days)"),
            "evaluated on": st.column_config.TextColumn("Evaluated on (data day)"),
            "r2": st.column_config.TextColumn("R²", help="On the log scale of the players count."),
            "rmse (players)": st.column_config.TextColumn("RMSE (players)"),
            "mae (players)": st.column_config.TextColumn("MAE (players)"),
            "n eval": st.column_config.TextColumn("n eval", help="Number of scored targets."),
        }, key="models_table", alt="Models in use per model and platform")
        st.caption("Dates are days of the data, not of the wall clock. The bootstrap model is trained on the whole "
                   "archive, so during a replay its days can lie after the current data time. +3h projection: its "
                   "evaluation against the baselines is in the table below.")
    with st.container(border=True):
        st.markdown("**+3h projection against baselines**")
        rows = health
        if not rows:
            st.caption(f"Model evaluation {UNAVAILABLE}.")
            return
        table(views.health_table(rows), {
            "platform": st.column_config.TextColumn("Platform"),
            "source": st.column_config.TextColumn("Source"),
            "in use": st.column_config.TextColumn("In use"),
            "evaluated on": st.column_config.TextColumn("Evaluated on (data day)"),
            "predictor": st.column_config.TextColumn("Predictor"),
            "MAE": st.column_config.NumberColumn("MAE (players)", format="%.1f"),
            "RMSE": st.column_config.NumberColumn("RMSE (players)", format="%.1f"),
            "R2": st.column_config.NumberColumn("R²", format="%.3f", help="On the log scale of the players count."),
            "n": st.column_config.NumberColumn("n", format="localized"),
        }, key="health_table", alt="Projection error of the model against both baselines", int_columns=("n",))
        st.caption("All three predictors are scored on the same targets: players 3 h later on the evaluation day. "
                   "Lower MAE and RMSE and higher R² are better; R² is missing when the targets do not vary.")


def health_page() -> None:
    health_body()


# ---------------------------------------------------------------- app

def main() -> None:
    st.set_page_config(page_title="GameTrend Radar", page_icon=":material/radar:", layout="wide")
    PAGES.update({
        TRENDING: st.Page(trending_page, title=TRENDING, icon=":material/trending_up:", url_path="trending",
                          default=True, help="The games gaining players right now, per platform."),
        OPPORTUNITIES: st.Page(opportunities_page, title=OPPORTUNITIES, icon=":material/rocket_launch:",
                               url_path="opportunities",
                               help="New Steam games and how many Roblox games already look like them."),
        DETAILS: st.Page(details_page, title=DETAILS, icon=":material/sports_esports:", url_path="game",
                         help="One game: players over time, growth, projection and its counterparts."),
        HEALTH: st.Page(health_page, title=HEALTH, icon=":material/monitor_heart:", url_path="health",
                        help="Whether data is flowing, and how good the models are."),
    })
    st.navigation(list(PAGES.values()), position="top").run()


main()
