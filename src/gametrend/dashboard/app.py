"""Streamlit dashboard: rendering only; rows come from views.py, MongoDB reads from store.py.

Start: architecture/RUNNING.md. Design: architecture/dashboard/README.md.
"""

import pandas as pd
import plotly.graph_objects as go
import streamlit as st
from pymongo import MongoClient

from gametrend.dashboard import config, views
from gametrend.dashboard.store import DashboardStore

TRENDING, DETAILS, OPPORTUNITIES, HEALTH = "Trending now", "Game details", "Steam opportunities", "Health"
PAGES = (TRENDING, DETAILS, OPPORTUNITIES, HEALTH)
GREY = "color: #9e9e9e"


@st.cache_resource
def get_store() -> DashboardStore:
    settings = config.settings_from_env()
    return DashboardStore(MongoClient(settings.mongo_uri, tz_aware=True)[settings.database])


# ---------------------------------------------------------------- navigation

def open_game(platform: str, game_id: int) -> None:
    st.session_state["nav_to"] = (platform, int(game_id))
    st.rerun()


def _key(name: str) -> str:
    """Widget keys change on every navigation, so an old table selection does not navigate again."""
    return f"{name}-{st.session_state.get('nav_n', 0)}"


def selectable(records: list[dict], name: str, hidden=(), grey_rows=None) -> int | None:
    """A table whose single selected row index is returned."""
    if not records:
        st.write("No rows.")
        return None
    df = pd.DataFrame(records)
    shown = df.drop(columns=list(hidden))
    data = shown
    if grey_rows is not None:
        data = shown.style.apply(lambda row: [GREY if grey_rows[row.name] else ""] * len(row), axis=1)
    event = st.dataframe(data, hide_index=True, use_container_width=True, on_select="rerun",
                         selection_mode="single-row", key=_key(name))
    rows = event.selection.rows
    return rows[0] if rows else None


# ---------------------------------------------------------------- views

def trending(store: DashboardStore, fresh: views.Freshness) -> None:
    st.header(TRENDING)
    tab_roblox, tab_steam = st.tabs(["Roblox", "Steam"])
    with tab_roblox:
        now = fresh.latest.get("roblox")
        games = store.games("roblox")
        options = ["all"] + views.genre_options(games)
        genre = st.selectbox("Genre", options, key="genre")
        rows = views.trend_rows(views.current_docs(store.recent_metrics("roblox", now), now) if now else {}, games)
        ranked = views.rank_roblox(rows, None if genre == "all" else genre)
        st.caption(f"Data time Roblox: {views.fmt_ts(now)}. Games with a trend score first, by trend score; "
                   "the others below, by growth 1h. Trend score above/below 1 means above/below expected activity.")
        picked = selectable(views.trend_table(ranked, "roblox"), "trend-roblox")
        if picked is not None:
            open_game("roblox", ranked[picked].id)
    with tab_steam:
        now = fresh.latest.get("steam")
        horizon = st.radio("Rank by", config.STEAM_HORIZONS, horizontal=True, key="steam-horizon",
                           index=config.STEAM_HORIZONS.index(config.DEFAULT_STEAM_HORIZON))
        rows = views.trend_rows(views.current_docs(store.recent_metrics("steam", now), now) if now else {},
                                store.games("steam"))
        ranked = views.rank_steam(rows, horizon)
        st.caption(f"Data time Steam: {views.fmt_ts(now)}.")
        picked = selectable(views.trend_table(ranked, "steam"), "trend-steam")
        if picked is not None:
            open_game("steam", ranked[picked].id)


def player_chart(store: DashboardStore, platform: str, game_id: int, now) -> None:
    length = config.HISTORY_RANGES[st.radio("Range", list(config.HISTORY_RANGES), horizontal=True,
                                            key="range", index=list(config.HISTORY_RANGES).index(
                                                config.DEFAULT_HISTORY_RANGE))]
    points = store.history(platform, game_id, *views.history_range(now, length))
    if not points:
        st.info("Player history unavailable.")
        return
    fig = go.Figure()
    fig.add_trace(go.Scatter(x=[p.ts for p in points], y=[p.players for p in points], mode="lines",
                             name="players", connectgaps=False))
    proj = views.projection_point(store.latest_document(platform, game_id))
    last = views.last_with_players(points)
    if proj is not None and last is not None:
        fig.add_trace(go.Scatter(x=[last.ts, proj[0]], y=[last.players, proj[1]], mode="lines+markers",
                                 line={"dash": "dash"}, name="projection +3h"))
    for ts in views.update_markers(points):
        fig.add_vline(x=ts, line_dash="dot", line_color="grey")
    fig.update_layout(height=380, margin={"l": 10, "r": 10, "t": 10, "b": 10}, yaxis_title="players")
    st.plotly_chart(fig, use_container_width=True)
    notes = []
    if proj is None:
        notes.append("projection unavailable")
    if platform == "roblox":
        notes.append("dotted lines: game updates")
    st.caption("; ".join(notes))


def matched_section(store: DashboardStore, matches: list[dict], name: str, exclude: int | None = None) -> None:
    ids = [int(m["roblox_id"]) for m in matches]
    roblox_games = store.games("roblox", ids)
    rows = views.matched_rows(matches, roblox_games, store.latest_with_players("roblox", list(roblox_games)),
                              exclude=exclude)
    sat = views.saturation(rows)
    st.write(f"**{sat.matched}** matched games, **{sat.known_players:,}** players known; "
             f"{sat.without_players} without player data, {sat.untracked} untracked (grey: single search reading, "
             "no details).")
    table = views.matched_table(rows)
    picked = selectable(table, name, hidden=("tracked",), grey_rows=[not r.tracked for r in rows])
    if picked is not None:
        if rows[picked].tracked:
            open_game("roblox", rows[picked].roblox_id)
        else:
            st.info("Untracked game: no details page.")


def details(store: DashboardStore, fresh: views.Freshness) -> None:
    st.header(DETAILS)
    selected = st.session_state.get("game")
    if selected is None:
        st.info(f"Select a game in {TRENDING} or {OPPORTUNITIES}.")
        return
    platform, game_id = selected
    game = store.game(platform, game_id) or {}
    st.subheader(f"{game.get('name') or views.UNAVAILABLE} ({platform} {game_id})")
    latest = store.latest_with_players(platform, [game_id]).get(game_id, {})
    cols = st.columns(5)
    cols[0].metric("players", views.fmt_int(latest.get("players")))
    cols[1].metric("growth 1h", views.fmt_pct(latest.get("growth_1h")))
    cols[2].metric("growth 3h", views.fmt_pct(latest.get("growth_3h")))
    cols[3].metric("growth 24h", views.fmt_pct(latest.get("growth_24h")))
    if platform == "roblox":
        cols[4].metric("trend score", views.fmt_float(latest.get("trend_score")))
        st.caption(f"Genre: {game.get('genre_l1') or views.UNAVAILABLE}; created: {views.fmt_date(game.get('created'))}; "
                   f"metrics at {views.fmt_ts(latest.get('ts'))}")
    else:
        st.caption(f"Released: {views.fmt_date(game.get('released'))}; metrics at {views.fmt_ts(latest.get('ts'))}")
    if game.get("description"):
        with st.expander("Description"):
            st.write(game["description"])
    now = fresh.latest.get(platform)
    if now is None:
        st.info("Player history unavailable.")
    else:
        player_chart(store, platform, game_id, now)

    matches = store.matches()
    if platform == "steam":
        st.subheader("Possible Roblox counterparts")
        matched_section(store, views.matches_by_steam(matches).get(game_id, []), "matched-steam")
        return
    steam_ids = views.steam_ids_of(matches, game_id)
    if not steam_ids:
        st.write("**No Steam match found**")
        return
    st.subheader("Possible Steam counterparts")
    steam_games = store.games("steam", steam_ids)
    by_steam = views.matches_by_steam(matches)
    for sid in steam_ids:
        name = steam_games.get(sid, {}).get("name") or views.UNAVAILABLE
        if st.button(f"{name} (steam {sid})", key=_key(f"steam-{sid}")):
            open_game("steam", sid)
        st.caption("Other Roblox games matched to this Steam game")
        matched_section(store, by_steam.get(sid, []), f"others-{sid}", exclude=game_id)


def opportunities(store: DashboardStore, fresh: views.Freshness) -> None:
    st.header(OPPORTUNITIES)
    horizon = st.radio("Rank by", config.STEAM_HORIZONS, horizontal=True, key="opp-horizon",
                       index=config.STEAM_HORIZONS.index(config.DEFAULT_STEAM_HORIZON))
    matches = store.matches()
    steam_games = list(store.games("steam").values())
    roblox_games = store.games("roblox", [m["roblox_id"] for m in matches])
    rows = views.opportunity_rows(steam_games, store.latest_with_players("steam", [g["id"] for g in steam_games]),
                                  views.matches_by_steam(matches), roblox_games,
                                  store.latest_with_players("roblox", list(roblox_games)),
                                  fresh.latest.get("steam"), horizon)
    st.caption("Steam games released in the 90 days before the Steam data time, with their possible Roblox "
               "counterparts (saturation). Select a game for its details and matched games.")
    picked = selectable(views.opportunity_table(rows), "opportunities")
    if picked is not None:
        open_game("steam", rows[picked].steam_id)


def health(store: DashboardStore, fresh: views.Freshness) -> None:
    st.header(HEALTH)
    st.markdown(f"# Data time: {views.fmt_ts(fresh.data_now)}")
    st.caption("Latest observation in game_metrics. If it stops moving forward between refreshes, the pipeline "
               "has stopped (the lags below stay 0 then).")
    cols = st.columns(2)
    for col, platform in zip(cols, views.PLATFORMS):
        col.metric(f"{platform} latest observation", views.fmt_ts(fresh.latest.get(platform)),
                   f"behind data time: {views.fmt_age(fresh.lag.get(platform))}", delta_color="off")
    models = views.model_rows(store.model_coeffs())
    st.subheader("Models in use")
    st.dataframe(pd.DataFrame(views.model_table(models, fresh.data_now)), hide_index=True,
                 use_container_width=True)
    st.subheader("+3h projection: MAE against baselines")
    rows = views.health_rows(store.model_health(), models)
    if rows:
        st.dataframe(pd.DataFrame(views.health_table(rows, fresh.data_now)), hide_index=True,
                     use_container_width=True)
    else:
        st.write(f"Model evaluation {views.UNAVAILABLE}.")


RENDER = {TRENDING: trending, DETAILS: details, OPPORTUNITIES: opportunities, HEALTH: health}


@st.fragment(run_every=config.REFRESH_S)
def live(page: str) -> None:
    store = get_store()
    RENDER[page](store, views.freshness(store.data_times()))


def main() -> None:
    st.set_page_config(page_title="GameTrend Radar", layout="wide")
    if "nav_to" in st.session_state:
        st.session_state["game"] = st.session_state.pop("nav_to")
        st.session_state["page"] = DETAILS
        st.session_state["nav_n"] = st.session_state.get("nav_n", 0) + 1
    st.sidebar.title("GameTrend Radar")
    page = st.sidebar.radio("View", PAGES, key="page")
    st.sidebar.caption(f"Refreshes every {config.REFRESH_S} s.")
    live(page)


main()
