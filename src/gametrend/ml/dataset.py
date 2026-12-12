"""Collector archive -> hourly rows, 5-minute buckets and game metadata, with the pipeline's own functions.

Pure logic, no file access (build_dataset.py reads the archive and writes Parquet). Path of one raw record
(architecture/ml/README.md, Bootstrap run): recorded response -> ingestion parsers -> shared contract check
-> events -> batch `aggregate_game` (rows in the shape of game_metrics_hourly) and batch `game_buckets`
(5-minute buckets, the same ones aggregate_game computes its hours from); `meta` events -> the `games` fields as speed builds them, latest
observation per game. No replay, Kafka or MongoDB.

The archive is processed in windows of consecutive hours, each with the hour before it (only the
predecessor for `new_visits`, as in batch), so only one window of events is in memory. The result equals
one `aggregate_game` call over the whole archive.
"""

from collections import Counter
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from typing import Callable, Iterable

from ..batch.hourly import INPUT_KINDS, aggregate_game, game_buckets
from ..common.kafka_contract import is_valid, parse_date, parse_utc
from ..common.metrics import hour_start
from ..ingestion import events as parsers
from ..mockapi.engine import first, query_of, usable
from ..speed.parse import to_event as speed_event

HOUR = timedelta(hours=1)

# The event fields aggregate_game reads (batch/hourly.py, frame_events); events are kept as tuples in this
# order, which is far smaller in memory than dicts
EVENT_FIELDS = ("kind", "ts", "playing", "players", "visits", "updated", "up", "down")

# Per-record counters: records read; unusable = attempts without data (errors, rate limits), as the mock
# treats them; dropped = units the parsers could not read; invalid = events failing the contract check
# (the producers drop them); events = valid events
COUNTERS = ("records", "unusable", "dropped", "invalid", "events")

_UTC_FIELDS = ("ts", "updated", "created")


def platform_of(feed: str) -> str:
    return feed.split("_", 1)[0]


def _appid(url, name: str) -> int | None:
    if not isinstance(url, str):
        return None
    value = first(query_of(url), name)
    try:
        return int(value) if value is not None else None
    except ValueError:
        return None


def _real_dates(event: dict) -> bool:
    """False if a timestamp passes the contract regex but is no real date (e.g. 2026-02-30); batch and
    speed drop such an event as invalid."""
    try:
        for name in _UTC_FIELDS:
            if name in event:
                parse_utc(event[name])
        if "released" in event:
            parse_date(event["released"])
    except ValueError:
        return False
    return True


def parse_record(feed: str, rec: dict) -> tuple[list[dict], Counter]:
    """One raw collector record -> its valid events (contract format) and its counters (COUNTERS).

    The event time is the record's `requested_at`, as for producers on the real APIs.
    """
    counts = Counter(records=1)
    if not usable(feed, rec):
        counts["unusable"] += 1
        return [], counts
    ts = parsers.iso_utc(rec.get("requested_at"))
    body = rec["body"]
    if feed == "roblox_games":
        parsed = parsers.parse_roblox_games(body, ts)
    elif feed == "roblox_votes":
        parsed = parsers.parse_roblox_votes(body, ts)
    elif feed in ("steam_players", "steam_appdetails"):
        appid = _appid(rec.get("url"), "appid" if feed == "steam_players" else "appids")
        if appid is None:
            counts["dropped"] += 1
            return [], counts
        parse = parsers.parse_steam_players if feed == "steam_players" else parsers.parse_steam_appdetails
        parsed = parse(body, appid, ts)
    else:
        raise ValueError(f"feed {feed!r} carries no hourly or metadata fields")
    counts["dropped"] += parsed.dropped
    platform = platform_of(feed)
    out = []
    for obs in parsed.observations:
        for event in obs.events:
            if is_valid(platform, event) and _real_dates(event):
                out.append(event)
            else:
                counts["invalid"] += 1
    counts["events"] += len(out)
    return out, counts


def hourly_event(event: dict) -> tuple | None:
    """A valid `game` / `players` / `votes` event -> tuple in EVENT_FIELDS order (datetimes, absent = None);
    None for the kinds without hourly fields (`meta`, `sort`)."""
    if event["kind"] not in INPUT_KINDS:
        return None
    updated = event.get("updated")
    return (event["kind"], parse_utc(event["ts"]), event.get("playing"), event.get("players"),
            event.get("visits"), None if updated is None else parse_utc(updated), event.get("up"),
            event.get("down"))


class LatestMeta:
    """Latest `meta` observation per game, in the `games` field names and types (speed.parse).

    Speed's guarded upsert keeps the newest `observed_at` and replaces the whole field set; an equal
    `observed_at` does not overwrite, so the first one wins here too.
    """

    def __init__(self):
        self._items: dict[tuple, tuple[str, dict]] = {}  # key -> (ts string, event)

    def add(self, platform: str, event: dict) -> None:
        key = (platform, event["id"])
        current = self._items.get(key)
        # contract timestamps have one fixed format, so string order is time order; parsing waits for rows()
        if current is None or event["ts"] > current[0]:
            self._items[key] = (event["ts"], event)

    def rows(self) -> list[dict]:
        """One row per game: platform, id, observed_at and the present `games` fields, sorted by key."""
        out = []
        for (platform, gid), (_, event) in sorted(self._items.items()):
            meta = speed_event(platform, event)
            out.append({"platform": platform, "id": gid, "observed_at": meta.observed_at, **meta.fields})
        return out


def aggregate_window(events_by_game: dict, hours: list[datetime]) -> tuple[list[dict], list[dict]]:
    """Events per game ((platform, id) -> tuples in EVENT_FIELDS order) from `hours[0] - 1 h` to the end of
    `hours[-1]` -> (hourly rows, 5-minute bucket rows) of `hours` (ascending, consecutive).

    Hourly row: platform, id, hour_ts and the present game_metrics_hourly fields. Bucket row: platform, id,
    ts (bucket start), observed_at, players, visits (None when absent).
    """
    wanted = set(hours)
    hourly, buckets = [], []
    for (platform, gid), tuples in sorted(events_by_game.items()):
        events = [dict(zip(EVENT_FIELDS, t)) for t in dict.fromkeys(tuples)]  # exact copies dropped, as in batch
        for row in aggregate_game(events, hours):
            hourly.append({"platform": platform, "id": gid, **row})
        for obs in game_buckets(events):
            if hour_start(obs.observed_at) not in wanted:
                continue  # the predecessor hour only feeds new_visits
            buckets.append({"platform": platform, "id": gid, "ts": obs.bucket, "observed_at": obs.observed_at,
                            "players": obs.players, "visits": obs.visits})
    return hourly, buckets


def windows(first_hour: datetime, last_hour: datetime, size: int) -> list[list[datetime]]:
    """All hours from `first_hour` to `last_hour` (inclusive), cut into consecutive windows of `size` hours."""
    if size < 1:
        raise ValueError(f"window size must be at least 1 hour, got {size}")
    hours = []
    h = hour_start(first_hour)
    while h <= last_hour:
        hours.append(h)
        h += HOUR
    return [hours[i:i + size] for i in range(0, len(hours), size)]


@dataclass
class BuildResult:
    games: list[dict]
    counts: dict[str, Counter] = field(default_factory=dict)  # feed -> COUNTERS
    late_events: int = 0  # events of an hour already aggregated (left out; expected 0, see build)
    first_request: str | None = None  # earliest / latest `requested_at` of all records read
    last_request: str | None = None


def build(read_hour: Callable[[datetime], Iterable[tuple[str, dict]]], first_hour: datetime,
          last_hour: datetime, window_hours: int,
          on_window: Callable[[list[dict], list[dict]], None],
          on_day: Callable[[date, Counter], None] | None = None,
          on_events: Callable[[list[datetime], list[tuple[str, dict]]], None] | None = None) -> BuildResult:
    """Process the archive hour by hour.

    `read_hour(h)`: (feed, raw record) of the archive files of hour `h`. `on_window(hourly, buckets)`
    receives each window's rows, in time order. `on_day(day, counts)` is called after the last hour of each
    UTC day was read, with that day's counters summed over the feeds. `on_events(hours, events)`, when
    given, is called after `on_window` of the same window with its valid events, all kinds, as
    (platform, contract event) in read order (the demo backfill scores them as speed would).

    An event belongs to the hour of its `ts`. The collector files a record under the hour of its
    `requested_at`, which is the event time, so every event falls into the hour being read; an event of
    an hour whose window was already aggregated is counted in `late_events` and left out.
    """
    buffer: dict[datetime, dict[tuple, list[tuple]]] = {}
    metas = LatestMeta()
    result = BuildResult(games=[])
    day = Counter()
    for hours in windows(first_hour, last_hour, window_hours):
        window_events: list[tuple[str, dict]] = []
        for h in hours:
            for feed, rec in read_hour(h):
                events, counts = parse_record(feed, rec)
                result.counts.setdefault(feed, Counter()).update(counts)
                day.update(counts)
                requested = parsers.iso_utc(rec.get("requested_at"))
                if requested is not None:
                    if result.first_request is None or requested < result.first_request:
                        result.first_request = requested
                    if result.last_request is None or requested > result.last_request:
                        result.last_request = requested
                platform = platform_of(feed)
                for event in events:
                    if event["kind"] == "meta":
                        metas.add(platform, event)
                        if on_events is not None:
                            window_events.append((platform, event))
                        continue
                    tup = hourly_event(event)
                    if tup is None:
                        continue
                    event_hour = hour_start(tup[1])
                    if event_hour < hours[0]:
                        result.late_events += 1
                        continue
                    buffer.setdefault(event_hour, {}).setdefault((platform, event["id"]), []).append(tup)
                    if on_events is not None:
                        window_events.append((platform, event))
            if on_day is not None and (h.hour == 23 or h == hours[-1] and h + HOUR > last_hour):
                on_day(h.date(), day)
                day = Counter()
        merged: dict[tuple, list[tuple]] = {}
        for h in [hours[0] - HOUR, *hours]:
            for key, tuples in buffer.get(h, {}).items():
                merged.setdefault(key, []).extend(tuples)
        on_window(*aggregate_window(merged, hours))
        if on_events is not None:
            on_events(hours, window_events)
        for h in [h for h in buffer if h < hours[-1]]:
            del buffer[h]  # the last hour stays as the predecessor of the next window
    result.games = metas.rows()
    return result
