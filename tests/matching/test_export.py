import csv
from collections import Counter
from datetime import timedelta

import pytest

from gametrend.matching.candidates import SteamGame
from gametrend.matching.export import (CANDIDATES_FILE, PAIRS_FILE, SAMPLE_COLUMNS, SAMPLE_FILE, ExportExists,
                                       bin_labels, bin_of, candidate_rows, pair_row, sample_rows,
                                       stratified_sample, write_export)
from gametrend.matching.run import Collected
from gametrend.matching.scoring import Pair, RobloxGame, Scored, score_pairs
from gametrend.matching.search import Hit

from .helpers import GARDEN, day, roblox_games, search_hits

NOW = day(2026, 11, 11) + timedelta(hours=17)


def test_bins():
    assert bin_labels() == ["<0.5", "0.5-0.6", "0.6-0.7", "0.7-0.8", "0.8-0.9", "0.9-1.0"]
    assert bin_of(0.0) == "<0.5" and bin_of(0.4999) == "<0.5"
    assert bin_of(0.5) == "0.5-0.6" and bin_of(0.8) == "0.8-0.9"
    assert bin_of(0.95) == "0.9-1.0" and bin_of(1.0) == "0.9-1.0"


def _pairs(n_by_cell: dict[tuple[bool, float], int]) -> list[Pair]:
    pairs, rid = [], 0
    for (tracked, conf), n in n_by_cell.items():
        for _ in range(n):
            rid += 1
            pairs.append(Pair(steam=GARDEN, hit=Hit(rid, f"g{rid}"), tracked=tracked, title_score=conf,
                              confidence=conf, desc_score=conf if tracked else None))
    return pairs


def test_sample_draws_per_group_and_bin_and_takes_small_bins_whole():
    pairs = _pairs({(True, 0.95): 30, (True, 0.55): 3, (True, 0.1): 100,
                    (False, 0.95): 12, (False, 0.75): 50, (False, 0.2): 2})
    sample = stratified_sample(pairs, per_bin=10, below=5)
    cells = Counter((p.tracked, bin_of(p.confidence)) for p, _ in sample)
    assert cells == {(True, "0.9-1.0"): 10, (True, "0.5-0.6"): 3, (True, "<0.5"): 5,
                     (False, "0.9-1.0"): 10, (False, "0.7-0.8"): 10, (False, "<0.5"): 2}
    sizes = {(p.tracked, bin_of(p.confidence)): n for p, n in sample}
    assert sizes[(True, "0.9-1.0")] == 30 and sizes[(True, "0.5-0.6")] == 3 and sizes[(False, "0.7-0.8")] == 50


def test_sample_is_reproducible_and_independent_of_input_order():
    pairs = _pairs({(True, 0.95): 40, (False, 0.65): 40})
    a = [p.key for p, _ in stratified_sample(pairs, seed=7)]
    b = [p.key for p, _ in stratified_sample(list(reversed(pairs)), seed=7)]
    assert a == b
    assert a != [p.key for p, _ in stratified_sample(pairs, seed=8)]


def test_rows_on_recorded_hits():
    pairs = score_pairs([GARDEN], {GARDEN.id: search_hits()}, roblox_games()).pairs
    tracked = next(p for p in pairs if p.tracked)
    row = pair_row(tracked)
    assert row["group"] == "tracked" and row["steam_released"] == "2025-01-10"
    assert row["roblox_created"] == "2025-03-25"
    assert row["roblox_url"] == "https://www.roblox.com/games/126884695634066/Grow-a-Garden"
    assert row["desc_score"] != "" and row["roblox_description"].startswith("🍅Welcome")
    untracked = pair_row(next(p for p in pairs if not p.tracked))
    assert untracked["desc_score"] == "" and untracked["roblox_created"] == "" and untracked["roblox_description"] == ""
    rows = sample_rows(pairs)
    assert all(r["label"] == "" and set(r) == set(SAMPLE_COLUMNS) for r in rows)


def _collected():
    other = SteamGame(222, "Nothing Found", NOW - timedelta(days=2))
    hits = {GARDEN.id: search_hits(), other.id: []}
    return Collected(now=NOW, candidates=[GARDEN, other], hits=hits,
                     scored=score_pairs([GARDEN, other], hits, roblox_games()))


def test_candidate_rows_split_searched_and_empty():
    rows = candidate_rows(_collected())
    assert [(r["steam_id"], r["search"], r["hits"], r["tracked_hits"]) for r in rows] == \
        [(111, "hits", 40, 1), (222, "empty", 0, 0)]


def test_write_export_and_refuse_overwrite(tmp_path):
    counts = write_export(_collected(), tmp_path)
    assert counts[PAIRS_FILE] == 40 and counts[CANDIDATES_FILE] == 2
    with (tmp_path / SAMPLE_FILE).open(encoding="utf-8-sig", newline="") as f:
        rows = list(csv.DictReader(f))
    assert len(rows) == counts[SAMPLE_FILE] and rows[0]["label"] == ""
    (tracked,) = [r for r in rows if r["group"] == "tracked"]  # the only tracked pair: its bin is taken whole
    assert tracked["roblox_name"] == "[🎃] Grow a Garden 🌶️"  # emoji survive the round trip
    with pytest.raises(ExportExists):
        write_export(_collected(), tmp_path)
    write_export(_collected(), tmp_path, force=True)


def test_empty_scored_set_exports_headers_only(tmp_path):
    c = Collected(now=NOW, candidates=[], hits={}, scored=Scored(pairs=[], dropped_by_date=0))
    assert write_export(c, tmp_path)[SAMPLE_FILE] == 0
    assert (tmp_path / SAMPLE_FILE).read_text(encoding="utf-8-sig").startswith("group,bin,bin_pairs")


def test_roblox_game_without_description_exports_empty_text():
    pair = Pair(steam=GARDEN, hit=Hit(1, "x"), tracked=True, title_score=1.0, confidence=1.0,
                roblox=RobloxGame(1, None, None))
    assert pair_row(pair)["roblox_description"] == ""
