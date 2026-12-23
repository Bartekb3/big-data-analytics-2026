from dataclasses import replace

import pytest

from gametrend.matching.scoring import (DescriptionModel, RobloxGame, above_threshold, confidence,
                                        date_rule_passes, score_pairs, to_roblox_game)

from .helpers import GARDEN, day, repo_steam_game, roblox_games, search_hits

GROW_A_GARDEN = 7436755782  # first recorded search hit, also in the recorded /v1/games answer


def test_confidence_mixes_title_and_description_or_uses_the_title_alone():
    assert confidence(0.8, 0.4) == pytest.approx(0.6)
    assert confidence(0.8, None) == 0.8


def test_date_rule():
    created = RobloxGame(1, "d", day(2025, 3, 25))
    assert date_rule_passes(GARDEN, created)  # released 2025-01-10
    assert not date_rule_passes(replace(GARDEN, released=day(2025, 3, 26)), created)
    assert not date_rule_passes(replace(GARDEN, released=created.created), created)  # same instant is not after
    assert date_rule_passes(GARDEN, RobloxGame(1, "d", None))  # no created: rule not applicable


def test_to_roblox_game_keeps_missing_fields_absent():
    assert to_roblox_game({"platform": "roblox", "id": 5}) == RobloxGame(5, None, None)


def test_description_similarity_on_recorded_descriptions():
    garden = roblox_games()[GROW_A_GARDEN].description
    brookhaven = roblox_games()[1686885941].description
    repo = repo_steam_game().description
    model = DescriptionModel([GARDEN.description, repo, garden, brookhaven])
    close = model.similarity(GARDEN.description, garden)
    far = model.similarity(repo, garden)
    assert 0.0 < close <= 1.0
    assert far < close
    assert model.similarity(GARDEN.description, GARDEN.description) == pytest.approx(1.0)


def test_description_similarity_is_absent_when_a_description_is_empty():
    model = DescriptionModel(["some text here"])
    assert model.similarity("some text here", "") is None
    assert model.similarity(None, "some text here") is None
    assert model.similarity("   ", "some text here") is None


def test_description_model_without_vocabulary_scores_zero():
    assert DescriptionModel([]).similarity("a b", "c d") == 0.0
    assert DescriptionModel(["the and of"]).similarity("the and of", "the and of") == 0.0


def test_score_pairs_tracked_and_untracked_hits():
    hits = search_hits()
    scored = score_pairs([GARDEN], {GARDEN.id: hits}, roblox_games())
    assert scored.dropped_by_date == 0
    assert len(scored.pairs) == 40
    by_id = {p.hit.roblox_id: p for p in scored.pairs}
    tracked = by_id[GROW_A_GARDEN]
    assert tracked.tracked and tracked.roblox is not None
    assert tracked.title_score == 1.0
    assert tracked.desc_score is not None and tracked.desc_score > 0
    assert tracked.confidence == pytest.approx(0.5 + 0.5 * tracked.desc_score)
    untracked = by_id[10768292556]  # "[🌱] Grow a Plant", not in games
    assert not untracked.tracked and untracked.desc_score is None
    assert untracked.confidence == untracked.title_score


def test_tracked_hit_created_before_the_steam_release_is_dropped():
    late = replace(GARDEN, released=day(2025, 6, 1))  # Grow a Garden was created 2025-03-25
    scored = score_pairs([late], {late.id: search_hits()}, roblox_games())
    assert scored.dropped_by_date == 1
    assert GROW_A_GARDEN not in {p.hit.roblox_id for p in scored.pairs}
    assert len(scored.pairs) == 39


def test_candidate_without_description_scores_title_only():
    plain = replace(GARDEN, description=None)
    pair = next(p for p in score_pairs([plain], {plain.id: search_hits()}, roblox_games()).pairs
                if p.hit.roblox_id == GROW_A_GARDEN)
    assert pair.tracked and pair.desc_score is None and pair.confidence == 1.0


def test_candidate_without_hits_gives_no_pairs():
    assert score_pairs([GARDEN], {}, roblox_games()).pairs == []


def test_threshold_keeps_pairs_at_or_above_the_threshold_of_their_group():
    from gametrend.matching.config import Thresholds
    pairs = score_pairs([GARDEN], {GARDEN.id: search_hits()}, roblox_games()).pairs
    kept = above_threshold(pairs, Thresholds(tracked=0.8, untracked=0.8))
    assert kept and all(p.confidence >= 0.8 for p in kept)
    assert len(above_threshold(pairs, Thresholds(tracked=0.0, untracked=0.0))) == len(pairs)
    only_tracked = above_threshold(pairs, Thresholds(tracked=0.0, untracked=1.0))
    assert all(p.tracked or p.confidence >= 1.0 for p in only_tracked)
    assert {p.hit.roblox_id for p in pairs if p.tracked} <= {p.hit.roblox_id for p in only_tracked}
