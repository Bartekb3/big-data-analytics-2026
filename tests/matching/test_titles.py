from gametrend.matching.titles import core_tokens, normalize_title, title_score


def test_normalize_removes_tags_emoji_and_punctuation():
    assert normalize_title("[🎃] Grow a Garden 🌶️") == ["grow", "a", "garden"]
    assert normalize_title("[UPD 3 🔥] Grow A Dragon") == ["grow", "a", "dragon"]
    assert normalize_title("[⏳ 12H] [UPD] Create Pottery!") == ["create", "pottery"]
    assert normalize_title("R.E.P.O.") == ["r", "e", "p", "o"]
    assert normalize_title("Grow a Tornado (Custom Interceptors)") == ["grow", "a", "tornado"]
    assert normalize_title("Hollow Knight™: Silksong®") == ["hollow", "knight", "silksong"]


def test_stopwords_are_removed_unless_nothing_else_is_left():
    assert core_tokens(["pet", "simulator"]) == ["pet"]
    assert core_tokens(["the", "game"]) == ["the", "game"]


def test_title_score_on_recorded_search_titles():
    assert title_score("Grow a Garden", "[🎃] Grow a Garden 🌶️") == 1.0
    assert title_score("Garden Simulator", "Grow a Garden") == 1.0  # generic word does not count
    assert title_score("Grow a Garden", "Build An Ant Empire") < 0.5
    near = title_score("Grow a Garden", "Grow A Candy Garden 🍭")
    assert 0.5 < near <= 1.0


def test_title_score_is_zero_for_a_title_without_words():
    assert title_score("🎃🎃", "Grow a Garden") == 0.0
    assert title_score("Grow a Garden", "[UPD]") == 0.0


def test_title_score_is_symmetric_and_bounded():
    a, b = "Grow a Garden", "[UPDT] Steal to Grow a Garden"
    assert title_score(a, b) == title_score(b, a)
    assert 0.0 <= title_score(a, b) <= 1.0
