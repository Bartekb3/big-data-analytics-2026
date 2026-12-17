from gametrend.speed.models import select_models

from .helpers import model_doc, t

PR = ("projection_3h", "roblox")


def test_latest_retrain_wins_even_when_the_bootstrap_is_later():
    docs = [model_doc(source="retrain", trained_at=t("00:00", day=3), coeffs={"level": 1.0}),
            model_doc(source="retrain", trained_at=t("00:00", day=4), coeffs={"level": 2.0}),
            model_doc(source="bootstrap", trained_at=t("00:00", day=9), coeffs={"level": 3.0})]
    models = select_models(docs)
    assert models.get(*PR).coeffs["level"] == 2.0
    assert models.labels[PR] == "retrain 2026-11-04 00:00"
    assert models.invalid == []


def test_without_a_retrain_the_latest_bootstrap_is_chosen():
    docs = [model_doc(source="bootstrap", trained_at=t("00:00", day=2), coeffs={"level": 1.0}),
            model_doc(source="bootstrap", trained_at=t("00:00", day=5), coeffs={"level": 5.0})]
    assert select_models(docs).get(*PR).coeffs["level"] == 5.0


def test_per_model_and_platform():
    docs = [model_doc(platform="steam", source="bootstrap", coeffs={"level": 1.0}),
            model_doc(model="expected_players", source="retrain", coeffs={"age_days": 0.1}, genre_levels=["A", "B"])]
    models = select_models(docs)
    assert models.get("projection_3h", "steam").source == "bootstrap"
    assert models.get("expected_players", "roblox").genre_levels == ["A", "B"]
    assert models.get(*PR) is None and models.labels[PR] == "none"


def test_an_invalid_chosen_model_is_no_model_without_fallback():
    broken = model_doc(source="retrain", trained_at=t("00:00", day=5), coeffs={"level": 1.0})
    broken["coeffs"].pop("intercept")
    docs = [broken,
            model_doc(source="retrain", trained_at=t("00:00", day=4), coeffs={"level": 2.0}),
            model_doc(source="bootstrap", coeffs={"level": 3.0})]
    models = select_models(docs)
    assert models.get(*PR) is None
    assert models.labels[PR] == "invalid (retrain 2026-11-05 00:00)"
    assert len(models.invalid) == 1 and "intercept" in models.invalid[0] and "treated as no model" in models.invalid[0]


def test_a_document_that_cannot_be_ordered_is_reported_and_ignored():
    odd = model_doc(source="manual", coeffs={"level": 9.0})
    no_date = model_doc(source="retrain", coeffs={"level": 8.0})
    no_date["trained_at"] = "2026-11-05"
    models = select_models([odd, no_date, model_doc(source="bootstrap", coeffs={"level": 1.0})])
    assert models.get(*PR).coeffs["level"] == 1.0
    assert len(models.invalid) == 2


def test_unknown_pairs_are_ignored():
    models = select_models([model_doc(model="expected_players", platform="steam", coeffs={"age_days": 1.0})])
    assert models.chosen == {} and models.invalid == []
    assert set(models.labels.values()) == {"none"}
