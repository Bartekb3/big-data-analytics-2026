"""Which model speed scores with (architecture/speed/README.md, Scoring; model selection rule in
architecture/contracts/mongodb-collections.md#model_coeffs).

Pure: the `model_coeffs` documents in, the chosen model per (model, platform) out. A chosen document that does
not fit the common feature functions (common.features.check_model) counts as no model: the fields it would
give stay absent, and the reason goes to the log. There is no fallback to another document.
"""

from dataclasses import dataclass, field
from datetime import datetime

from ..common.features import MODEL_PAIRS, InvalidModel, check_model

MODEL_COEFFS = "model_coeffs"
MODEL_PROJECTION = {"_id": 0, "model": 1, "platform": 1, "source": 1, "trained_at": 1, "coeffs": 1,
                    "preprocessing": 1}
SOURCE_ORDER = ("retrain", "bootstrap")  # the selection rule: source decides before trained_at

Pair = tuple[str, str]


@dataclass(frozen=True)
class Model:
    model: str
    platform: str
    source: str
    trained_at: datetime
    coeffs: dict
    genre_levels: list = field(default_factory=list)

    @property
    def label(self) -> str:
        return f"{self.source} {self.trained_at:%Y-%m-%d %H:%M}"


@dataclass
class ModelSet:
    chosen: dict = field(default_factory=dict)     # pair -> Model
    labels: dict = field(default_factory=dict)     # pair -> log label for every pair of MODEL_PAIRS
    invalid: list = field(default_factory=list)    # reasons, for the warning

    def get(self, model: str, platform: str) -> Model | None:
        return self.chosen.get((model, platform))


def _candidate(doc: dict) -> bool:
    return doc.get("source") in SOURCE_ORDER and isinstance(doc.get("trained_at"), datetime)


def select_models(docs) -> ModelSet:
    """Per (model, platform): the `retrain` document with the latest `trained_at`, otherwise the latest
    `bootstrap` document; then checked against the feature functions."""
    out = ModelSet()
    by_pair: dict[Pair, list[dict]] = {}
    for doc in docs:
        pair = (doc.get("model"), doc.get("platform"))
        if pair not in MODEL_PAIRS:
            continue
        if not _candidate(doc):
            out.invalid.append(f"{pair[0]}/{pair[1]}: document without a known source or a trained_at date, ignored")
            continue
        by_pair.setdefault(pair, []).append(doc)
    for pair in MODEL_PAIRS:
        name = f"{pair[0]}/{pair[1]}"
        docs_of_pair = by_pair.get(pair, [])
        chosen = None
        for source in SOURCE_ORDER:
            of_source = [d for d in docs_of_pair if d["source"] == source]
            if of_source:
                chosen = max(of_source, key=lambda d: d["trained_at"])
                break
        if chosen is None:
            out.labels[pair] = "none"
            continue
        label = f"{chosen['source']} {chosen['trained_at']:%Y-%m-%d %H:%M}"
        try:
            check_model(chosen)
        except InvalidModel as exc:
            out.labels[pair] = f"invalid ({label})"
            out.invalid.append(f"{name} {label}: {exc}; treated as no model")
            continue
        model = Model(pair[0], pair[1], chosen["source"], chosen["trained_at"], dict(chosen["coeffs"]),
                      list(chosen["preprocessing"].get("genre_levels") or []))
        out.chosen[pair] = model
        out.labels[pair] = model.label
    return out
