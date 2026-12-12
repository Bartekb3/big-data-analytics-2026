"""Daily retraining, a step of the batch cycle (architecture/ml/README.md#training-runs, Daily retraining).

`retrain_step` decides with event time only (AGENTS.md rule 8), from the latest hourly aggregate and the
models already in MongoDB, so a restart or a repeated cycle is safe:
- E: the latest day whose end + 3 h is covered by closed hours (training.evaluation_day);
- per model and platform: train only when there is no `retrain` document for that E yet, so a pair that
  failed is retried in the next cycle without retraining the others;
- per platform: E must be complete and the 3 hours after it present; the training days are the complete
  days among the 6 before E, at least 2; otherwise the platform's pairs wait (warning once per E).
A run writes the documents of each pair in one transaction (`model_coeffs` and `model_health` together),
upserts on the unique keys. The collaborators are injected, so the step is tested without MongoDB and Spark.
"""

import logging
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta

from ..common.features import check_model
from . import config
from .training import (PAIRS, PROJECTION_HORIZON, PairResult, complete_days, day_end, evaluation_day,
                       hours_by_platform, missing_hours, read_ranges, retrain_days, train_run)

log = logging.getLogger("gametrend.ml.retrain")

SOURCE = "retrain"
HOUR = timedelta(hours=1)


@dataclass
class RetrainReport:
    e: date | None = None
    trained: list = field(default_factory=list)   # (model, platform)
    skipped: list = field(default_factory=list)   # (model, platform, reason)
    note: str = ""

    def format(self) -> str:
        if self.e is None:
            return f"retrain: {self.note}"
        parts = [f"retrain: E={self.e.isoformat()}"]
        if self.note:
            parts.append(self.note)
        if self.trained:
            parts.append("trained " + ", ".join(f"{m}/{p}" for m, p in self.trained))
        if self.skipped:
            parts.append("waiting " + ", ".join(f"{m}/{p}" for m, p, _ in self.skipped))
        return " ".join(parts)


def platform_days(hours: set[datetime], e: date, min_hours: int) -> tuple[list[date] | None, str]:
    """Training days of one platform for E, or None with the reason."""
    complete = complete_days(hours, min_hours)
    if e not in complete:
        return None, f"evaluation day {e} is incomplete"
    gaps = missing_hours(hours, day_end(e), PROJECTION_HORIZON)
    if gaps:
        return None, f"hours after {e} missing: {', '.join(g.isoformat() for g in gaps)}"
    days = retrain_days(e, complete)
    if days is None:
        return None, f"fewer than {config.MIN_TRAIN_DAYS} complete training days before {e}"
    return days, ""


def retrain_step(last_hour: datetime | None, models, source, fit, warned: set,
                 min_hours: int = config.MIN_HOURS_PER_DAY, min_rows: int = config.MIN_TRAIN_ROWS,
                 logger=log) -> RetrainReport:
    """One retraining check. `last_hour`: the latest `hour_ts` in game_metrics_hourly; `models`:
    has_coeffs(model, platform, source, trained_at) / write(PairResult); `source`: load(Ranges) ->
    TrainingData; `fit`: training.Fit; `warned`: (model, platform, E, reason) already logged, kept by
    the caller across cycles."""
    report = RetrainReport()
    if last_hour is None:
        report.note = "no hourly aggregates yet"
        return report
    e = evaluation_day(last_hour + HOUR)
    report.e = e
    todo = [(m, p) for m, p in PAIRS if not models.has_coeffs(m, p, SOURCE, day_end(e))]
    if not todo:
        report.note = "up to date"
        return report

    data = source.load(read_ranges(e - config.MAX_TRAIN_DAYS * timedelta(days=1), e))
    hours = hours_by_platform(data.hourly)
    train_days, waiting = {}, []
    for platform in sorted({p for _, p in todo}):
        days, reason = platform_days(hours.get(platform, set()), e, min_hours)
        if days is None:
            waiting.extend((m, p, reason) for m, p in todo if p == platform)
        else:
            train_days[platform] = days
    pairs = [(m, p) for m, p in todo if p in train_days]
    result = train_run(data, e, train_days, SOURCE, fit, pairs=pairs, min_rows=min_rows) if pairs else None
    if result is not None:
        for r in result.results:
            models.write(r)
            report.trained.append((r.model, r.platform))
        waiting.extend(result.skipped)
    report.skipped = waiting
    for m, p, reason in waiting:
        key = (m, p, e, reason)
        if key not in warned:
            warned.add(key)
            logger.warning("retrain %s/%s for %s: %s; speed keeps the previous model", m, p, e, reason)
    return report


class MongoModelStore:
    """`model_coeffs` / `model_health` of the retraining (contract: architecture/contracts/mongodb-collections.md)."""

    def __init__(self, client, db):
        self.client = client
        self.db = db

    def has_coeffs(self, model: str, platform: str, source: str, trained_at: datetime) -> bool:
        key = {"model": model, "platform": platform, "source": source, "trained_at": trained_at}
        return self.db["model_coeffs"].find_one(key, {"_id": 1}) is not None

    def write(self, result: PairResult) -> None:
        """The documents of one pair in one transaction; whole-document upserts on the unique keys.
        A model that does not fit the common feature functions raises InvalidModel and is not written."""
        c = result.coeffs
        check_model(c)
        coeffs_key = {k: c[k] for k in ("model", "platform", "source", "trained_at")}

        def txn(session):
            self.db["model_coeffs"].replace_one(coeffs_key, c, upsert=True, session=session)
            if result.health is not None:
                h = result.health
                key = {k: h[k] for k in ("platform", "source", "evaluated_at")}
                self.db["model_health"].replace_one(key, h, upsert=True, session=session)

        with self.client.start_session() as session:
            session.with_transaction(txn)
