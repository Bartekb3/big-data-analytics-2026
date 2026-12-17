"""Bootstrap training run: python -m gametrend.ml.bootstrap [--data DIR] [--out FILE].

Design: architecture/ml/README.md#training-runs (Bootstrap run). Step 2 of the bootstrap, after
build_dataset.py: reads the archive dataset (FileSource), checks that it is a complete build covering
the fixed days of config.py, trains on Spark (one local SparkSession, so it runs in the Spark image) and
writes the `model_coeffs` and `model_health` documents with `source = 'bootstrap'` to
infra/models/bootstrap.json in canonical Extended JSON (Date, int and double keep their BSON types),
which mongo-init loads. Writes no database. Any problem is an error and leaves the old file in place.
"""

import argparse
import logging
import os
import sys
from datetime import date, datetime, timedelta
from pathlib import Path

from ..common.features import InvalidModel, check_model
from . import config
from .sources import FileSource, ManifestError
from .training import (PLATFORMS, PROJECTION_HORIZON, RunResult, TrainingData, complete_days, day_end, day_start,
                       hours_by_platform, missing_hours, read_ranges, train_run)

log = logging.getLogger("gametrend.ml.bootstrap")

SOURCE = "bootstrap"
HOUR = timedelta(hours=1)


class BootstrapError(Exception):
    pass


def manifest_problems(manifest: dict, train_days: list[date], e: date) -> list[str]:
    """The archive range of the manifest must cover the first training day up to the end of E + 3 h."""
    try:
        first = datetime.fromisoformat(manifest["archive"]["first_hour"])
        last = datetime.fromisoformat(manifest["archive"]["last_hour"])
    except (KeyError, TypeError, ValueError) as exc:
        return [f"manifest without a readable archive range: {exc!r}"]
    problems = []
    if first > day_start(train_days[0]):
        problems.append(f"archive starts at {first.isoformat()}, after the first training day {train_days[0]}")
    if last + HOUR < day_end(e) + PROJECTION_HORIZON:
        problems.append(f"archive ends with hour {last.isoformat()}, before the end of {e} + 3 h")
    return problems


def data_problems(data: TrainingData, train_days: list[date], e: date,
                  min_hours: int = config.MIN_HOURS_PER_DAY) -> list[str]:
    """Every training day and E complete in the hourly rows of each platform, and the 3 hours after E
    present (the projection targets of the last hours of E)."""
    hours = hours_by_platform(data.hourly)
    problems = []
    for platform in PLATFORMS:
        h = hours.get(platform, set())
        complete = complete_days(h, min_hours)
        for d in [*train_days, e]:
            if d not in complete:
                n = sum(1 for x in h if x.date() == d)
                problems.append(f"{platform}: {d} has {n} hours with hourly rows, minimum {min_hours}")
        gaps = missing_hours(h, day_end(e), PROJECTION_HORIZON)
        if gaps:
            problems.append(f"{platform}: no hourly rows in {', '.join(g.isoformat() for g in gaps)} (after {e})")
    return problems


def output_document(result: RunResult) -> dict:
    return {"model_coeffs": [r.coeffs for r in result.results],
            "model_health": [r.health for r in result.results if r.health is not None]}


def dumps(doc: dict) -> str:
    from bson.json_util import CANONICAL_JSON_OPTIONS, dumps as ejson_dumps

    return ejson_dumps(doc, json_options=CANONICAL_JSON_OPTIONS, indent=2) + "\n"


def summary(result: RunResult) -> list[str]:
    lines = []
    for r in result.results:
        c = r.coeffs
        quality = ""
        if "n_eval" in c:
            for label, s in (("model", ""), ("trailing", "_trailing")):
                quality += (f" {label}: mae={c[f'mae{s}']:.1f} rmse={c[f'rmse{s}']:.1f}"
                            f" r2(log)={c.get(f'r2{s}', float('nan')):.3f}")
            quality += f" n_eval={c['n_eval']}"
        if r.health is not None:
            h = r.health
            for k in ("model", "now", "yesterday"):
                quality += (f" {k}: mae={h[f'mae_{k}']:.2f} rmse={h[f'rmse_{k}']:.2f}"
                            f" r2(log)={h.get(f'r2_{k}', float('nan')):.3f}")
            quality += f" n={h['n']}"
        lines.append(f"{r.model}/{r.platform}:{quality or ' no evaluation targets'}")
    return lines


def run(data_dir: Path, out: Path, fit, train_days=config.BOOTSTRAP_TRAIN_DAYS,
        e: date = config.BOOTSTRAP_EVAL_DAY) -> RunResult:
    """Check, train, write `out`. `fit`: training.Fit (Spark in main, a stand-in in tests)."""
    train_days = sorted(train_days)
    source = FileSource(data_dir)
    try:
        manifest = source.manifest()
    except ManifestError as exc:
        raise BootstrapError(str(exc)) from exc
    problems = manifest_problems(manifest, train_days, e)
    if problems:
        raise BootstrapError("; ".join(problems))
    data = source.load(read_ranges(train_days[0], e))
    problems = data_problems(data, train_days, e)
    if problems:
        raise BootstrapError("; ".join(problems))
    result = train_run(data, e, {p: train_days for p in PLATFORMS}, SOURCE, fit)
    if result.skipped:
        raise BootstrapError("; ".join(f"{m}/{p}: {why}" for m, p, why in result.skipped))
    for r in result.results:
        try:
            check_model(r.coeffs)
        except InvalidModel as exc:
            raise BootstrapError(f"{r.model}/{r.platform}: {exc}") from exc
    out.parent.mkdir(parents=True, exist_ok=True)
    tmp = out.with_name(out.name + ".tmp")
    tmp.write_text(dumps(output_document(result)), encoding="utf-8")
    os.replace(tmp, out)
    return result


def parse_args(argv=None):
    p = argparse.ArgumentParser(prog="python -m gametrend.ml.bootstrap",
                                description="Train the bootstrap models on the archive dataset.")
    p.add_argument("--data", default=config.DEFAULT_OUT_DIR,
                   help="archive dataset directory of build_dataset (default: %(default)s)")
    p.add_argument("--out", default=config.BOOTSTRAP_FILE, help="output file (default: %(default)s)")
    return p.parse_args(argv)


def main(argv=None) -> int:
    logging.basicConfig(level=logging.INFO, stream=sys.stderr,
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    args = parse_args(argv)
    from pyspark.sql import SparkSession  # only in the Spark image

    from .spark_fit import spark_fit

    spark = SparkSession.builder.appName("gametrend-ml-bootstrap").getOrCreate()
    try:
        result = run(Path(args.data), Path(args.out), spark_fit(spark))
    except BootstrapError as exc:
        log.error("%s", exc)
        return 1
    finally:
        spark.stop()
    for line in summary(result):
        log.info("%s", line)
    log.info("written %s", args.out)
    return 0


if __name__ == "__main__":
    sys.exit(main())
