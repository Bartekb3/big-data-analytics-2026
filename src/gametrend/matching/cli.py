"""Command line of matching: `run` (rebuild bv_matches), `export` (labelling files), `evaluate` (recall, precision).

Commands and settings: architecture/RUNNING.md.
"""

import argparse
import logging
import sys
from pathlib import Path

from . import config

log = logging.getLogger("gametrend.matching")


def parse_args(argv=None):
    p = argparse.ArgumentParser(prog="python -m gametrend.matching",
                                description="Steam -> Roblox clone matching.")
    sub = p.add_subparsers(dest="command", required=True)
    for name, text in (("run", "search every candidate and rebuild bv_matches"),
                       ("export", "search and score every candidate, write the labelling files (no MongoDB write)")):
        s = sub.add_parser(name, help=text)
        s.add_argument("--api-url", help=f"base URL of the search API (default: MATCHING_API_URL or "
                                         f"{config.DEFAULT_API_URL})")
        if name == "run":
            s.add_argument("--threshold-tracked", type=float,
                           help=f"minimum confidence of tracked hits (default: MATCHING_THRESHOLD_TRACKED or "
                                f"{config.DEFAULT_THRESHOLD_TRACKED})")
            s.add_argument("--threshold-untracked", type=float,
                           help=f"minimum confidence of untracked hits (default: MATCHING_THRESHOLD_UNTRACKED or "
                                f"{config.DEFAULT_THRESHOLD_UNTRACKED})")
        else:
            s.add_argument("--out", default=config.DEFAULT_EXPORT_DIR, help="output directory (default: %(default)s)")
            s.add_argument("--force", action="store_true", help="overwrite existing files")
            s.add_argument("--dataset", help="read games and data time from the archive dataset in this directory "
                                             "(gametrend.ml.build_dataset output) instead of MongoDB")
    e = sub.add_parser("evaluate", help="recall and precision per threshold, precision per confidence bin, "
                                        "from a labelled sample.csv")
    e.add_argument("labels", help="labelled sample.csv")
    return p.parse_args(argv)


def _connect(settings):
    from pymongo import MongoClient

    from .store import MatchStore

    client = MongoClient(settings.mongo_uri, tz_aware=True)
    return client, MatchStore(client, client[settings.database])


def main(argv=None) -> int:
    logging.basicConfig(level=logging.INFO, stream=sys.stderr,
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    args = parse_args(argv)
    if args.command == "evaluate":
        from .evaluate import LabelError, format_recall, format_table, precision_table, read_rows, recall_table
        try:
            rows = read_rows(Path(args.labels))
            stats = precision_table(rows)
            recall = recall_table(rows)
        except (OSError, LabelError) as exc:
            log.error("%s", exc)
            return 1
        current = {"tracked": config.DEFAULT_THRESHOLD_TRACKED, "untracked": config.DEFAULT_THRESHOLD_UNTRACKED}
        print("Recall per threshold (main metric; * = default threshold):")
        print("\n".join(format_recall(recall, current)))
        print()
        print("Precision per confidence bin:")
        print("\n".join(format_table(stats)))
        return 0

    from .export import ExportExists, check_overwrite, write_export
    from .run import MatchingError, collect, run_matching
    from .search import HttpSearcher, SearchError

    try:
        dataset = getattr(args, "dataset", None)
        settings = config.settings_from_env(api_url=args.api_url,
                                            threshold_tracked=getattr(args, "threshold_tracked", None),
                                            threshold_untracked=getattr(args, "threshold_untracked", None),
                                            require_mongo=not dataset)
        if args.command == "export":
            check_overwrite(Path(args.out), args.force)  # before the searches, not after them
    except (ValueError, ExportExists) as exc:
        log.error("%s", exc)
        return 1
    if dataset:
        from .dataset_store import DatasetStore
        try:
            client, store = None, DatasetStore(Path(dataset))
        except FileNotFoundError as exc:
            log.error("%s", exc)
            return 1
    else:
        client, store = _connect(settings)
    searcher = HttpSearcher(settings.search_url)
    try:
        if args.command == "run":
            report = run_matching(store, searcher, settings.thresholds)
            log.info("%s", report.format())
            return 0
        collected = collect(store, searcher)
        log.info("%s", collected.summary())
        counts = write_export(collected, Path(args.out), force=args.force)
        log.info("written to %s: %s", args.out, ", ".join(f"{k} {v} rows" for k, v in counts.items()))
        return 0
    except (SearchError, MatchingError, ExportExists) as exc:
        log.error("%s; bv_matches unchanged", exc)
        return 1
    finally:
        if client is not None:
            client.close()
