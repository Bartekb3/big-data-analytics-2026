"""Labelling export: all scored pairs, a stratified sample with an empty `label` column, the candidates.

Pure functions build the rows; `write_export` writes the CSV files. Design: architecture/matching/README.md#evaluation.
"""

import csv
import random
from pathlib import Path

from . import config
from .run import Collected
from .scoring import Pair

PAIRS_FILE = "pairs.csv"
SAMPLE_FILE = "sample.csv"
CANDIDATES_FILE = "candidates.csv"
GROUPS = ("tracked", "untracked")
PAIR_COLUMNS = ("group", "bin", "steam_id", "steam_name", "steam_released", "roblox_id", "roblox_name",
                "roblox_created", "roblox_url", "title_score", "desc_score", "confidence",
                "steam_description", "roblox_description")
SAMPLE_COLUMNS = ("group", "bin", "bin_pairs") + PAIR_COLUMNS[2:] + ("label",)
CANDIDATE_COLUMNS = ("steam_id", "steam_name", "steam_released", "search", "hits", "tracked_hits")
ROBLOX_URL = "https://www.roblox.com"


def bin_labels(edges=config.BIN_EDGES) -> list[str]:
    """Bin names in order: below the first edge, then one bin per edge (the last one up to 1.0)."""
    uppers = list(edges[1:]) + [1.0]
    return [f"<{edges[0]}"] + [f"{lo}-{hi}" for lo, hi in zip(edges, uppers)]


def bin_of(confidence: float, edges=config.BIN_EDGES) -> str:
    names = bin_labels(edges)
    for i in range(len(edges) - 1, -1, -1):
        if confidence >= edges[i]:
            return names[i + 1]
    return names[0]


def group_of(pair: Pair) -> str:
    return "tracked" if pair.tracked else "untracked"


def stratified_sample(pairs: list[Pair], per_bin: int = config.SAMPLE_PER_BIN, below: int = config.SAMPLE_BELOW,
                      seed: int = config.SAMPLE_SEED, edges=config.BIN_EDGES) -> list[tuple[Pair, int]]:
    """Per group and bin: `per_bin` pairs drawn at random (`below` under the first edge); all pairs of a bin
    that has fewer, nothing drawn from other bins instead. Returns (pair, pairs in its group and bin)."""
    rng = random.Random(seed)
    cells: dict[tuple[str, str], list[Pair]] = {}
    for p in sorted(pairs, key=lambda p: p.key):
        cells.setdefault((group_of(p), bin_of(p.confidence, edges)), []).append(p)
    names = bin_labels(edges)
    out = []
    for group in GROUPS:
        for name in names:
            cell = cells.get((group, name), [])
            n = below if name == names[0] else per_bin
            drawn = cell if len(cell) <= n else rng.sample(cell, n)
            out += [(p, len(cell)) for p in sorted(drawn, key=lambda p: p.key)]
    return out


def _date(value) -> str:
    return value.date().isoformat() if value is not None else ""


def _num(value: float | None) -> str:
    return f"{value:.4f}" if value is not None else ""


def pair_row(pair: Pair) -> dict:
    roblox = pair.roblox
    return {
        "group": group_of(pair), "bin": bin_of(pair.confidence),
        "steam_id": pair.steam.id, "steam_name": pair.steam.name, "steam_released": _date(pair.steam.released),
        "roblox_id": pair.hit.roblox_id, "roblox_name": pair.hit.name,
        "roblox_created": _date(roblox.created if roblox else None),
        "roblox_url": ROBLOX_URL + pair.hit.url_path if pair.hit.url_path else "",
        "title_score": _num(pair.title_score), "desc_score": _num(pair.desc_score),
        "confidence": _num(pair.confidence),
        "steam_description": pair.steam.description or "",
        "roblox_description": (roblox.description if roblox else None) or "",
    }


def sample_rows(pairs: list[Pair], **kw) -> list[dict]:
    return [{**pair_row(p), "bin_pairs": n, "label": ""} for p, n in stratified_sample(pairs, **kw)]


def candidate_rows(collected: Collected) -> list[dict]:
    """One row per candidate; `search` is `hits` or `empty` (searched title without any result)."""
    tracked = {}
    for p in collected.scored.pairs:
        tracked[p.steam.id] = tracked.get(p.steam.id, 0) + p.tracked
    rows = []
    for c in collected.candidates:
        hits = collected.hits.get(c.id, [])
        rows.append({"steam_id": c.id, "steam_name": c.name, "steam_released": _date(c.released),
                     "search": "hits" if hits else "empty", "hits": len(hits), "tracked_hits": tracked.get(c.id, 0)})
    return rows


class ExportExists(Exception):
    pass


def write_csv(path: Path, columns, rows) -> None:
    # utf-8-sig: spreadsheet programs then read emoji and accents correctly
    with path.open("w", encoding="utf-8-sig", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(columns))
        w.writeheader()
        w.writerows(rows)


def check_overwrite(out_dir: Path, force: bool) -> list[Path]:
    """The export files; raises ExportExists when one exists and `force` is not set."""
    files = [out_dir / n for n in (PAIRS_FILE, SAMPLE_FILE, CANDIDATES_FILE)]
    existing = [str(f) for f in files if f.exists()]
    if existing and not force:
        raise ExportExists(f"{', '.join(existing)} exist(s); pass --force to overwrite (labels there are lost)")
    return files


def write_export(collected: Collected, out_dir: Path, force: bool = False) -> dict[str, int]:
    """Write pairs.csv, sample.csv and candidates.csv; refuses to overwrite without `force`."""
    files = check_overwrite(out_dir, force)
    out_dir.mkdir(parents=True, exist_ok=True)
    pairs = sorted(collected.scored.pairs, key=lambda p: p.key)
    sample = sample_rows(pairs)
    write_csv(files[0], PAIR_COLUMNS, [pair_row(p) for p in pairs])
    write_csv(files[1], SAMPLE_COLUMNS, sample)
    write_csv(files[2], CANDIDATE_COLUMNS, candidate_rows(collected))
    return {PAIRS_FILE: len(pairs), SAMPLE_FILE: len(sample), CANDIDATES_FILE: len(collected.candidates)}
