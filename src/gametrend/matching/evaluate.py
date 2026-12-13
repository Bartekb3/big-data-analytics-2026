"""Evaluation from the labelled sample.csv, per group (tracked / untracked). Pure, plus CSV reading.

Main metric: recall per threshold, the share of the true matches among the scored pairs that a threshold keeps.
Bins are sampled evenly, not in proportion to their size, so every labelled pair is weighted by the number of
pairs of its bin it stands for (bin_pairs / labelled pairs of the bin); unweighted pooling over bins would be wrong.
Recall is relative to the pairs the search returned: a clone the search never found is not counted.
Also: weighted precision per threshold and precision per bin. Design: architecture/matching/README.md#evaluation.
"""

import csv
from dataclasses import dataclass
from pathlib import Path

from . import config
from .export import GROUPS, bin_labels


class LabelError(Exception):
    pass


@dataclass(frozen=True)
class BinStats:
    group: str
    bin: str
    labelled: int
    positives: int
    bin_pairs: int

    @property
    def precision(self) -> float | None:
        return self.positives / self.labelled if self.labelled else None


@dataclass(frozen=True)
class ThresholdStats:
    group: str
    threshold: float
    recall: float | None        # weighted true matches kept / all weighted true matches; None without any
    precision: float | None     # weighted true matches kept / weighted pairs kept; None when nothing is kept
    pairs: float                # estimated number of pairs kept (sum of the weights)


def _parse(rows: list[dict], with_confidence: bool = False) -> list[tuple[str, str, int, int, float | None]]:
    """Valid rows as (group, bin, bin_pairs, label, confidence); LabelError listing every invalid row."""
    names = bin_labels()
    sizes: dict[tuple[str, str], int] = {}
    out = []
    errors = []
    for i, row in enumerate(rows, start=2):  # line 1 is the header
        group, name, label = row.get("group"), row.get("bin"), (row.get("label") or "").strip()
        if group not in GROUPS or name not in names:
            errors.append(f"line {i}: unknown group {group!r} or bin {name!r}")
            continue
        if label not in ("0", "1"):
            errors.append(f"line {i}: label must be 1 or 0, got {label!r}")
            continue
        try:
            size = int(row.get("bin_pairs") or "")
        except ValueError:
            errors.append(f"line {i}: bin_pairs is not an integer")
            continue
        if sizes.setdefault((group, name), size) != size:
            errors.append(f"line {i}: bin_pairs {size} differs from {sizes[(group, name)]} earlier in this bin")
            continue
        confidence = None
        if with_confidence:
            try:
                confidence = float(row.get("confidence") or "")
            except ValueError:
                errors.append(f"line {i}: confidence is not a number")
                continue
        out.append((group, name, size, int(label), confidence))
    if errors:
        raise LabelError(f"{len(errors)} invalid row(s):\n" + "\n".join(errors[:20]))
    return out


def precision_table(rows: list[dict]) -> list[BinStats]:
    """Rows of sample.csv (group, bin, bin_pairs, label 1/0) -> one BinStats per group and bin present."""
    cells: dict[tuple[str, str], list[int]] = {}
    sizes: dict[tuple[str, str], int] = {}
    for group, name, size, label, _ in _parse(rows):
        cells.setdefault((group, name), []).append(label)
        sizes[(group, name)] = size
    return [BinStats(g, n, len(cells[(g, n)]), sum(cells[(g, n)]), sizes[(g, n)])
            for g in GROUPS for n in bin_labels() if (g, n) in cells]


def recall_table(rows: list[dict], thresholds=config.EVAL_THRESHOLDS) -> list[ThresholdStats]:
    """Rows of sample.csv (also `confidence`) -> per group present and threshold: weighted recall and precision
    of the pairs with confidence >= threshold, and their estimated number."""
    parsed = _parse(rows, with_confidence=True)
    labelled: dict[tuple[str, str], int] = {}
    for group, name, *_ in parsed:
        labelled[(group, name)] = labelled.get((group, name), 0) + 1
    out = []
    for g in GROUPS:
        pairs = [(size / labelled[(group, name)], label, conf)
                 for group, name, size, label, conf in parsed if group == g]
        if not pairs:
            continue
        true_total = sum(w * label for w, label, _ in pairs)
        for t in thresholds:
            kept = [(w, label) for w, label, conf in pairs if conf >= t]
            kept_w = sum(w for w, _ in kept)
            kept_true = sum(w * label for w, label in kept)
            out.append(ThresholdStats(g, t, kept_true / true_total if true_total else None,
                                      kept_true / kept_w if kept_w else None, kept_w))
    return out


def format_recall(stats: list[ThresholdStats], current: dict[str, float] | None = None) -> list[str]:
    """`current`: group -> threshold in use, marked with *."""
    def num(x):
        return f"{x:.2f}" if x is not None else "-"
    lines = [f"{'group':<10} {'threshold':>9} {'recall':>7} {'precision':>9} {'est_pairs':>9}"]
    for s in stats:
        mark = "*" if current and abs(current.get(s.group, -1) - s.threshold) < 1e-9 else " "
        lines.append(f"{s.group:<10} {s.threshold:>8.2f}{mark} {num(s.recall):>7} {num(s.precision):>9} "
                     f"{s.pairs:>9.0f}")
    return lines


def format_table(stats: list[BinStats]) -> list[str]:
    lines = [f"{'group':<10} {'bin':<8} {'labelled':>8} {'matches':>8} {'precision':>9} {'bin_pairs':>9}"]
    for s in stats:
        p = f"{s.precision:.2f}" if s.precision is not None else "-"
        lines.append(f"{s.group:<10} {s.bin:<8} {s.labelled:>8} {s.positives:>8} {p:>9} {s.bin_pairs:>9}")
    return lines


def read_rows(path: Path) -> list[dict]:
    with path.open(encoding="utf-8-sig", newline="") as f:
        return list(csv.DictReader(f))
