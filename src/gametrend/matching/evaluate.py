"""Precision per group (tracked / untracked) and confidence bin, from the labelled sample.csv. Pure, plus CSV reading.

Bins are sampled evenly, not in proportion to their size, so precision is reported per bin with the number of
labelled pairs and of all pairs of the bin, never pooled. Design: architecture/matching/README.md#evaluation.
"""

import csv
from dataclasses import dataclass
from pathlib import Path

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


def precision_table(rows: list[dict]) -> list[BinStats]:
    """Rows of sample.csv (group, bin, bin_pairs, label 1/0) -> one BinStats per group and bin present."""
    names = bin_labels()
    cells: dict[tuple[str, str], list[int]] = {}
    sizes: dict[tuple[str, str], int] = {}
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
        cells.setdefault((group, name), []).append(int(label))
    if errors:
        raise LabelError(f"{len(errors)} invalid row(s):\n" + "\n".join(errors[:20]))
    return [BinStats(g, n, len(cells[(g, n)]), sum(cells[(g, n)]), sizes[(g, n)])
            for g in GROUPS for n in names if (g, n) in cells]


def format_table(stats: list[BinStats]) -> list[str]:
    lines = [f"{'group':<10} {'bin':<8} {'labelled':>8} {'matches':>8} {'precision':>9} {'bin_pairs':>9}"]
    for s in stats:
        p = f"{s.precision:.2f}" if s.precision is not None else "-"
        lines.append(f"{s.group:<10} {s.bin:<8} {s.labelled:>8} {s.positives:>8} {p:>9} {s.bin_pairs:>9}")
    return lines


def read_rows(path: Path) -> list[dict]:
    with path.open(encoding="utf-8-sig", newline="") as f:
        return list(csv.DictReader(f))
