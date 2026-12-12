import pytest

from gametrend.matching.cli import main
from gametrend.matching.evaluate import BinStats, LabelError, format_table, precision_table


def _row(group, bin_, n, label):
    return {"group": group, "bin": bin_, "bin_pairs": str(n), "label": label}


def test_precision_per_group_and_bin_with_bin_sizes():
    rows = ([_row("tracked", "0.9-1.0", 30, "1")] * 9 + [_row("tracked", "0.9-1.0", 30, "0")]
            + [_row("untracked", "0.5-0.6", 400, "0")] * 2 + [_row("untracked", "<0.5", 5000, " 1 ")])
    stats = precision_table(rows)
    assert stats == [BinStats("tracked", "0.9-1.0", 10, 9, 30), BinStats("untracked", "<0.5", 1, 1, 5000),
                     BinStats("untracked", "0.5-0.6", 2, 0, 400)]
    assert stats[0].precision == 0.9 and stats[2].precision == 0.0
    lines = format_table(stats)
    assert lines[0].split() == ["group", "bin", "labelled", "matches", "precision", "bin_pairs"]
    assert lines[1].split() == ["tracked", "0.9-1.0", "10", "9", "0.90", "30"]


@pytest.mark.parametrize("row, text", [
    (_row("tracked", "0.9-1.0", 3, ""), "label must be 1 or 0"),
    (_row("tracked", "0.9-1.0", 3, "yes"), "label must be 1 or 0"),
    (_row("both", "0.9-1.0", 3, "1"), "unknown group"),
    (_row("tracked", "0.95", 3, "1"), "unknown group"),
    (_row("tracked", "0.9-1.0", "x", "1"), "bin_pairs"),
])
def test_invalid_rows_are_refused(row, text):
    with pytest.raises(LabelError, match=text):
        precision_table([row])


def test_inconsistent_bin_size_is_refused():
    with pytest.raises(LabelError, match="differs"):
        precision_table([_row("tracked", "0.9-1.0", 3, "1"), _row("tracked", "0.9-1.0", 4, "1")])


def test_evaluate_command_reads_a_labelled_file(tmp_path, capsys):
    path = tmp_path / "sample.csv"
    path.write_text("﻿group,bin,bin_pairs,steam_name,label\n"
                    "tracked,0.8-0.9,12,\"Grow, a Garden\",1\n"
                    "tracked,0.8-0.9,12,x,0\n", encoding="utf-8")
    assert main(["evaluate", str(path)]) == 0
    assert capsys.readouterr().out.splitlines()[1].split() == ["tracked", "0.8-0.9", "2", "1", "0.50", "12"]


def test_evaluate_command_fails_on_unlabelled_rows(tmp_path):
    path = tmp_path / "sample.csv"
    path.write_text("group,bin,bin_pairs,label\ntracked,0.8-0.9,12,\n", encoding="utf-8")
    assert main(["evaluate", str(path)]) == 1
    assert main(["evaluate", str(tmp_path / "missing.csv")]) == 1
