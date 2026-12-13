import pytest

from gametrend.matching.cli import main
from gametrend.matching.evaluate import (BinStats, LabelError, ThresholdStats, format_recall, format_table,
                                         precision_table, recall_table)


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


def _crow(group, bin_, n, conf, label):
    return {**_row(group, bin_, n, label), "confidence": str(conf)}


def test_recall_weights_each_labelled_pair_by_the_pairs_of_its_bin():
    # bin 0.9-1.0: 2 labelled of 10 pairs (weight 5), 1 match; bin 0.5-0.6: 1 labelled of 20 (weight 20), a match
    rows = [_crow("untracked", "0.9-1.0", 10, 0.95, "1"), _crow("untracked", "0.9-1.0", 10, 0.92, "0"),
            _crow("untracked", "0.5-0.6", 20, 0.55, "1")]
    by_t = {s.threshold: s for s in recall_table(rows, thresholds=(0.5, 0.9, 0.96))}
    assert by_t[0.5] == ThresholdStats("untracked", 0.5, 1.0, 25 / 30, 30.0)
    assert by_t[0.9].recall == pytest.approx(5 / 25) and by_t[0.9].precision == pytest.approx(0.5)
    assert by_t[0.96] == ThresholdStats("untracked", 0.96, 0.0, None, 0)
    assert all(s.group == "untracked" for s in by_t.values())     # groups without rows are left out


def test_recall_without_any_true_match_is_missing_and_confidence_is_required():
    stats = recall_table([_crow("tracked", "<0.5", 4, 0.2, "0")], thresholds=(0.1,))
    assert stats == [ThresholdStats("tracked", 0.1, None, 0.0, 4.0)]
    assert format_recall(stats, {"tracked": 0.1})[1].split() == ["tracked", "0.10*", "-", "0.00", "4"]
    with pytest.raises(LabelError, match="confidence"):
        recall_table([_row("tracked", "<0.5", 4, "1")])


def test_evaluate_command_reads_a_labelled_file(tmp_path, capsys):
    path = tmp_path / "sample.csv"
    path.write_text("﻿group,bin,bin_pairs,steam_name,confidence,label\n"
                    "tracked,0.8-0.9,12,\"Grow, a Garden\",0.85,1\n"
                    "tracked,0.8-0.9,12,x,0.82,0\n", encoding="utf-8")
    assert main(["evaluate", str(path)]) == 0
    out = capsys.readouterr().out.splitlines()
    assert out[0].startswith("Recall per threshold")
    assert ["tracked", "0.8-0.9", "2", "1", "0.50", "12"] in [line.split() for line in out]


def test_evaluate_command_fails_on_unlabelled_rows(tmp_path):
    path = tmp_path / "sample.csv"
    path.write_text("group,bin,bin_pairs,confidence,label\ntracked,0.8-0.9,12,0.85,\n", encoding="utf-8")
    assert main(["evaluate", str(path)]) == 1
    assert main(["evaluate", str(tmp_path / "missing.csv")]) == 1
