"""Phần thuần của ``smplatform.drills`` (không cần Docker/Spark)."""

from __future__ import annotations

import datetime as dt

from smplatform import drills


def _snap(silver_sha: str, alerts_rows: int = 2) -> dict:
    return {
        "lake": {
            "silver/transfers": {"rows": 10, "sha256": silver_sha, "distinct_keys": 10},
            "gold/alerts": {"rows": alerts_rows, "sha256": "a"},
        },
        "cassandra": {"alerts": {"rows": alerts_rows, "sha256": "c"}},
    }


def test_compare_identical_and_diff() -> None:
    assert drills.compare(_snap("x"), _snap("x")) == []
    diff = drills.compare(_snap("x"), _snap("y", alerts_rows=2))
    assert diff == ["lake:silver/transfers 10≠10"]


def test_canon_is_stable_for_floats_and_times() -> None:
    assert drills._canon(0.1 + 0.2) == repr(0.1 + 0.2)
    assert drills._canon(dt.datetime(2026, 1, 1, 12)) == "2026-01-01T12:00:00"
    assert drills._canon(None) is None


def test_drill_result_status() -> None:
    r = drills.DrillResult("DD2")
    assert r.status == "FAIL"  # chưa kiểm gì thì không được PASS
    r.require("a", True)
    assert r.status == "PASS"
    r.require("b", False, "lệch")
    assert r.status == "FAIL"


def test_append_results_row_format(tmp_path) -> None:
    ok = drills.DrillResult("DD1", info={"duplicates": 3, "expected": 100})
    ok.require("I1", True)
    bad = drills.DrillResult("DD8", rto_s=12.5)
    bad.require("log báo dải offset bị bỏ", False)
    path = tmp_path / "results.md"
    drills.append_results([ok, bad], path)
    rows = path.read_text(encoding="utf-8").splitlines()
    assert len(rows) == 2
    cells = [c.strip() for c in rows[0].strip("|").split("|")]
    assert cells[1:5] == ["local-docker", "DD1", "PASS", "-"]
    assert "duplicates 3" in cells[5] and "1 kiểm PASS" in cells[5]
    assert "| DD8 | FAIL | 12.5 |" in rows[1] and "FAIL: log báo dải offset bị bỏ" in rows[1]
