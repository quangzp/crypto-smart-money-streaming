"""GĐ5 chịu lỗi dữ liệu — khôi phục (I6): sự cố xong, ``verify`` chứng minh dữ liệu như trước.

- Job lỗi ghi đè gold ⇒ ``restore-gold`` ⇒ dấu vân tay gold = trước sự cố (I3), manifest mới trỏ
  đúng version đã khôi phục (publish/finalize đọc đúng).
- Lượt gold sai ⇒ ``--previous`` quay về lượt trước.
- Xoá mất thư mục bảng ⇒ time travel không cứu, lệnh báo rõ phải dựng lại từ tầng dưới.
- Raw zone: sao lưu tăng dần, chạy lại chỉ copy phần mới; ``--verify`` bắt file hỏng / thiếu.
- Mất bronze ⇒ ``rebuild-bronze`` từ raw ⇒ cùng dòng theo (dải, trang, vị trí).
"""

from __future__ import annotations

import shutil
from pathlib import Path

import pyarrow as pa
import pytest
from deltalake import DeltaTable, write_deltalake

from smbatch import recover
from smbatch.gold import manifest
from smbatch.ingest.bronze_loader import BronzeLoader
from smbatch.ingest.ranges import DDL as RANGES_DDL
from smbatch.ingest.rawzone import RawZone
from smbatch.verify.cli import LakePaths, compare_reports, gold_fingerprints
from smbatch.verify.invariants import FAIL, PASS
from smbatch.verify.sources import bronze_counts_by_range, read_delta

# --------------------------------------------------------------------------- gold


def _gold_run(gold_uri: str, run_id: str, n: int, mode: str = "append") -> None:
    """Một lượt gold giả lập: ghi ba bảng rồi manifest (như ``smbatch.gold.job``)."""
    tables = {
        "alerts": pa.table(
            {
                "alert_id": [f"0x{run_id}{i}:0" for i in range(n)],
                "date": ["2026-11-20"] * n,
                "severity": ["HIGH"] * n,
            }
        ),
        "netflow": pa.table(
            {
                "entity_key": ["binance"] * n,
                "window_start_ts": pa.array([1000 * i + len(run_id) for i in range(n)], pa.int64()),
                "netflow_usd": [float(i) for i in range(n)],
            }
        ),
        "netflow_by_token": pa.table(
            {
                "entity_key": ["binance"] * n,
                "token_symbol": ["USDT"] * n,
                "window_start_ts": pa.array([1000 * i + len(run_id) for i in range(n)], pa.int64()),
            }
        ),
    }
    versions = {}
    for name, table in tables.items():
        uri = f"{gold_uri}/{name}"
        write_deltalake(uri, table, mode=mode)
        versions[name] = DeltaTable(uri).version()
    manifest.write(gold_uri, manifest.Manifest(run_id, 0, 0, 100, versions))


def _paths(root: Path) -> LakePaths:
    return LakePaths(*(str(root / n) for n in ("bronze", "silver", "quarantine", "gold")))


def test_restore_gold_undoes_a_bad_overwrite(tmp_path):
    paths = _paths(tmp_path)
    _gold_run(paths.gold, "r1", 5)
    before = gold_fingerprints(paths)

    # job lỗi: ghi đè alerts bằng 1 dòng rác + chèn thêm netflow, KHÔNG ghi manifest
    write_deltalake(
        paths.gold_table("alerts"),
        pa.table({"alert_id": ["junk:0"], "date": ["2026-11-20"], "severity": ["LOW"]}),
        mode="overwrite",
    )
    write_deltalake(
        paths.gold_table("netflow"),
        pa.table(
            {
                "entity_key": ["x"],
                "window_start_ts": pa.array([9], pa.int64()),
                "netflow_usd": [1.0],
            }
        ),
        mode="append",
    )
    assert any(r.status == FAIL for r in compare_reports(before, gold_fingerprints(paths)))

    result = recover.restore_gold(paths.gold)
    assert result["manifest"] == "r1"
    assert result["tables"]["netflow_by_token"]["new"] == 0, "bảng không bị đụng ⇒ không commit"
    assert all(r.status == PASS for r in compare_reports(before, gold_fingerprints(paths)))

    latest = manifest.read_latest(paths.gold)
    assert latest.run_id == "restore:r1"
    assert latest.versions == {
        name: DeltaTable(paths.gold_table(name)).version() for name in manifest.GOLD_TABLES
    }, "manifest mới trỏ version sau restore ⇒ publish đọc đúng trạng thái đã khôi phục"
    assert len(DeltaTable(paths.gold_table("alerts")).history()) == 3, "lịch sử còn: hoàn tác được"


def test_restore_gold_previous_rolls_back_a_wrong_run(tmp_path):
    paths = _paths(tmp_path)
    _gold_run(paths.gold, "r1", 3)
    first = gold_fingerprints(paths)
    _gold_run(paths.gold, "r2-luat-sai", 4)  # lượt gold hợp lệ về kỹ thuật nhưng luật sai
    assert gold_fingerprints(paths) != first

    assert recover.main(["restore-gold", "--gold-uri", paths.gold, "--previous"]) == 0
    assert all(r.status == PASS for r in compare_reports(first, gold_fingerprints(paths)))
    assert manifest.read_latest(paths.gold).run_id == "restore:r1"
    # quay về lượt chỉ định cũng được, kể cả sau một lần khôi phục
    assert recover.main(["restore-gold", "--gold-uri", paths.gold, "--run-id", "r2-luat-sai"]) == 0
    assert manifest.read_latest(paths.gold).run_id == "restore:r2-luat-sai"


def test_deleted_table_directory_needs_rebuild_not_time_travel(tmp_path, capsys):
    paths = _paths(tmp_path)
    _gold_run(paths.gold, "r1", 2)
    shutil.rmtree(paths.gold_table("alerts"))
    assert recover.main(["restore-gold", "--gold-uri", paths.gold]) == 2
    out = capsys.readouterr().out
    assert "time travel không cứu" in out and "smbatch.pipeline run --from" in out
    assert recover.main(["restore-gold", "--gold-uri", str(tmp_path / "trống")]) == 2


def test_restore_single_table_and_history(tmp_path, capsys):
    uri = str(tmp_path / "silver")
    write_deltalake(uri, pa.table({"dedup_key": ["a:0"]}))
    write_deltalake(uri, pa.table({"dedup_key": ["b:0"]}), mode="append")
    assert recover.main(["restore", "--table", uri, "--version", "0"]) == 0
    assert read_delta(uri)["dedup_key"].to_pylist() == ["a:0"]
    assert recover.main(["history", "--table", uri]) == 0
    assert "RESTORE" in capsys.readouterr().out


# --------------------------------------------------------------------------- raw zone


def _page(n: int) -> dict:
    return {"transfers": [{"tx_hash": f"0x{n:064x}", "log_index": 0}], "next_cursor": None}


def test_raw_backup_is_incremental_and_verifiable(tmp_path):
    raw = RawZone(tmp_path / "raw")
    for page in range(3):
        raw.save_page(_page(page), 100, 199, page)
    raw.save_page(_page(9), 200, 299, 0)
    src, dst = str(tmp_path / "raw"), str(tmp_path / "backup")

    first = recover.backup_raw(src, dst)
    assert (first.source_files, len(first.copied)) == (4, 4)
    assert recover.backup_raw(src, dst).copied == [], "chạy lại: không copy lại gì"
    raw.save_page(_page(10), 300, 399, 0)
    assert recover.backup_raw(src, dst).copied == ["transfers_v3/300-399/page-00000.json.gz"]
    assert recover.backup_raw(src, dst, verify=True).ok

    broken = Path(dst) / "transfers_v3/100-199/page-00001.json.gz"
    broken.write_bytes(b"x" * broken.stat().st_size)  # hỏng nội dung, cùng kích thước
    (Path(dst) / "transfers_v3/200-299/page-00000.json.gz").unlink()
    report = recover.backup_raw(src, dst, verify=True)
    assert report.mismatched == ["transfers_v3/100-199/page-00001.json.gz"]
    assert report.missing == ["transfers_v3/200-299/page-00000.json.gz"]
    code = recover.main(["backup-raw", "--raw-uri", src, "--backup-uri", dst, "--verify"])
    assert code == 1


# --------------------------------------------------------------------------- bronze từ raw


def test_rebuild_bronze_from_raw_matches_original(pg, tmp_path):
    raw = RawZone(tmp_path / "raw")
    with pg.cursor() as cur:
        cur.execute(RANGES_DDL)
        cur.execute("INSERT INTO ingest_streams VALUES ('s', 100)")
        for a, b, pages in ((100, 199, 2), (200, 299, 1)):
            cur.execute(
                "INSERT INTO ingest_ranges (stream, from_block, to_block, status, owner,"
                " lease_expires_at, rows) VALUES ('s', %s, %s, 'done', 'w', 0, %s)",
                (a, b, pages),
            )
            for page in range(pages):
                raw.save_page(_page(a + page), a, b, page)
    pg.commit()
    original = str(tmp_path / "bronze")
    BronzeLoader(pg, "s", raw, original).run_once()
    shutil.rmtree(original)  # mất bronze

    rebuilt = str(tmp_path / "bronze-rebuilt")
    BronzeLoader(pg, "s", raw, str(tmp_path / "bronze-ref")).load_range(100, 199)  # tham chiếu
    stats = recover.rebuild_bronze(pg, "s", str(tmp_path / "raw"), rebuilt)
    assert stats == {"ranges": 2, "pages": 3, "rows": 3}
    table = read_delta(rebuilt)
    assert bronze_counts_by_range(table) == {100: 2, 200: 1}
    columns = ["source_from_block", "source_page", "record_index", "payload"]
    reference = read_delta(str(tmp_path / "bronze-ref"), columns).to_pylist()
    got = [r for r in table.select(columns).to_pylist() if r["source_from_block"] == 100]
    key = lambda r: (r["source_page"], r["record_index"])  # noqa: E731
    assert sorted(got, key=key) == sorted(reference, key=key), "cùng dòng, cùng payload"


@pytest.fixture(autouse=True)
def _no_env_backup(monkeypatch):
    monkeypatch.delenv("RAW_BACKUP_URI", raising=False)
