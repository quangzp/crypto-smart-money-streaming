"""Khôi phục dữ liệu luồng Batching (``tasks/fault-tolerance-plan.md`` GĐ5, I6).

Runbook: ``Doc/DR.md``.

Mất hoặc hỏng dữ liệu ở tầng nào cũng dựng lại được từ tầng dưới, vì mọi bước từ raw lên đều
tất định (I3). Thứ tự "nguồn sự thật": raw zone → bronze → silver → gold → kho phục vụ.

| Tình huống | Lệnh | Mất gì |
|---|---|---|
| Job ghi đè / ghi nhầm gold | ``restore-gold`` (về manifest mới nhất) hoặc ``--previous`` | 0 |
| Hỏng một bảng Delta bất kỳ | ``restore --table … --version N`` | 0 |
| Xoá mất thư mục bảng gold/silver | dựng lại từ tầng dưới (``smbatch.pipeline run --from …``) | 0 |
| Mất bronze | ``rebuild-bronze`` từ raw zone | 0 |
| Mất raw zone | ``backup-raw`` (bản sao bucket thứ hai) → copy ngược | ≤ chu kỳ sao lưu |

Khôi phục Delta dùng time travel (``RESTORE``): tạo **version mới** trỏ về file cũ, lịch sử vẫn còn
⇒ khôi phục cũng hoàn tác được. Chỉ làm được khi file cũ chưa bị ``VACUUM`` xoá (smbatch không tự
vacuum; nếu bật thì cửa sổ khôi phục = retention).

Mọi lệnh ghi đều giữ khoá ghi của bảng (``smbatch.lakelock``, D7) và in thời gian chạy.
"""

from __future__ import annotations

import argparse
import hashlib
import os
import sys
import time
from collections.abc import Mapping
from dataclasses import dataclass, field

from deltalake import DeltaTable
from pyarrow import fs as pafs

from smbatch.envfile import load_env_file
from smbatch.gold import manifest
from smbatch.ingest.bronze import storage_options_from_env

# --------------------------------------------------------------------------- Delta time travel


def _uri(uri: str) -> str:
    return "s3://" + uri[len("s3a://") :] if uri.startswith("s3a://") else uri


def _open(uri: str, options: Mapping[str, str] | None) -> DeltaTable:
    options = dict(options) if options else None
    if not DeltaTable.is_deltatable(_uri(uri), storage_options=options):
        raise FileNotFoundError(
            f"{uri} không còn là bảng Delta (thư mục/_delta_log bị xoá) — time travel không cứu "
            "được; dựng lại từ tầng dưới: `python -m smbatch.pipeline run --from <bước>` "
            "(Doc/DR.md)"
        )
    return DeltaTable(_uri(uri), storage_options=options)


def restore_table(uri: str, version: int, storage_options: Mapping[str, str] | None = None) -> dict:
    """Đưa bảng về nội dung của ``version`` (bằng một commit mới). Trả ``{"from", "to", "new"}``."""
    table = _open(uri, storage_options)
    current = table.version()
    if version == current:
        return {"from": current, "to": version, "new": current}
    table.restore(version)
    return {"from": current, "to": version, "new": table.version()}


def gold_manifests(gold_uri: str, storage_options: Mapping[str, str] | None = None) -> list:
    """Mọi manifest gold, cũ trước mới sau (theo ``seq``)."""
    rows = manifest._rows(gold_uri, storage_options)
    return [manifest.Manifest.from_row(r) for r in sorted(rows, key=lambda r: r["seq"])]


def pick_manifest(
    manifests: list, run_id: str | None = None, previous: bool = False
) -> manifest.Manifest:
    if not manifests:
        raise LookupError("gold chưa có manifest (trước GĐ3) — dùng `restore --table --version`")
    if run_id is not None:
        found = [m for m in manifests if m.run_id == run_id]
        if not found:
            raise LookupError(f"không có manifest run_id={run_id!r}")
        return found[-1]
    if previous:
        if len(manifests) < 2:
            raise LookupError("chỉ có một manifest — không có lượt gold trước để quay về")
        return manifests[-2]
    return manifests[-1]


def restore_gold(
    gold_uri: str,
    run_id: str | None = None,
    previous: bool = False,
    storage_options: Mapping[str, str] | None = None,
) -> dict:
    """Đưa mọi bảng gold về đúng snapshot của một manifest rồi ghi manifest mới cho trạng thái đó.

    Mặc định: manifest mới nhất — huỷ mọi thứ ghi vào gold **sau** lượt gold hợp lệ cuối (job lỗi,
    ghi tay nhầm). ``previous``: huỷ cả lượt gold cuối (luật/giá sai ⇒ kết quả sai). Manifest mới
    trỏ tới version sau restore ⇒ ``publish``/``finalize`` đọc đúng trạng thái đã khôi phục.
    """
    target = pick_manifest(gold_manifests(gold_uri, storage_options), run_id, previous)
    restored: dict[str, dict] = {}
    for name, version in target.versions.items():
        uri = f"{_uri(gold_uri).rstrip('/')}/{name}"
        restored[name] = restore_table(uri, version, storage_options)
    manifest.write(
        gold_uri,
        manifest.Manifest(
            run_id=f"restore:{target.run_id}",
            silver_version=target.silver_version,
            silver_min_ts=target.silver_min_ts,
            silver_max_ts=target.silver_max_ts,
            versions={name: r["new"] for name, r in restored.items()},
        ),
        storage_options,
    )
    return {"manifest": target.run_id, "tables": restored}


# --------------------------------------------------------------------------- raw zone backup


def _filesystem(uri: str) -> tuple[pafs.FileSystem, str]:
    """``s3://bucket/prefix`` (MinIO/R2, biến ``MINIO_*``) hoặc thư mục local → (fs, gốc)."""
    if uri.startswith(("s3://", "s3a://")):
        from smbatch.ingest.rawzone import _s3_filesystem

        return _s3_filesystem(), uri.split("://", 1)[1].rstrip("/")
    return pafs.LocalFileSystem(), os.path.abspath(uri).replace("\\", "/").rstrip("/")


def _listing(fs: pafs.FileSystem, base: str) -> dict[str, int]:
    """``đường dẫn tương đối → kích thước`` của mọi file dưới ``base``."""
    selector = pafs.FileSelector(base, recursive=True, allow_not_found=True)
    out = {}
    for info in fs.get_file_info(selector):
        if info.type == pafs.FileType.File:
            out[info.path.replace("\\", "/")[len(base) + 1 :]] = info.size
    return out


def _sha256(fs: pafs.FileSystem, path: str) -> str:
    digest = hashlib.sha256()
    # compression=None: pyarrow mặc định tự giải nén theo đuôi .gz — phải băm đúng byte đã lưu
    with fs.open_input_stream(path, compression=None) as src:
        while chunk := src.read(1 << 20):
            digest.update(chunk)
    return digest.hexdigest()


@dataclass
class BackupReport:
    source_files: int = 0
    copied: list[str] = field(default_factory=list)
    mismatched: list[str] = field(default_factory=list)
    missing: list[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not self.mismatched and not self.missing

    def as_dict(self) -> dict:
        return {
            "source_files": self.source_files,
            "copied": len(self.copied),
            "mismatched": self.mismatched[:10],
            "missing": self.missing[:10],
            "ok": self.ok,
        }


def backup_raw(source_uri: str, backup_uri: str, verify: bool = False) -> BackupReport:
    """Sao lưu tăng dần raw zone sang nơi khác (bucket thứ hai / ổ khác).

    Trang raw được ghi theo khoá tất định (fetch lại cùng trang = cùng nội dung) và không bao giờ bị
    sửa ⇒ copy file nào bên đích chưa có hoặc khác kích thước là đủ; chạy lại chỉ copy phần mới.
    ``verify``: so SHA-256 từng file hai bên (chậm — đọc toàn bộ) thay vì copy.
    """
    src_fs, src_base = _filesystem(source_uri)
    dst_fs, dst_base = _filesystem(backup_uri)
    src, dst = _listing(src_fs, src_base), _listing(dst_fs, dst_base)
    report = BackupReport(source_files=len(src))
    for rel, size in sorted(src.items()):
        if verify:
            if rel not in dst:
                report.missing.append(rel)
            elif _sha256(src_fs, f"{src_base}/{rel}") != _sha256(dst_fs, f"{dst_base}/{rel}"):
                report.mismatched.append(rel)
            continue
        if dst.get(rel) == size:
            continue
        target = f"{dst_base}/{rel}"
        dst_fs.create_dir(target.rsplit("/", 1)[0], recursive=True)
        pafs.copy_files(
            f"{src_base}/{rel}", target, source_filesystem=src_fs, destination_filesystem=dst_fs
        )
        report.copied.append(rel)
    return report


# --------------------------------------------------------------------------- bronze từ raw


def rebuild_bronze(conn, stream: str, raw_uri: str, bronze_uri: str, storage_options=None) -> dict:
    """Dựng lại bronze từ raw zone vào ``bronze_uri`` (nên là đường dẫn **mới**).

    Nạp mọi dải ``done`` của ``stream`` (không xét ``bronze_loads``: bảng đó ghi dải nào đã nạp vào
    bronze *cũ*). Bronze mới có cùng dòng theo (dải, trang, vị trí) ⇒ silver dựng lại identical.
    """
    from smbatch.ingest.bronze_loader import BronzeLoader
    from smbatch.ingest.rawzone import RawZone

    loader = BronzeLoader(conn, stream, RawZone(raw_uri), bronze_uri, storage_options)
    with conn.cursor() as cur:
        cur.execute(
            "SELECT from_block, to_block FROM ingest_ranges"
            " WHERE stream = %s AND status = 'done' ORDER BY from_block",
            (stream,),
        )
        ranges = [(int(r["from_block"]), int(r["to_block"])) for r in cur.fetchall()]
    conn.commit()
    pages = rows = 0
    for from_block, to_block in ranges:
        p, r = loader.load_range(from_block, to_block)
        pages, rows = pages + p, rows + r
    return {"ranges": len(ranges), "pages": pages, "rows": rows}


# --------------------------------------------------------------------------- CLI


def _timed(label: str, job) -> int:
    started = time.monotonic()
    try:
        result = job()
    except (FileNotFoundError, LookupError) as exc:
        print(f"[recover] {label}: {exc}", flush=True)
        return 2
    elapsed = time.monotonic() - started
    shown = result.as_dict() if isinstance(result, BackupReport) else result
    print(f"[recover] {label} xong sau {elapsed:.1f}s: {shown}", flush=True)
    return 1 if isinstance(result, BackupReport) and not result.ok else 0


def main(argv: list[str] | None = None) -> int:
    load_env_file()
    parser = argparse.ArgumentParser(prog="python -m smbatch.recover", description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    env = os.environ.get

    hist = sub.add_parser("history", help="các version của một bảng Delta")
    hist.add_argument("--table", required=True)
    hist.add_argument("--limit", type=int, default=20)

    rest = sub.add_parser("restore", help="đưa một bảng Delta về một version")
    rest.add_argument("--table", required=True)
    rest.add_argument("--version", type=int, required=True)

    gold = sub.add_parser("restore-gold", help="đưa mọi bảng gold về snapshot của một manifest")
    gold.add_argument("--gold-uri", default=env("GOLD_URI", "data/lake/batch/gold"))
    which = gold.add_mutually_exclusive_group()
    which.add_argument("--run-id", help="manifest của lượt gold này")
    which.add_argument("--previous", action="store_true", help="huỷ cả lượt gold cuối")

    backup = sub.add_parser("backup-raw", help="sao lưu tăng dần raw zone")
    backup.add_argument("--raw-uri", default=env("RAW_ZONE_URI", "data/lake/batch/raw"))
    backup.add_argument(
        "--backup-uri", default=env("RAW_BACKUP_URI"), required=not env("RAW_BACKUP_URI")
    )
    backup.add_argument("--verify", action="store_true", help="so SHA-256 thay vì copy")

    bronze = sub.add_parser("rebuild-bronze", help="dựng lại bronze từ raw zone")
    bronze.add_argument("--stream", default=env("BATCH_STREAM", "transfers_v3"))
    bronze.add_argument("--raw-uri", default=env("RAW_ZONE_URI", "data/lake/batch/raw"))
    bronze.add_argument("--bronze-uri", required=True, help="đường dẫn bronze MỚI")

    args = parser.parse_args(argv)
    options = storage_options_from_env()

    from smbatch.lakelock import run_exclusive

    if args.command == "history":
        table = _open(args.table, options)
        for item in table.history(args.limit):
            print(item.get("version"), item.get("timestamp"), item.get("operation"))
        return 0
    if args.command == "restore":
        return run_exclusive(
            [args.table],
            lambda: _timed("restore", lambda: restore_table(args.table, args.version, options)),
        )
    if args.command == "restore-gold":
        tables = [f"{args.gold_uri.rstrip('/')}/{n}" for n in manifest.GOLD_TABLES]
        return run_exclusive(
            tables,
            lambda: _timed(
                "restore-gold",
                lambda: restore_gold(args.gold_uri, args.run_id, args.previous, options),
            ),
        )
    if args.command == "backup-raw":
        return _timed(
            "backup-raw", lambda: backup_raw(args.raw_uri, args.backup_uri, verify=args.verify)
        )

    from smbatch.postgres import connect

    def job() -> int:
        with connect() as conn:
            return _timed(
                "rebuild-bronze",
                lambda: rebuild_bronze(conn, args.stream, args.raw_uri, args.bronze_uri, options),
            )

    return run_exclusive([args.bronze_uri], job)


if __name__ == "__main__":
    sys.exit(main())
