"""Thứ tự một chu kỳ luồng Batching — nguồn duy nhất cho DAG Airflow và chạy local (GĐ3).

DAG ``platform/dags/smart_money_batch.py`` và ``python -m smbatch.pipeline run`` chạy cùng danh
sách ``STEPS``, theo cùng thứ tự (``tests/test_pipeline.py`` kiểm hai bên khớp nhau).

Vì sao chạy lại an toàn: mọi bước đều idempotent.
- ingest: dải block có lease trong Postgres; raw zone ghi object bất biến.
- bronze/silver: MERGE insert-only theo khoá; checkpoint stream.
- gold: MERGE upsert; manifest ghi sau cùng (D5).
- publish: một transaction (D5).
- finalize: upsert, watermark sau cùng (D1).
- verify: chỉ đọc.

Mã thoát có nghĩa:
- ``EXIT_QUALITY_GATE`` (3): bước ``gate`` (hoặc gold) bị cổng chất lượng chặn (D6). Không
  retry — cần người quyết (``smbatch.verify gate --accept-quarantine``) hoặc dựng lại silver.
- ``EXIT_LAKE_BUSY`` (75): bảng đang có writer khác (D7). Retry sau.
- Khác 0: lỗi tạm thời (mạng, R2, Cassandra). Retry.

Chạy local:
    python -m smbatch.pipeline run                   # cả chu kỳ, dừng ở bước lỗi đầu tiên
    python -m smbatch.pipeline run --from gold       # chạy tiếp từ một bước
    python -m smbatch.pipeline run --retries 2 --with-parity
"""

from __future__ import annotations

import argparse
import subprocess
import sys
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass

from smbatch.lakelock import EXIT_LAKE_BUSY
from smbatch.rules.quality_gate import EXIT_QUALITY_GATE

NO_RETRY = frozenset({EXIT_QUALITY_GATE})


@dataclass(frozen=True)
class Step:
    name: str
    module: str
    args: tuple[str, ...] = ()
    # bảng Delta bước này ghi (D7: một writer/bảng — DAG xếp các bước này vào pool ``lake_writer``)
    writes_lake: bool = False

    def command(self, python: str = sys.executable) -> list[str]:
        return [python, "-m", self.module, *self.args]


STEPS: tuple[Step, ...] = (
    Step("prices", "smbatch.prices.job", writes_lake=True),
    Step("ingest", "smbatch.ingest.batch_ingest_cli", ("--once",)),
    Step("bronze", "smbatch.ingest.bronze_loader_cli", ("--once",), writes_lake=True),
    Step("silver", "smbatch.silver.job", ("--available-now",), writes_lake=True),
    Step("gate", "smbatch.verify", ("gate",)),
    Step("gold", "smbatch.gold.job", writes_lake=True),
    Step("publish", "smbatch.gold.publish"),
    Step("finalize", "smbatch.gold.finalize"),
    Step("verify", "smbatch.verify", ("check",)),
)
PARITY = Step("parity", "smbatch.verify", ("parity",))


def select(steps: Sequence[Step], start: str | None = None, stop: str | None = None) -> list[Step]:
    names = [s.name for s in steps]
    for name in (start, stop):
        if name is not None and name not in names:
            raise ValueError(f"không có bước {name!r}; các bước: {', '.join(names)}")
    lo = names.index(start) if start else 0
    hi = names.index(stop) + 1 if stop else len(steps)
    return list(steps[lo:hi])


def run(
    steps: Sequence[Step],
    retries: int = 0,
    retry_delay: float = 30.0,
    execute: Callable[[list[str]], int] | None = None,
    sleep: Callable[[float], None] = time.sleep,
) -> tuple[int, str | None]:
    """Chạy tuần tự; trả ``(mã thoát, bước lỗi)``. Dừng ở bước lỗi đầu tiên (không chạy tiếp)."""
    execute = execute or (lambda cmd: subprocess.run(cmd, check=False).returncode)
    for step in steps:
        for attempt in range(retries + 1):
            print(f"[pipeline] >>> {step.name} (lần {attempt + 1}): {step.module}", flush=True)
            code = execute(step.command())
            if code == 0:
                break
            print(f"[pipeline] {step.name} thoát mã {code}", flush=True)
            if code in NO_RETRY or attempt == retries:
                return code, step.name
            sleep(retry_delay * (2 if code == EXIT_LAKE_BUSY else 1))
    return 0, None


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m smbatch.pipeline", description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("list", help="in các bước theo thứ tự")
    runp = sub.add_parser("run", help="chạy một chu kỳ batch")
    runp.add_argument("--from", dest="start", help="bắt đầu từ bước này")
    runp.add_argument("--to", dest="stop", help="dừng sau bước này")
    runp.add_argument("--retries", type=int, default=0)
    runp.add_argument("--retry-delay", type=float, default=30.0)
    runp.add_argument("--with-parity", action="store_true", help="thêm bước đối chiếu D2")
    args = parser.parse_args(argv)

    steps = (*STEPS, PARITY) if getattr(args, "with_parity", False) else STEPS
    if args.command == "list":
        for step in steps:
            print(f"{step.name:9} {' '.join(step.command('python'))}")
        return 0
    code, failed = run(select(steps, args.start, args.stop), args.retries, args.retry_delay)
    if failed is None:
        print("[pipeline] xong", flush=True)
    elif code == EXIT_QUALITY_GATE:
        print("[pipeline] dừng: cổng chất lượng chặn — xem `python -m smbatch.verify gate`")
    else:
        print(f"[pipeline] dừng ở bước {failed} (mã {code}); sửa rồi chạy lại --from {failed}")
    return code


if __name__ == "__main__":
    sys.exit(main())
