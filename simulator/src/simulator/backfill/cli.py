from __future__ import annotations

import argparse
import math
import os
import re
import sys
import time
from pathlib import Path

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
if hasattr(sys.stderr, "reconfigure"):
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")

import httpx
import yaml
from dotenv import load_dotenv

from simulator.backfill.etherscan import (
    EtherscanAccessError,
    EtherscanClient,
    EtherscanError,
    EtherscanRequestLimitError,
    transform_token_tx,
    transform_tx,
)
from simulator.chains import SUPPORTED_CHAINS, get_chain_config
from simulator.storage.sqlite import (
    TOKEN_CONTRACTS,
    connect,
    get_progress,
    record_progress,
    save_raw,
    upsert_seed_addresses,
    upsert_transfers,
)

END_BLOCK_SENTINEL = 99_999_999
MAX_RESULTS_PER_CALL = int(os.environ.get("ETHERSCAN_MAX_RESULTS", "1000"))


def load_seed_entries(path: Path, expected_chain_id: int | None = None) -> list[dict]:
    p = Path(path)
    if not p.is_file():
        raise FileNotFoundError(f"Không tìm thấy file danh sách ví: {path}")

    text = p.read_text(encoding="utf-8-sig")
    if p.suffix.lower() in {".yaml", ".yml"}:
        doc = yaml.safe_load(text)
        if doc is None:
            return []
        if not isinstance(doc, dict) or not isinstance(doc.get("addresses"), list):
            raise ValueError("File YAML phải chứa trường addresses là một danh sách.")
        if (
            expected_chain_id is not None
            and doc.get("chain_id") is not None
            and int(doc["chain_id"]) != expected_chain_id
        ):
            raise ValueError(
                f"Danh sách ví thuộc chain_id={doc['chain_id']}, "
                f"không khớp chain_id={expected_chain_id}."
            )
        entries = []
        seen = set()
        for e in doc["addresses"]:
            if isinstance(e, dict):
                if not isinstance(e.get("address"), str):
                    raise ValueError("Mỗi ví phải có trường address dạng chuỗi.")
                entry = dict(e)
                entry["address"] = e["address"].strip().lower()
                entry["source_label"] = e.get("source_label") or e.get("entity_name") or "seed"
                entry.setdefault("entity_type", "OTHER")
            elif isinstance(e, str):
                entry = {"address": e.strip().lower(), "source_label": "seed"}
            else:
                raise ValueError("Mỗi ví phải là một địa chỉ hoặc một object có address.")
            if entry["address"] not in seen:
                entries.append(entry)
                seen.add(entry["address"])
        return entries

    # Định dạng text danh sách ví (mỗi dòng một địa chỉ, hỗ trợ tab/space)
    entries = []
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        parts = line.split()
        addr = parts[0].lower()
        label = parts[1] if len(parts) > 1 else "seed"
        entries.append({"address": addr, "source_label": label})
    return entries


def load_addresses(path: Path) -> list[str]:
    entries = load_seed_entries(path)
    return [e["address"] for e in entries]


def backfill_module(
    client: EtherscanClient,
    conn,
    address: str,
    module: str,
    args,
    native_symbol: str = "ETH",
    decimals: int = 18,
    token_whitelist: tuple[str, ...] | set[str] | list[str] | None = None,
    token_contracts: dict[str, str] | None = None,
) -> int:
    is_native = module == "txlist"

    def transform(entry: dict) -> dict | None:
        if is_native:
            return transform_tx(entry, native_symbol=native_symbol, decimals=decimals)
        return transform_token_tx(
            entry, token_whitelist=token_whitelist, token_contracts=token_contracts
        )

    contract = None
    if ":" in module:
        symbol = module.split(":", 1)[1]
        contract = (token_contracts or TOKEN_CONTRACTS).get(symbol)

    done = get_progress(conn, address, module)
    start_block = max(args.start_block, done + 1) if done is not None else args.start_block
    total = 0
    page = 1
    while start_block <= args.end_block:
        if is_native:
            payload = client.account_txs(address, start_block, args.end_block, page, args.offset)
        else:
            payload = client.token_transfers(
                address, start_block, args.end_block, page, args.offset, contract
            )
        if getattr(args, "raw", True):
            save_raw(conn, address, module, payload)
        entries = payload.get("result") or []
        if not isinstance(entries, list):
            raise EtherscanError("API trả result không phải danh sách giao dịch.")
        if str(payload.get("status")) == "0" or not entries:
            break
        rows = [row for entry in entries if (row := transform(entry)) is not None]
        total += upsert_transfers(conn, rows)
        last_block = max(int(entry["blockNumber"]) for entry in entries)
        if len(entries) < min(args.offset, MAX_RESULTS_PER_CALL):
            record_progress(conn, address, module, last_block)
            break
        record_progress(conn, address, module, last_block - 1)
        if last_block == start_block:
            page += 1
        else:
            start_block, page = last_block, 1
    return total


ADDRESS_RE = re.compile(r"^0x[0-9a-fA-F]{40}$")


def load_env_safely(env_path: Path | None = None) -> None:
    """Nạp file .env vào os.environ với thứ tự ưu tiên: không ghi đè biến đã có."""
    if env_path is None:
        env_path = Path(__file__).resolve().parents[4] / ".env"
    if env_path.is_file():
        load_dotenv(dotenv_path=env_path, override=False, encoding="utf-8-sig", interpolate=False)


def _resolve_path(path_str: str) -> Path:
    p = Path(path_str)
    if p.is_file():
        return p
    # Thử ở thư mục cha nếu chạy từ simulator/
    parent_p = Path("..") / path_str
    if parent_p.is_file():
        return parent_p
    # Thử từ root dự án
    root_p = Path(__file__).resolve().parents[4] / path_str
    if root_p.is_file():
        return root_p
    return p


def main(argv: list[str] | None = None) -> int:
    # 1. Nạp .env nếu có trước khi đọc biến môi trường (không ghi đè biến có sẵn)
    load_env_safely()

    parser = argparse.ArgumentParser(description="Backfill on-chain crawler multi-chain")
    parser.add_argument(
        "--chain",
        choices=list(SUPPORTED_CHAINS),
        default="ethereum",
        help="chọn blockchain: ethereum|base|bsc|avalanche (mặc định: ethereum)",
    )
    parser.add_argument(
        "--addresses",
        type=Path,
        default=None,
        help="đường dẫn danh sách ví (mặc định theo cấu hình chain trong config/chains.yaml)",
    )
    parser.add_argument(
        "--db",
        default=None,
        help="đường dẫn SQLite (mặc định theo chain, ví dụ simulator.db cho ethereum)",
    )
    parser.add_argument(
        "--api-key",
        default=None,
        help="Etherscan API key (mặc định lấy từ biến môi trường ETHERSCAN_API_KEY hoặc file .env)",
    )
    parser.add_argument("--start-block", type=int, default=0)
    parser.add_argument("--end-block", type=int, default=END_BLOCK_SENTINEL)
    parser.add_argument(
        "--pace", type=float, default=2.5, help="request/giây (gói free Etherscan: 3/s, 100k/ngày)"
    )
    parser.add_argument(
        "--days", type=int, default=0, help="chỉ lấy N ngày gần nhất (0 = theo --start-block)"
    )
    parser.add_argument(
        "--offset", type=int, default=1000, help="số bản ghi mỗi trang (free: ≤1000)"
    )
    parser.add_argument(
        "--token-contracts",
        action="store_true",
        help="tokentx theo từng contract whitelist (ví dụ USDT/USDC/WBTC), không lấy mọi token",
    )
    parser.add_argument(
        "--no-raw",
        dest="raw",
        action="store_false",
        help="không lưu payload thô (ví nóng sàn: ~128 KB nén/lệnh gọi → hàng GB)",
    )
    parser.add_argument("--limit-addresses", type=int, help="chỉ crawl N ví đầu tiên (N > 0)")
    parser.add_argument(
        "--max-requests",
        type=int,
        help="dừng sau N HTTP request, kể cả retry và tra block; có thể chạy lại để resume",
    )
    args = parser.parse_args(argv)

    if args.start_block < 0 or args.end_block < args.start_block:
        parser.error("Cần 0 <= --start-block <= --end-block.")
    if args.days < 0:
        parser.error("--days phải >= 0.")
    if not math.isfinite(args.pace) or args.pace <= 0:
        parser.error("--pace phải là số hữu hạn > 0, đơn vị request/giây.")
    if not 1 <= args.offset <= MAX_RESULTS_PER_CALL:
        parser.error(f"--offset phải trong khoảng 1..{MAX_RESULTS_PER_CALL}.")
    for name in ("limit_addresses", "max_requests"):
        if getattr(args, name) is not None and getattr(args, name) <= 0:
            parser.error(f"--{name.replace('_', '-')} phải > 0.")

    # Thứ tự ưu tiên API key: --api-key > os.environ > .env
    effective_api_key = (args.api_key or os.environ.get("ETHERSCAN_API_KEY") or "").strip()
    if not effective_api_key:
        parser.error(
            "Cần --api-key hoặc biến môi trường ETHERSCAN_API_KEY (hoặc cấu hình trong file .env)."
        )

    chain_cfg = get_chain_config(args.chain)
    if effective_api_key.lower() in {"your_etherscan_api_key_here", "your_key_here"}:
        parser.error("API key vẫn là giá trị mẫu; hãy điền key thật trong .env.")

    # 2. Giải quyết và kiểm tra đường dẫn danh sách ví
    addresses_path = args.addresses
    if addresses_path is None:
        addresses_path = _resolve_path(chain_cfg.seed_addresses_path)

    if not Path(addresses_path).is_file():
        parser.error(
            f"Không tìm thấy file danh sách ví tại '{addresses_path}'. "
            "Hãy kiểm tra file hoặc truyền qua --addresses."
        )

    # Đọc danh sách ví
    try:
        seed_entries = load_seed_entries(addresses_path, expected_chain_id=chain_cfg.chain_id)
    except (OSError, ValueError, yaml.YAMLError) as exc:
        parser.error(f"Không đọc được danh sách ví: {exc}")
    if not seed_entries:
        parser.error(f"Danh sách ví tại '{addresses_path}' rỗng, không có địa chỉ nào để crawl.")

    # Kiểm tra định dạng địa chỉ ví
    invalid_addrs = [e["address"] for e in seed_entries if not ADDRESS_RE.match(e["address"])]
    if invalid_addrs:
        parser.error(
            f"Phát hiện {len(invalid_addrs)} địa chỉ ví sai định dạng EVM "
            f"trong '{addresses_path}': {invalid_addrs[:3]}"
        )

    if args.limit_addresses:
        seed_entries = seed_entries[: args.limit_addresses]
    addresses = [e["address"] for e in seed_entries]

    # 3. Giải quyết đường dẫn DB
    db_path = args.db
    if db_path is None:
        db_path = chain_cfg.default_db

    print("=" * 60)
    print("CRAWLER MULTI-CHAIN — KHỞI CHẠY BACKFILL")
    print(
        f"Blockchain:    {chain_cfg.name} (slug: {chain_cfg.slug}, chain_id: {chain_cfg.chain_id})"
    )
    print(
        f"Native Token:  {chain_cfg.native_token.symbol} "
        f"(decimals: {chain_cfg.native_token.decimals})"
    )
    print(f"Database:      {db_path}")
    print(f"Seed file:     {addresses_path}")
    print(f"Wallets:       {len(addresses)} ví hợp lệ")
    print(f"Block range:   [{args.start_block}, {args.end_block}]")
    if chain_cfg.tokens:
        print(f"Tokens:        {', '.join(chain_cfg.tokens.keys())}")
    else:
        print(
            f"Tokens:        Chưa cấu hình token whitelist cho {chain_cfg.slug} "
            "(chỉ crawl native transfer)"
        )
    print("=" * 60)

    # 4. Kết nối và bảo vệ DB
    try:
        conn = connect(db_path, chain_id=chain_cfg.chain_id, chain_name=chain_cfg.slug)
    except ValueError as exc:
        print(f"LỖI CƠ SỞ DỮ LIỆU: {exc}", file=sys.stderr)
        return 1

    client = None
    try:
        client = EtherscanClient(
            api_key=effective_api_key,
            chain_id=chain_cfg.chain_id,
            pace_per_sec=args.pace,
            max_requests=args.max_requests,
        )
        return _run_backfill(client, conn, seed_entries, addresses, args, chain_cfg, db_path)
    except KeyboardInterrupt:
        print("Đã dừng; chạy lại cùng lệnh để resume.", file=sys.stderr)
        return 130
    finally:
        if client is not None:
            if hasattr(client, "request_count"):
                print(f"HTTP requests đã dùng: {client.request_count}")
            client.close()
        conn.close()


def _run_backfill(client, conn, seed_entries, addresses, args, chain_cfg, db_path) -> int:
    saved_seeds = upsert_seed_addresses(conn, seed_entries)
    print(f"Đã nạp {saved_seeds} địa chỉ ví vào bảng seed_addresses trong DB {db_path}.")

    if args.days:
        try:
            target_ts = int(time.time()) - args.days * 86400
            start_b = client.block_by_time(target_ts)
            args.start_block = max(args.start_block, start_b)
            if args.end_block == END_BLOCK_SENTINEL:
                args.end_block = client.block_by_time(int(time.time()))
            if args.start_block > args.end_block:
                raise EtherscanError("Khoảng block sau khi tính --days không hợp lệ.")
            print(
                f"--days {args.days}: bắt đầu từ block {args.start_block} (timestamp {target_ts})"
            )
        except EtherscanRequestLimitError as exc:
            print(f"DỪNG THEO GIỚI HẠN: {exc}; chạy lại để resume.", file=sys.stderr)
            return 2
        except (EtherscanError, httpx.HTTPError) as exc:
            print(f"LỖI khi lấy block theo thời gian: {exc}", file=sys.stderr)
            return 1

    print(f"Khoảng block thực tế: [{args.start_block}, {args.end_block}]")
    try:
        for index, address in enumerate(addresses, start=1):
            native = backfill_module(
                client=client,
                conn=conn,
                address=address,
                module="txlist",
                args=args,
                native_symbol=chain_cfg.native_token.symbol,
                decimals=chain_cfg.native_token.decimals,
                token_whitelist=chain_cfg.token_whitelist,
                token_contracts=chain_cfg.token_contracts,
            )
            tokens = 0
            if chain_cfg.tokens:
                if args.token_contracts:
                    tokens = sum(
                        backfill_module(
                            client=client,
                            conn=conn,
                            address=address,
                            module=f"tokentx:{symbol}",
                            args=args,
                            native_symbol=chain_cfg.native_token.symbol,
                            decimals=chain_cfg.native_token.decimals,
                            token_whitelist=chain_cfg.token_whitelist,
                            token_contracts=chain_cfg.token_contracts,
                        )
                        for symbol in chain_cfg.tokens
                    )
                else:
                    tokens = backfill_module(
                        client=client,
                        conn=conn,
                        address=address,
                        module="tokentx",
                        args=args,
                        native_symbol=chain_cfg.native_token.symbol,
                        decimals=chain_cfg.native_token.decimals,
                        token_whitelist=chain_cfg.token_whitelist,
                        token_contracts=chain_cfg.token_contracts,
                    )
            print(
                f"[{index}/{len(addresses)}] {address}: +{native} native ({chain_cfg.native_token.symbol}), "
                f"+{tokens} token (deduped)"
            )
    except EtherscanRequestLimitError as exc:
        print(f"DỪNG THEO GIỚI HẠN: {exc}; chạy lại để resume.", file=sys.stderr)
        return 2
    except EtherscanAccessError as exc:
        print(f"\n[LỖI QUYỀN TRUY CẬP HOẶC CHAIN KHÔNG HỢP LỆ]: {exc}", file=sys.stderr)
        return 1
    except (EtherscanError, httpx.HTTPError) as exc:
        print(f"\n[LỖI ETHERSCAN]: {exc}", file=sys.stderr)
        return 1

    row = conn.execute(
        "SELECT MIN(block_number) AS lo, MAX(block_number) AS hi FROM transfers"
    ).fetchone()
    lo = row["lo"] if row and row["lo"] is not None else 0
    hi = row["hi"] if row and row["hi"] is not None else 0
    print(f"Hoàn thành: block range [{lo}, {hi}] trong {db_path} (chain: {chain_cfg.slug})")
    return 0


if __name__ == "__main__":
    sys.exit(main())
