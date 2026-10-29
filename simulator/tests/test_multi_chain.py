from __future__ import annotations

from argparse import Namespace
import sqlite3
import pytest
import httpx

from simulator.backfill.cli import backfill_module, load_addresses, load_seed_entries, main
from simulator.backfill.etherscan import (
    EtherscanAccessError,
    EtherscanClient,
    EtherscanError,
    transform_token_tx,
    transform_tx,
)
from simulator.chains import get_chain_config, load_chains_config
from simulator.storage.sqlite import (
    SCHEMA_VERSION,
    connect,
    get_db_metadata,
    get_progress,
    migrate,
    upsert_seed_addresses,
    upsert_transfers,
)


def _client_with_response(payload: dict, chain_id: int) -> tuple[EtherscanClient, list[httpx.Request]]:
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, json=payload)

    client = EtherscanClient(
        api_key="test-api-key",
        chain_id=chain_id,
        pace_per_sec=1000.0,
    )
    client._client = httpx.Client(transport=httpx.MockTransport(handler))
    return client, seen


# =========================================================================
# 1. Bốn chain gửi đúng chainid qua HTTP mock
# =========================================================================
@pytest.mark.parametrize(
    ("chain_slug", "expected_chain_id"),
    [
        ("ethereum", 1),
        ("base", 8453),
        ("bsc", 56),
        ("avalanche", 43114),
    ],
)
def test_four_chains_send_correct_chainid_via_mock(chain_slug: str, expected_chain_id: int):
    cfg = get_chain_config(chain_slug)
    assert cfg.chain_id == expected_chain_id

    dummy_payload = {"status": "1", "message": "OK", "result": []}
    client, seen = _client_with_response(dummy_payload, chain_id=cfg.chain_id)

    client.account_txs("0x" + "11" * 20, 0, 100, 1, 10)
    assert len(seen) == 1
    assert seen[0].url.params["chainid"] == str(expected_chain_id)

    client.token_transfers("0x" + "11" * 20, 0, 100, 1, 10)
    assert len(seen) == 2
    assert seen[1].url.params["chainid"] == str(expected_chain_id)


# =========================================================================
# 2. Chain không hợp lệ bị từ chối rõ ràng & phân loại lỗi API
# =========================================================================
def test_invalid_chain_rejected_clearly():
    with pytest.raises(ValueError, match="Chain không hợp lệ: 'solana'"):
        get_chain_config("solana")

    with pytest.raises(ValueError, match="Chain không hợp lệ: '999999'"):
        get_chain_config(999999)


def test_etherscan_access_denied_or_invalid_chain_raises_clear_error():
    payload = {
        "status": "0",
        "message": "NOTOK",
        "result": "Endpoint not available for this chain",
    }
    client, _ = _client_with_response(payload, chain_id=999)
    with pytest.raises(EtherscanAccessError, match="Etherscan API lỗi quyền truy cập hoặc chain không hỗ trợ"):
        client.account_txs("0x" + "11" * 20, 0, 100, 1, 10)


# =========================================================================
# 3. Native transfer được chuẩn hóa đúng symbol và decimals
# =========================================================================
def test_native_transfers_normalized_correctly():
    raw_tx = {
        "hash": "0xABC123",
        "blockNumber": "12345",
        "timeStamp": "1727300000",
        "from": "0x1111111111111111111111111111111111111111",
        "to": "0x2222222222222222222222222222222222222222",
        "value": "2000000000000000000",
    }

    # Ethereum
    eth_tx = transform_tx(raw_tx, native_symbol="ETH", decimals=18)
    assert eth_tx["token_symbol"] == "ETH"
    assert eth_tx["decimals"] == 18
    assert eth_tx["amount_raw"] == "2000000000000000000"
    assert eth_tx["token_address"] is None

    # BNB Smart Chain
    bsc_tx = transform_tx(raw_tx, native_symbol="BNB", decimals=18)
    assert bsc_tx["token_symbol"] == "BNB"
    assert bsc_tx["decimals"] == 18

    # Avalanche C-Chain
    avax_tx = transform_tx(raw_tx, native_symbol="AVAX", decimals=18)
    assert avax_tx["token_symbol"] == "AVAX"
    assert avax_tx["decimals"] == 18

    # Base
    base_tx = transform_tx(raw_tx, native_symbol="ETH", decimals=18)
    assert base_tx["token_symbol"] == "ETH"
    assert base_tx["decimals"] == 18


# =========================================================================
# 4. Cấu hình token Ethereum không bị dùng nhầm cho chain khác
# =========================================================================
def test_ethereum_token_config_not_applied_to_other_chains():
    eth_cfg = get_chain_config("ethereum")
    bsc_cfg = get_chain_config("bsc")

    eth_usdt_tx = {
        "hash": "0xTOKEN1",
        "logIndex": "0",
        "blockNumber": "100",
        "timeStamp": "1727300000",
        "from": "0x1111111111111111111111111111111111111111",
        "to": "0x2222222222222222222222222222222222222222",
        "value": "5000000",
        "tokenSymbol": "USDT",
        "tokenDecimal": "6",
        "contractAddress": "0xdac17f958d2ee523a2206206994597c13d831ec7",
    }

    # Trên Ethereum: USDT khớp contract và whitelist -> được nhận
    eth_res = transform_token_tx(
        eth_usdt_tx,
        token_whitelist=eth_cfg.token_whitelist,
        token_contracts=eth_cfg.token_contracts,
    )
    assert eth_res is not None
    assert eth_res["token_symbol"] == "USDT"

    # Trên BSC: Chưa whitelist USDT Ethereum contract -> phải trả về None
    bsc_res = transform_token_tx(
        eth_usdt_tx,
        token_whitelist=bsc_cfg.token_whitelist,
        token_contracts=bsc_cfg.token_contracts,
    )
    assert bsc_res is None


# =========================================================================
# 5. DB và tiến độ crawl độc lập giữa các chain & ngăn dùng nhầm DB
# =========================================================================
def test_db_isolation_and_conflict_prevention(tmp_path):
    eth_db_path = tmp_path / "eth.db"
    bsc_db_path = tmp_path / "bsc.db"

    # Khởi tạo DB Ethereum với chain_id=1
    eth_conn = connect(eth_db_path, chain_id=1, chain_name="ethereum")
    eth_meta = get_db_metadata(eth_conn)
    assert eth_meta["chain_id"] == "1"
    assert eth_meta["chain_name"] == "ethereum"

    # Khởi tạo DB BSC với chain_id=56
    bsc_conn = connect(bsc_db_path, chain_id=56, chain_name="bsc")
    bsc_meta = get_db_metadata(bsc_conn)
    assert bsc_meta["chain_id"] == "56"
    assert bsc_meta["chain_name"] == "bsc"

    # Ngăn việc mở DB Ethereum bằng chain_id của BSC
    with pytest.raises(ValueError, match="Xung đột cơ sở dữ liệu"):
        connect(eth_db_path, chain_id=56, chain_name="bsc")

    # Ngăn việc mở DB BSC bằng chain_id của Ethereum
    with pytest.raises(ValueError, match="Xung đột cơ sở dữ liệu"):
        connect(bsc_db_path, chain_id=1, chain_name="ethereum")


# =========================================================================
# 6. SQLite Migration từ v2 lên v3 bảo toàn dữ liệu & hỗ trợ BNB/AVAX
# =========================================================================
def test_sqlite_migration_v2_to_v3_preserves_data_and_allows_new_tokens(tmp_path):
    db_path = tmp_path / "legacy_v2.db"
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row

    # Tạo bảng transfers theo schema v2 cũ (chỉ có ETH, USDT, USDC, WBTC)
    conn.execute(
        """
        CREATE TABLE transfers (
            tx_hash       TEXT    NOT NULL,
            log_index     INTEGER NOT NULL,
            block_number  INTEGER NOT NULL,
            block_time    INTEGER NOT NULL,
            from_address  TEXT    NOT NULL,
            to_address    TEXT,
            token_symbol  TEXT    NOT NULL
                            CHECK (token_symbol IN ('ETH', 'USDT', 'USDC', 'WBTC')),
            token_address TEXT,
            amount_raw    TEXT    NOT NULL,
            decimals      INTEGER NOT NULL,
            PRIMARY KEY (tx_hash, log_index)
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE db_meta (
            key   TEXT PRIMARY KEY,
            value TEXT NOT NULL
        )
        """
    )
    conn.execute("INSERT INTO db_meta VALUES ('schema_version', '2')")

    # Chèn dữ liệu cũ
    conn.execute(
        """
        INSERT INTO transfers VALUES
        ('0x1', 0, 100, 1727300000, '0xaaa', '0xbbb', 'ETH', NULL, '1000', 18),
        ('0x2', 0, 101, 1727300012, '0xaaa', '0xbbb', 'USDT', '0xdac17f', '500', 6)
        """
    )
    conn.commit()

    # Thực hiện migration bằng connect() mới
    migrated_conn = connect(db_path, chain_id=1, chain_name="ethereum")

    # Kiểm tra schema version đã lên 3
    meta = get_db_metadata(migrated_conn)
    assert meta["schema_version"] == "3"

    # Kiểm tra dữ liệu cũ không bị mất
    rows = migrated_conn.execute("SELECT tx_hash, token_symbol FROM transfers ORDER BY block_number").fetchall()
    assert len(rows) == 2
    assert rows[0]["token_symbol"] == "ETH"
    assert rows[1]["token_symbol"] == "USDT"

    # Chèn token mới của BSC (BNB) và Avalanche (AVAX) thành công vào schema mới
    new_rows = [
        {
            "tx_hash": "0x3",
            "log_index": 0,
            "block_number": 200,
            "block_time": 1727300100,
            "from_address": "0xaaa",
            "to_address": "0xbbb",
            "token_symbol": "BNB",
            "token_address": None,
            "amount_raw": "1000000000000000000",
            "decimals": 18,
        },
        {
            "tx_hash": "0x4",
            "log_index": 0,
            "block_number": 201,
            "block_time": 1727300112,
            "from_address": "0xaaa",
            "to_address": "0xbbb",
            "token_symbol": "AVAX",
            "token_address": None,
            "amount_raw": "2000000000000000000",
            "decimals": 18,
        },
    ]
    inserted = upsert_transfers(migrated_conn, new_rows)
    assert inserted == 2


# =========================================================================
# 7. Crawl lại không tạo bản trùng; resume tiếp tục đúng
# =========================================================================
class FakeMultiChainEtherscan:
    def __init__(self, last_block: int = 105):
        self.last_block = last_block
        self.calls: list[int] = []

    def account_txs(self, address, start_block, end_block, page, offset) -> dict:
        self.calls.append(start_block)
        blocks = list(range(start_block, self.last_block + 1))[(page - 1) * offset : page * offset]
        if not blocks:
            return {"status": "0", "message": "No transactions found", "result": []}
        return {
            "status": "1",
            "message": "OK",
            "result": [
                {
                    "hash": f"0x{b:064x}",
                    "blockNumber": str(b),
                    "timeStamp": str(1727300000 + b * 12),
                    "from": address,
                    "to": "0x" + "22" * 20,
                    "value": "1000000000000000000",
                }
                for b in blocks
            ],
        }

    def token_transfers(self, address, start_block, end_block, page, offset, contract=None) -> dict:
        return {"status": "0", "message": "No transactions found", "result": []}


def test_recrawl_dedup_and_resume_across_chains(tmp_path):
    conn = connect(tmp_path / "bsc.db", chain_id=56, chain_name="bsc")
    fake_client = FakeMultiChainEtherscan(last_block=105)
    args = Namespace(start_block=100, end_block=99_999_999, offset=2)
    address = "0x" + "aa" * 20

    # Lần 1: Crawl từ 100 đến 105 (6 block -> 6 giao dịch)
    first_run = backfill_module(
        fake_client, conn, address, "txlist", args, native_symbol="BNB", decimals=18
    )
    assert first_run == 6
    assert get_progress(conn, address, "txlist") == 105

    count_1 = conn.execute("SELECT COUNT(*) AS c FROM transfers").fetchone()["c"]
    assert count_1 == 6

    # Lần 2: Chạy lại cùng phạm vi -> watermark tự nhảy lên 106, 0 bản ghi mới
    second_run = backfill_module(
        fake_client, conn, address, "txlist", args, native_symbol="BNB", decimals=18
    )
    assert second_run == 0
    assert fake_client.calls[-1] == 106

    count_2 = conn.execute("SELECT COUNT(*) AS c FROM transfers").fetchone()["c"]
    assert count_2 == 6  # Không bị duplicate


# =========================================================================
# 8. Backward Compatibility: Cách gọi Ethereum cũ vẫn hoạt động trơn tru
# =========================================================================
def test_backward_compatibility_defaults(tmp_path):
    conn = connect(tmp_path / "eth_default.db")
    fake_client = FakeMultiChainEtherscan(last_block=102)
    args = Namespace(start_block=100, end_block=99_999_999, offset=10)
    address = "0x" + "33" * 20

    # Gọi hàm với tham số mặc định (không truyền native_symbol/decimals)
    inserted = backfill_module(fake_client, conn, address, "txlist", args)
    assert inserted == 3

    rows = conn.execute("SELECT token_symbol, decimals FROM transfers").fetchall()
    for row in rows:
        assert row["token_symbol"] == "ETH"
        assert row["decimals"] == 18


# =========================================================================
# 9. Phase 02: Xuất ví đúng chain, giữ nhãn, loại trùng & từ chối địa chỉ sai
# =========================================================================
def test_seed_extraction_filters_chain_and_rejects_invalid_addresses():
    import io
    from simulator.chains import extract_chain_seed_entries

    mock_csv = io.StringIO(
        "address,chainId,label,nameTag\n"
        # 1. Địa chỉ hợp lệ trên Base (8453)
        "0x0cf966857325db9a9b4dada66e80ce581c18aca1,8453,coinbase,Coinbase: Deployer\n"
        # 2. Địa chỉ bị rút gọn có '...' trên Base -> Phải bị từ chối
        "0x1985ea6e...2fdb25c87,8453,exchange,Coinbase 35\n"
        # 3. Địa chỉ trên Ethereum (1) -> Không được lọt vào Base
        "0x073dca8acbc11ffb0b5ae7ef171e4c0b065ffa47,1,alameda-research,Alameda Research 1\n"
        # 4. Địa chỉ trùng lặp trên Base -> Phải được deduplicate
        "0x0cf966857325db9a9b4dada66e80ce581c18aca1,8453,coinbase,Coinbase: Duplicate\n"
    )

    entries = extract_chain_seed_entries(mock_csv, chain_id=8453)

    # Chỉ có duy nhất 1 địa chỉ hợp lệ được chọn
    assert len(entries) == 1
    assert entries[0]["address"] == "0x0cf966857325db9a9b4dada66e80ce581c18aca1"
    assert entries[0]["entity_name"] == "Coinbase"
    assert entries[0]["entity_type"] == "CEX"
    assert entries[0]["source_label"] == "coinbase"
    assert entries[0]["source_tag"] == "Coinbase: Deployer"


# =========================================================================
# 10. Phase 02: Cấu hình trỏ đúng file ví từng chain và file tồn tại thực tế
# =========================================================================
@pytest.mark.parametrize(
    ("chain_slug", "expected_file"),
    [
        ("ethereum", "config/seed_addresses.yaml"),
        ("base", "config/seed_addresses_base.yaml"),
        ("bsc", "config/seed_addresses_bsc.yaml"),
        ("avalanche", "config/seed_addresses_avalanche.yaml"),
    ],
)
def test_chains_config_points_to_correct_seed_files(chain_slug: str, expected_file: str):
    from pathlib import Path
    cfg = get_chain_config(chain_slug)
    assert cfg.seed_addresses_path == expected_file

    # Kiểm tra file thực tế có tồn tại trên đĩa không
    file_path = Path(expected_file)
    if not file_path.is_file():
        file_path = Path(__file__).resolve().parents[2] / expected_file
    assert file_path.is_file(), f"File ví {expected_file} không tồn tại!"

    # Kiểm tra file ví nạp được danh sách địa chỉ không rỗng
    addrs = load_addresses(file_path)
    assert len(addrs) > 0


# =========================================================================
# 11. Phase 02: Nạp API key đúng thứ tự ưu tiên & không làm lộ key
# =========================================================================
def test_api_key_sanitization_in_http_error():
    from tenacity import stop_after_attempt

    secret_key = "super_secret_etherscan_key_12345"

    def mock_error_handler(request: httpx.Request) -> httpx.Response:
        # Giả lập httpx error có chứa URL kèm secret key
        return httpx.Response(500, request=request)

    client = EtherscanClient(api_key=secret_key, chain_id=1, pace_per_sec=1000.0)
    client._client = httpx.Client(transport=httpx.MockTransport(mock_error_handler))

    with pytest.raises(httpx.HTTPError) as exc_info:
        # Gọi trực tiếp qua _get
        EtherscanClient._get.retry_with(stop=stop_after_attempt(1))(client, {"module": "account"})

    err_str = str(exc_info.value)
    # Tuyệt đối không để lộ key trong error message
    assert secret_key not in err_str
    assert "[REDACTED]" in err_str


# =========================================================================
# 12. Phase 02: Lỗi quyền truy cập không bị nhầm thành 'không có giao dịch'
# =========================================================================
def test_free_tier_rejection_not_treated_as_no_data():
    payload = {
        "status": "0",
        "message": "NOTOK",
        "result": "Free API Plan does not support this chain. Please upgrade to Pro",
    }
    client, _ = _client_with_response(payload, chain_id=8453)

    # Phải ném EtherscanAccessError, không được trả về [] hay xem như không có tx
    with pytest.raises(EtherscanAccessError, match="Etherscan API lỗi quyền truy cập"):
        client.account_txs("0x" + "11" * 20, 0, 100, 1, 10)

    # Kiểm tra chuỗi phản hồi thực tế từ Etherscan V2 trên BSC/Avalanche
    real_v2_payload = {
        "status": "0",
        "message": "NOTOK",
        "result": "Free API access is not supported for this chain. Please upgrade your api plan for full chain coverage. https://etherscan.io/apis",
    }
    client_v2, _ = _client_with_response(real_v2_payload, chain_id=56)
    with pytest.raises(EtherscanAccessError, match="Etherscan API lỗi quyền truy cập"):
        client_v2.account_txs("0x" + "22" * 20, 0, 100, 1, 10)


# =========================================================================
# 13. Phase 02: Bảo vệ DB cũ có dữ liệu nhưng thiếu metadata chain_id
# =========================================================================
def test_legacy_db_with_data_cannot_be_reassigned_to_new_chain(tmp_path):
    db_path = tmp_path / "legacy_without_chain_meta.db"
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row

    # Tạo bảng transfers với schema v2/v3 và chèn 1 bản ghi giao dịch
    conn.execute(
        """
        CREATE TABLE transfers (
            tx_hash       TEXT    NOT NULL,
            log_index     INTEGER NOT NULL,
            block_number  INTEGER NOT NULL,
            block_time    INTEGER NOT NULL,
            from_address  TEXT    NOT NULL,
            to_address    TEXT,
            token_symbol  TEXT    NOT NULL,
            token_address TEXT,
            amount_raw    TEXT    NOT NULL,
            decimals      INTEGER NOT NULL,
            PRIMARY KEY (tx_hash, log_index)
        )
        """
    )
    conn.execute(
        """
        INSERT INTO transfers VALUES
        ('0x100', 0, 100, 1727300000, '0xaaa', '0xbbb', 'ETH', NULL, '1000', 18)
        """
    )
    conn.commit()
    conn.close()

    # 1. Mở DB này cho BSC (chain_id=56) -> Phải bị CHẶN vì DB đã có dữ liệu nhưng thiếu metadata
    with pytest.raises(ValueError, match="Bảo vệ dữ liệu"):
        connect(db_path, chain_id=56, chain_name="bsc")

    # 2. Mở DB này cho Ethereum (chain_id=1) -> Phải được chấp nhận và gắn metadata Ethereum
    eth_conn = connect(db_path, chain_id=1, chain_name="ethereum")
    meta = get_db_metadata(eth_conn)
    assert meta["chain_id"] == "1"
    assert meta["chain_name"] == "ethereum"

    # 3. Tạo DB hoàn toàn mới (chưa có transfers) -> Phải cho phép gán BSC (chain_id=56)
    new_db_path = tmp_path / "fresh_new.db"
    bsc_conn = connect(new_db_path, chain_id=56, chain_name="bsc")
    new_meta = get_db_metadata(bsc_conn)
    assert new_meta["chain_id"] == "56"

