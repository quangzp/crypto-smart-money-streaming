"""Danh mục chỉ số — nguồn duy nhất: API trả cho frontend, Spark/Python dùng chung ``id``.

Mọi chỉ số tính cho ETH (native) trên mạng Ethereum. ``entity``:
- ``all``: tổng mọi sàn (hoặc mọi quỹ) đang theo dõi; hoặc tên sàn/quỹ cụ thể (``Binance``…)
- ``binance``: chỉ số thị trường lấy từ Binance
"""

from __future__ import annotations

from dataclasses import asdict, dataclass

ASSET = "ETH"


@dataclass(frozen=True)
class MetricDef:
    id: str
    name: str
    category: str  # exchange_flows | smart_money | market
    unit: str  # ETH | USD | ratio | % | count
    chart: str  # bar | line
    agg: str  # sum (cộng dồn theo kỳ) | last (giá trị cuối kỳ) | mean
    description: str
    source: str = "onchain"  # onchain | market
    entity_kind: str | None = "exchange"  # exchange | fund | None (không chia theo entity)
    featured: str | None = None  # onchain | futures — hiện ở khối "Featured indicators"

    def to_dict(self) -> dict:
        return asdict(self)


METRICS: list[MetricDef] = [
    MetricDef(
        "exchange_reserve",
        "Exchange Reserve",
        "exchange_flows",
        "ETH",
        "line",
        "last",
        "Tổng ETH nằm trên các ví sàn đang theo dõi (cộng dồn netflow từ lúc bắt đầu theo dõi). "
        "Reserve giảm = ETH rút khỏi sàn (ít áp lực bán); tăng = áp lực bán tiềm năng.",
        featured="onchain",
    ),
    MetricDef(
        "exchange_netflow",
        "Exchange Netflow (Total)",
        "exchange_flows",
        "ETH",
        "bar",
        "sum",
        "Inflow − Outflow của các sàn. Dương lớn = nạp lên sàn nhiều (thường để bán, bearish); "
        "âm lớn = rút về ví riêng (tích lũy, bullish). Đã loại chuyển nội bộ cùng sàn.",
        featured="onchain",
    ),
    MetricDef(
        "exchange_inflow",
        "Exchange Inflow (Total)",
        "exchange_flows",
        "ETH",
        "bar",
        "sum",
        "Tổng ETH chuyển VÀO ví sàn từ ví không thuộc chính sàn đó.",
    ),
    MetricDef(
        "exchange_outflow",
        "Exchange Outflow (Total)",
        "exchange_flows",
        "ETH",
        "bar",
        "sum",
        "Tổng ETH chuyển RA khỏi ví sàn tới ví không thuộc chính sàn đó.",
    ),
    MetricDef(
        "exchange_whale_ratio",
        "Exchange Whale Ratio",
        "exchange_flows",
        "ratio",
        "line",
        "mean",
        "Tỷ trọng 10 giao dịch nạp sàn lớn nhất trong tổng inflow của ngày. Cao (> 0,85) = cá voi "
        "đang chiếm phần lớn dòng nạp sàn → rủi ro bán tháo.",
        featured="onchain",
    ),
    MetricDef(
        "fund_netflow",
        "Smart Money Netflow",
        "smart_money",
        "ETH",
        "bar",
        "sum",
        "Inflow − Outflow của ví quỹ / market maker (FUND_MM). Dương = smart money tích lũy; "
        "âm = đang phân phối.",
        entity_kind="fund",
        featured="onchain",
    ),
    MetricDef(
        "fund_inflow",
        "Smart Money Inflow",
        "smart_money",
        "ETH",
        "bar",
        "sum",
        "ETH chảy VÀO ví quỹ / market maker từ ví không thuộc chính quỹ đó "
        "(gom hàng, nhận từ sàn/OTC).",
        entity_kind="fund",
    ),
    MetricDef(
        "fund_outflow",
        "Smart Money Outflow",
        "smart_money",
        "ETH",
        "bar",
        "sum",
        "ETH chảy RA khỏi ví quỹ / market maker (nạp sàn, chuyển OTC, phân phối).",
        entity_kind="fund",
    ),
    MetricDef(
        "fund_to_exchange",
        "Fund → Exchange Flow",
        "smart_money",
        "ETH",
        "bar",
        "sum",
        "ETH quỹ / market maker nạp thẳng lên sàn — tín hiệu chuẩn bị bán của smart money.",
        entity_kind="fund",
    ),
    MetricDef(
        "whale_alerts",
        "Whale-to-Exchange Alerts",
        "smart_money",
        "count",
        "bar",
        "sum",
        "Số giao dịch FUND_MM → CEX có giá trị ≥ $1M (Critical Dump Alert, BUSINESS.md bài toán "
        "1).",
        entity_kind=None,
        featured="onchain",
    ),
    MetricDef(
        "price",
        "Price (USD)",
        "market",
        "USD",
        "line",
        "last",
        "Giá ETH/USDT (Binance spot, nến 1 giờ).",
        source="market",
        entity_kind=None,
    ),
    MetricDef(
        "funding_rate",
        "Funding Rates",
        "market",
        "%",
        "line",
        "mean",
        "Funding rate hợp đồng vĩnh cửu ETHUSDT (Binance, mỗi 8 giờ). Dương cao = phe long trả "
        "phí, "
        "thị trường quá nóng; âm = phe short chiếm ưu thế.",
        source="market",
        entity_kind=None,
        featured="futures",
    ),
    MetricDef(
        "open_interest",
        "Open Interest",
        "market",
        "ETH",
        "line",
        "last",
        "Tổng vị thế phái sinh đang mở trên ETHUSDT perpetual (Binance). Tăng nhanh = đòn bẩy "
        "tích tụ.",
        source="market",
        entity_kind=None,
        featured="futures",
    ),
    MetricDef(
        "taker_buy_sell_ratio",
        "Taker Buy Sell Ratio",
        "market",
        "ratio",
        "line",
        "mean",
        "Khối lượng taker mua / taker bán (futures). > 1 = phe mua chủ động áp đảo.",
        source="market",
        entity_kind=None,
        featured="futures",
    ),
]

BY_ID = {m.id: m for m in METRICS}
ONCHAIN_POINT_METRICS = [
    "exchange_inflow",
    "exchange_outflow",
    "exchange_netflow",
    "fund_inflow",
    "fund_outflow",
    "fund_netflow",
    "fund_to_exchange",
    "whale_alerts",
]
