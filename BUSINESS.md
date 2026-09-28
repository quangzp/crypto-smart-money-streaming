# Tài Liệu Đặc Tả Bài Toán: Giám Sát Dòng Tiền On-Chain (Smart Money Tracking)

---

## 1. Bối cảnh & Động lực Bài toán

Trong thị trường tài chính phi tập trung (DeFi & Crypto), blockchain hoạt động như một sổ cái công khai (Public Ledger). Mọi giao dịch chuyển tiền đều minh bạch, nhưng lại ở dạng ẩn danh (chỉ thể hiện qua chuỗi ký tự mã băm địa chỉ ví).

Các thực thể chi phối thị trường — gọi chung là **Smart Money** (bao gồm Quỹ đầu tư mạo hiểm, Đơn vị tạo lập thị trường, Cá voi tài chính) — luôn nắm giữ khối lượng tài sản cực lớn. Do tính chất biến động nhanh:

- Khi họ chuyển tiền lên sàn giao dịch tập trung (CEX), thị trường thường hứng chịu áp lực xả hàng làm tụt giá mạnh.
- Ngược lại, khi họ gom tiền rút về ví riêng, thị trường bước vào pha tích lũy.

Nếu chỉ quan sát thủ công hoặc dùng các công cụ có độ trễ cao, nhà đầu tư cá nhân sẽ chỉ nhận biết được biến động khi giá đã sập hoặc đã tăng xong. Do đó, bài toán đặt ra là: **Làm thế nào để tự động hóa việc phát hiện hành vi xả hàng và đo lường chính xác xu hướng dòng tiền của Smart Money ngay khi sự kiện phát sinh?**

---

## 2. Định nghĩa Thực thể & Dữ liệu Nghiệp vụ

### 2.1. Phân loại Thực thể (Entities)

Để dữ liệu có ý nghĩa kinh tế, các địa chỉ ví trên chuỗi cần được phân loại thành 3 nhóm trọng yếu:

1. **Smart Money (`FUND_MM`):**
   - _Quỹ đầu tư (VCs):_ a16z, Paradigm, Pantera, Jump Crypto... Nắm giữ lượng lớn token dự án từ vòng sớm với giá vốn thấp.
   - _Đơn vị tạo lập thị trường (Market Makers):_ Wintermute, Jump Trading, Cumberland, DWF Labs... Quản lý thanh khoản và luân chuyển tài sản liên tục.
   - _Cá voi lớn (Whales):_ Các ví cá nhân có số dư token quy đổi từ hàng chục triệu USD trở lên.
2. **Sàn giao dịch tập trung (`CEX`):**
   - _Ví nạp & Ví nóng (Hot/Deposit Wallets):_ Thuộc các sàn Binance, Coinbase, OKX, Bybit... Nơi người dùng nạp coin vào để bán lấy tiền mặt hoặc stablecoin.
3. **Thực thể khác (`OTHER`):**
   - Smart contract, cầu nối (Bridges), hoặc người dùng nhỏ lẻ thông thường.

### 2.2. Dữ liệu Đầu vào (Input Data)

#### A. Dòng giao dịch chuyển dịch tài sản (Transaction Stream)

Mỗi sự kiện giao dịch bao gồm các thuộc tính:

- $TxHash$: Mã định danh duy nhất của giao dịch.
- $Timestamp$: Thời điểm giao dịch được xác nhận trên mạng lưới.
- $FromAddress$: Địa chỉ ví chuyển tiền đi.
- $ToAddress$: Địa chỉ ví nhận tiền đến.
- $Token$: Ký hiệu tài sản (ETH, USDT, USDC, WBTC...).
- $Amount$: Số lượng token được chuyển dịch.
- $ValueUSD$: Giá trị quy đổi sang USD tại thời điểm giao dịch.

#### B. Bảng danh bạ định danh (Metadata Labels)

Bảng tra cứu dùng để gán nhãn ngữ nghĩa cho các địa chỉ ví:

- $Address \rightarrow \{EntityName, EntityType\}$
- _Ví dụ:_ `0xdbf5...` $\rightarrow$ `{Name: "Wintermute", Type: "FUND_MM"}`
- _Ví dụ:_ `0x28c6...` $\rightarrow$ `{Name: "Binance 14", Type: "CEX"}`

---

## 3. Bài toán 1: Whale-to-Exchange Detection (Phát hiện Cá mập Nạp Sàn Xả Hàng)

### 3.1. Bản chất Nghiệp vụ

- Quỹ và cá mập thường lưu ký tài sản an toàn tại ví lạnh riêng. Họ **chỉ nạp coin lên sàn CEX khi có nhu cầu thanh lý, chốt lời hoặc cắt lỗ**.
- Việc đưa một lượng tài sản lớn lên sàn tạo ra rủi ro thanh khoản nghiêm trọng. Phát hiện được bước đi này trước khi lệnh bán được đặt vào sổ lệnh (Orderbook) sẽ giúp nhà đầu tư đưa ra quyết định phòng thủ kịp thời.

### 3.2. Không gian Bài toán & Điều kiện Kích hoạt

Một giao dịch $Tx$ được phân loại là **"Tín hiệu Xả hàng Nguy cấp" (Critical Dump Alert)** khi thỏa mãn đồng thời các điều kiện logic sau:

1. **Điều kiện Phân loại Thực thể (Entity Routing):**
   $$\text{EntityType}(Tx.FromAddress) = \text{"FUND\_MM"}$$
   $$\text{EntityType}(Tx.ToAddress) = \text{"CEX"}$$
2. **Điều kiện Giá trị Ngưỡng (Volume Threshold):**
   $$Tx.ValueUSD \ge V_{threshold} \quad (\text{mặc định: } \$1{,}000{,}000)$$
   _(Tránh các cảnh báo rác do giao dịch test mạng hoặc chuyển phí gas nhỏ)._

### 3.3. Quy cách Đầu ra (Alert Output)

Hệ thống xuất ra bản ghi cảnh báo tức thời dạng cấu trúc:

- **Thời điểm:** `2026-09-26 14:35:10`
- **Mức độ rủi ro:** `HIGH / CRITICAL`
- **Người gửi (Gốc):** `Wintermute (Market Maker)`
- **Người nhận (Đích):** `Binance (CEX Deposit)`
- **Chi tiết tài sản:** `10,000,000 USDT` (tương đương `$10,000,000`)
- **Thông điệp:** _Cảnh báo áp lực bán tháo: Quỹ Wintermute vừa chuyển 10 triệu USD lên sàn Binance._

---

## 4. Bài toán 2: Net Flow Windowing (Đo lường Dòng Tiền Ròng theo Khung Thời Gian)

### 4.1. Bản chất Nghiệp vụ

Một sự kiện riêng lẻ chưa phản ánh đầy đủ bức tranh:

- Một quỹ có thể chuyển 2 triệu USD lên sàn, nhưng cùng lúc đó họ lại rút về 10 triệu USD ở một ví phụ khác.
- Do đó, bài toán yêu cầu phải **tổng hợp trạng thái biến động ròng** của từng thực thể trong các khoảng thời gian trượt (Time Windows) để xác định rõ xu thế: **Tích lũy (Gom hàng)** hay **Phân phối (Xả hàng)**.

### 4.2. Mô hình Tính toán Cửa sổ Thời gian (Window Formulation)

Xét một cửa sổ thời gian $W = [t - \Delta t, t]$ (ví dụ: $\Delta t = 10 \text{ phút}$, bước trượt $1 \text{ phút}$) cho một thực thể cụ thể $E$:

#### A. Dòng tiền vào (Inflow)

Tổng giá trị token chuyển **VÀO** tất cả các địa chỉ ví thuộc quyền kiểm soát của thực thể $E$:
$$\text{Inflow}(E, W) = \sum_{Tx \in W, \, Tx.To \in E} Tx.ValueUSD$$

#### B. Dòng tiền ra (Outflow)

Tổng giá trị token chuyển **RỜI KHỎI** tất cả các địa chỉ ví thuộc quyền kiểm soát của thực thể $E$:
$$\text{Outflow}(E, W) = \sum_{Tx \in W, \, Tx.From \in E} Tx.ValueUSD$$

#### C. Dòng tiền ròng (Net Flow)

Hiệu số giữa lượng tài sản đi vào và đi ra:
$$\text{NetFlow}(E, W) = \text{Inflow}(E, W) - \text{Outflow}(E, W)$$

### 4.3. Diễn giải Ý nghĩa Kinh tế

- **$\text{NetFlow} \gg 0$ (Dương lớn):**
  - Tiền ròng chảy mạnh vào thực thể.
  - _Tín hiệu:_ **Tích lũy (Accumulation)**. Quỹ đang mua vào hoặc rút tài sản khỏi sàn về lưu trữ an toàn $\rightarrow$ Tín hiệu tích cực cho giá (Bullish).
- **$\text{NetFlow} \ll 0$ (Âm lớn):**
  - Tiền ròng thất thoát khỏi thực thể.
  - _Tín hiệu:_ **Phân phối (Distribution)**. Quỹ đang liên tục xả tài sản ra ngoài thị trường $\rightarrow$ Tín hiệu tiêu cực cho giá (Bearish).
- **$\text{NetFlow} \approx 0$:**
  - Dòng tiền cân bằng, hoạt động chuyển dịch chủ yếu mang tính chất tái cấu trúc nội bộ giữa các ví của cùng một tổ chức.

---

## 5. Mối Tương Quan Giữa Hai Bài Toán

Hai bài toán được thiết kế để bổ trợ cho nhau ở hai cấp độ phân tích:

| Tiêu chí so sánh        | Bài toán 1: Whale-to-Exchange Detection               | Bài toán 2: Net Flow Windowing                                                   |
| :---------------------- | :---------------------------------------------------- | :------------------------------------------------------------------------------- |
| **Cấp độ phân tích**    | Cấp độ giao dịch đơn lẻ (Event-level)                 | Cấp độ tổng hợp xu hướng (Aggregated-level)                                      |
| **Tính chất thời gian** | Tức thời (Instantaneous)                              | Khung thời gian trượt (Time-series / Windowed)                                   |
| **Mục đích sử dụng**    | Báo động đỏ phản ứng nhanh (Cắt lỗ, hủy lệnh mua sớm) | Phân tích xu hướng dòng vốn trung hạn (Gom hay xả)                               |
| **Giá trị kết hợp**     | Đưa ra tín hiệu nghi vấn đầu tiên                     | Kiểm chứng xem hành vi nạp sàn có thực sự đi kèm với việc rút ròng vốn hay không |

---

## 6. Tiêu chí Đánh giá Thành công của Bài toán (Success Metrics)

1. **Độ chính xác định danh (Label Precision):** Toàn bộ giao dịch kích hoạt cảnh báo phải trỏ chính xác về tên quỹ và tên sàn, loại bỏ tối đa các giao dịch giữa các ví nhỏ lẻ thông thường.
2. **Khả năng giảm thiểu cảnh báo giả (False Positive Reduction):** Thuật toán phân biệt được giữa việc "nạp sàn để bán" với việc "chuyển nội bộ giữa các ví lạnh của cùng một quỹ".
3. **Tính kịp thời của chỉ số Net Flow:** Chỉ số Net Flow phải phản ánh liên tục trạng thái âm/dương theo từng bước trượt thời gian, giúp nhận diện sớm bước chuyển pha của dòng tiền Smart Money.
