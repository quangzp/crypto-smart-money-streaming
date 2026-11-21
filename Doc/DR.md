# Khôi phục dữ liệu (Disaster Recovery) — luồng Batching

Bất biến I6 (`tasks/fault-tolerance-plan.md`): **mất hoặc hỏng dữ liệu ở tầng nào cũng dựng lại được
từ tầng dưới**, vì mọi bước từ raw zone lên đều tất định (I3) và idempotent.

```
raw zone (nguồn sự thật) ──► bronze ──► silver ──► gold ──► Postgres / Cassandra (kho phục vụ)
     ▲ backup-raw              ▲ rebuild-bronze   ▲ time travel (RESTORE)   ▲ publish / finalize lại
```

Mỗi mục dưới đây có ba phần giống nhau: **dấu hiệu**, **lệnh**, **kiểm** (luôn kết thúc bằng
`smbatch.verify`). Mọi lệnh ghi đều giữ khoá ghi của bảng (D7) — dừng DAG `smart_money_batch` trước
khi khôi phục, nếu không lệnh sẽ thoát mã 75 (bảng đang có writer khác).

## 0. Trước khi làm bất cứ gì

```bash
cd batch
python -m smbatch.verify fingerprint --out reports/incident-before.json   # chụp hiện trạng (kể cả khi đã hỏng)
python -m smbatch.verify check --report reports/incident-check.json        # bất biến nào đang FAIL
python -m smbatch.recover history --table "$GOLD_URI/alerts"               # version nào là bản tốt
```

## RPO / RTO

| Dữ liệu | Cách khôi phục | RPO | RTO đo được (local, 2026-11-21) |
|---|---|---|---|
| Gold (alerts, netflow, netflow_by_token) | `restore-gold` về manifest | 0 | **0,08 s** cho 3 bảng × 200k dòng; dấu vân tay sau khôi phục khớp 100% (đo dấu vân tay 2,8 s) |
| Một bảng Delta bất kỳ | `restore --version N` | 0 (trong cửa sổ VACUUM) | cùng bậc với trên (chỉ ghi một commit) |
| Thư mục bảng bị xoá | dựng lại từ tầng dưới bằng `smbatch.pipeline` | 0 | = thời gian chạy lại các bước Spark (chưa đo trên dữ liệu thật) |
| Bronze | `rebuild-bronze` từ raw | 0 | chưa đo (cần Postgres) |
| Raw zone | `backup-raw` sang bucket thứ hai, copy ngược khi mất | = chu kỳ sao lưu (khuyến nghị mỗi giờ, cùng DAG) | sao lưu 500 trang (1,4 MB): lần đầu 0,6 s, chạy lại 0,05 s; `--verify` SHA-256 1,4 s |
| Checkpoint stream silver | xoá checkpoint + silver, chạy lại silver | 0 | = một lượt silver đầy đủ |
| Postgres: con trỏ ingest, `bronze_loads`, sổ ghi | `scripts/pg-backup.sh dump` hằng ngày | 24 h (con trỏ cũ ⇒ chỉ ingest lại dải đã có) | `pg_restore` + `publish` |
| Postgres / Cassandra: kho phục vụ | `smbatch.gold.publish` + `smbatch.gold.finalize` | 0 | = một lượt publish + finalize |

Số đo bằng `delta-rs` trên ổ local; trên R2 cộng thêm độ trễ mạng mỗi request (restore chỉ ghi một
file `_delta_log` cho mỗi bảng nên vẫn tính bằng giây).

## 1. Job ghi đè / ghi nhầm gold

**Dấu hiệu:** dashboard đổi số bất thường, `verify check` FAIL `served_matches_gold`, hoặc biết có người
chạy job lỗi. Manifest gold (`<gold>/_manifest`, GĐ3) ghi version của từng bảng sau mỗi lượt gold hợp lệ
— thứ ghi vào gold **sau** manifest cuối là thứ cần huỷ.

```bash
python -m smbatch.recover restore-gold --gold-uri "$GOLD_URI"             # về lượt gold hợp lệ cuối
python -m smbatch.recover restore-gold --gold-uri "$GOLD_URI" --previous  # huỷ cả lượt gold cuối (luật/giá sai)
python -m smbatch.recover restore-gold --gold-uri "$GOLD_URI" --run-id 20261120T0100Z
python -m smbatch.gold.publish && python -m smbatch.gold.finalize        # đẩy trạng thái đã khôi phục ra kho phục vụ
```

**Kiểm:** `python -m smbatch.verify fingerprint --out after.json && python -m smbatch.verify compare good.json after.json`
⇒ PASS; `verify check` ⇒ I4/I5 PASS.

Restore là **một commit mới** trỏ về file cũ: lịch sử còn nguyên, nên khôi phục cũng hoàn tác được
(`restore-gold --run-id <lượt trước khôi phục>`). Lệnh ghi thêm manifest `restore:<run_id>` để
`publish`/`finalize`/`verify` đọc đúng trạng thái mới.

## 2. Hỏng một bảng Delta (silver, quarantine, prices…)

```bash
python -m smbatch.recover history --table "$SILVER_URI"
python -m smbatch.recover restore --table "$SILVER_URI" --version 41
python -m smbatch.pipeline run --from gate      # tính lại gold từ silver đã khôi phục
```

Giới hạn: time travel cần file cũ còn trên lake. smbatch **không tự VACUUM**; ai bật VACUUM thì cửa sổ
khôi phục = retention (`delta.deletedFileRetentionDuration`, mặc định 7 ngày).

## 3. Xoá mất thư mục bảng

`_delta_log` mất ⇒ time travel không cứu được (`recover` báo rõ và thoát mã 2). Dựng lại từ tầng dưới
— kết quả identical vì các bước tất định:

| Mất | Lệnh |
|---|---|
| gold | `python -m smbatch.pipeline run --from gold` |
| silver (+ checkpoint) | xoá checkpoint `STREAM_CHECKPOINT_URI` và `quality_runs`, rồi `python -m smbatch.pipeline run --from silver` |
| bronze | mục 4 |
| raw zone | mục 5 |

**Kiểm:** `verify compare` với dấu vân tay chụp trước đó (nếu có) hoặc `verify check` I1/I2 PASS.

## 4. Mất bronze

```bash
python -m smbatch.recover rebuild-bronze --stream transfers_v3 \
    --raw-uri "$RAW_ZONE_URI" --bronze-uri s3://lakehouse/lake/batch/bronze/transfers-rebuilt
```

Đọc mọi dải `done` trong `ingest_ranges`, nạp lại từ raw vào đường dẫn **mới** (không đụng bronze
cũ). Rồi trỏ `BRONZE_URI` sang bảng mới, xoá checkpoint silver và chạy `--from silver`.
**Kiểm:** `verify check` ⇒ `ingest_vs_bronze`, `bronze_accounted` PASS.

## 5. Raw zone — nguồn sự thật

Raw zone là tầng duy nhất không dựng lại được từ trong hệ thống (chỉ fetch lại được từ nguồn, nếu nguồn
còn). Bảo vệ:

1. **Bản sao thứ hai** (bucket khác, tài khoản/khoá khác):
   ```bash
   export RAW_BACKUP_URI=s3://smart-money-backup/raw
   python -m smbatch.recover backup-raw              # tăng dần: chỉ copy file mới
   python -m smbatch.recover backup-raw --verify     # so SHA-256 từng file (thoát 1 nếu thiếu/hỏng)
   ```
   Trang raw có khoá tất định và không bao giờ bị sửa ⇒ "chưa có hoặc khác kích thước" là đủ để copy.
   Chạy sau bước `ingest` mỗi chu kỳ (hoặc mỗi giờ); `--verify` mỗi tuần.
2. **Khoá ghi riêng:** chỉ batch ingest có quyền ghi prefix `raw/`; job khác (silver, gold, drill) dùng
   khoá chỉ đọc raw. Khoá của bucket sao lưu không cấp cho job nào.
3. **Versioning của object store:** MinIO có (`mc version enable`); R2 — **chưa kiểm**, nên không dựa
   vào; bản sao ở mục 1 là lớp bảo vệ chính.

Khôi phục: `backup-raw --raw-uri "$RAW_BACKUP_URI" --backup-uri "$RAW_ZONE_URI"` (copy ngược), rồi
mục 4.

## 6. Mất checkpoint stream silver

Silver là MERGE insert-only theo `dedup_key` ⇒ đọc lại bronze từ đầu không sinh dòng trùng. Xoá
checkpoint rồi chạy lại silver là đủ (chậm hơn vì đọc lại toàn bộ bronze). Luồng Real-time: `REBUILD=1`
(`smplatform.processing.streaming.pipeline`) xoá silver/gold Real-time và dựng lại từ bronze Real-time.

## 7. Sửa luật hoặc giá ⇒ dựng lại

```bash
python -m smbatch.prices.job                       # giá đã sửa
# xoá silver + checkpoint + quality_runs (giá đi vào value_usd ở silver)
python -m smbatch.pipeline run --from silver
python -m smbatch.verify parity --realtime-lake "$LAKE_ROOT"   # (tuỳ) kiểm lại D2
```

Chỉ đổi luật alert (không đổi giá): `--from gold`. Lượt gold mới ghi đè alert theo khoá; alert không còn
thoả luật được đánh `retracted` (không xoá), `finalize` đẩy `retracted` ra dashboard.

## 8. Postgres

Postgres giữ trạng thái **không** dựng lại được từ lake: con trỏ ingest (`ingest_streams`,
`ingest_ranges`), `bronze_loads`, sổ ghi (`data_checks`, `reconcile_runs`, `gold_publish`). Kho phục vụ
(`alerts`, `netflow`…) thì dựng lại được bằng `publish`.

```bash
scripts/pg-backup.sh dump                  # mỗi ngày → data/backups/pg/*.dump (ghi file .part rồi mới đổi tên)
KEEP=14 scripts/pg-backup.sh prune
scripts/pg-backup.sh restore data/backups/pg/smart_money-20261121T010000Z.dump
python -m smbatch.gold.publish && python -m smbatch.verify check
```

Con trỏ khôi phục từ bản dump cũ ⇒ ingest lại các dải sau mốc đó: raw ghi đè cùng khoá, bronze có thể
trùng dòng, silver dedup ⇒ không sai số liệu, chỉ tốn thời gian.

## 9. Cassandra (kho phục vụ Real-time + bản chốt)

`alerts_final` + `finalization_watermark` dựng lại hoàn toàn bằng `python -m smbatch.gold.finalize`
(upsert, idempotent). `alerts` provisional của luồng Real-time mất thì chỉ mất phần chưa được Batching
chốt; sau lượt batch kế tiếp dashboard hiện bản `final`.
