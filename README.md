# Real-Time Market Streaming Pipeline (Stocks & Crypto)

Dự án **Real-Time Streaming Pipeline** chạy hoàn toàn bằng Docker Compose, hỗ trợ theo dõi gần thời gian thực (khung cửa sổ **1 giây**, **5 giây**, **1 phút**) cho **5 đồng Crypto live 24/7** (`BTC`, `ETH`, `SOL`, `BNB`, `XRP`) hoặc **5 mã cổ phiếu Mỹ** (`AAPL`, `MSFT`, `NVDA`, `TSLA`, `AMZN`).

## Kiến trúc hệ thống

```text
[Market Producer: Yahoo Finance WS / Alpaca IEX WS / Binance WS / Replay]
        │  JSON + key=symbol (phân bổ 1-to-1 vào 5 partitions)
        ▼
[Redpanda (tương thích Kafka API): topic `stock_ticks` (5 partitions)]
        │
        ▼
[Apache Flink 1.18.1 (PyFlink + Flink SQL STATEMENT SET)]
  • Event Time + Watermark 3s + Source Idle Timeout 5s
  • Chạy đồng thời 3 Tumbling Windows: `1s`, `5s`, `1m` theo `symbol`
  • Tính: tick_count, avg_price, min_price, max_price, total_volume
  • JDBC Upsert vào PostgreSQL
        │
        ▼
[PostgreSQL 16: bảng `stock_windows` (PK: window_start, window_size, symbol)]
        │
        ▼
[Streamlit Dashboard: giá, MA, RSI, khối lượng, cảnh báo, ARIMA, tương quan]
```

## Cấu trúc thư mục

```text
.
├── docker-compose.yml        # Redpanda, PostgreSQL, Producer, Flink (JM + TM), Dashboard
├── .env.example              # Mẫu biến môi trường (copy thành .env trước khi chạy)
├── postgres/
│   └── init.sql              # Tự tạo bảng `stock_windows` và composite indexes
├── producer/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── producer.py           # yahoo_live, alpaca_live, binance_crypto, yahoo_replay, csv_replay
├── dashboard/                # Streamlit (xem docs/PHAN_3_DASHBOARD.md)
├── data/replay_1m.csv        # Nến 1 phút dùng cho chế độ replay
├── tools/make_replay_csv.py  # Tải lại file CSV từ Yahoo Finance
└── flink_job/
    ├── Dockerfile            # Flink 1.18.1 + PyFlink + Kafka/JDBC/PostgreSQL JAR connectors
    └── job.py                # Flink SQL STATEMENT SET chạy đồng thời 1s, 5s, 1m
```

## Hướng dẫn khởi chạy nhanh

### 1. Tạo file `.env`
```powershell
Copy-Item .env.example .env
```
Chọn chế độ dữ liệu bằng biến `DATA_MODE` trong `.env`:
- `DATA_MODE=yahoo_live` (mặc định): Giá trực tiếp từ **Yahoo Finance WebSocket**, không cần API key. Chỉ có dữ liệu khi sàn Mỹ mở cửa (9:30–16:00 giờ New York).
- `DATA_MODE=binance_crypto`: Nhận lệnh khớp thực tế 24/7 từ **Binance Public WebSocket** (không cần API key) cho `BTC, ETH, SOL, BNB, XRP`.
- `DATA_MODE=yahoo_replay`: Tải phiên `1m` gần nhất từ **Yahoo Finance** cho `AAPL, MSFT, NVDA, TSLA, AMZN` và nội suy phát lại mỗi 1 giây.
- `DATA_MODE=csv_replay`: Phát lại `data/replay_1m.csv` đúng một lượt, giữ nguyên thời gian gốc, tốc độ theo `REPLAY_SPEED`.
- `DATA_MODE=alpaca_live`: Kết nối **Alpaca Market Data WebSocket (`iex`)** cho 5 cổ phiếu (cần điền `ALPACA_API_KEY` và `ALPACA_SECRET_KEY`).

### 2. Khởi chạy toàn bộ dịch vụ
```powershell
docker compose up -d --build
```

### 3. Submit Flink Streaming Job
```powershell
docker compose exec flink-jobmanager flink run -d -py /opt/flink/usrlib/job.py
```
Mở Flink Web UI tại http://localhost:8081 để theo dõi job **Real-Time Stock Multi-Window (1s, 5s, 1m)**.

### 4. Mở dashboard
http://localhost:8501. Hướng dẫn chi tiết: [docs/PHAN_3_DASHBOARD.md](docs/PHAN_3_DASHBOARD.md).

## Kiểm tra dữ liệu real-time

**Xem bảng giá 5 đồng Crypto tự động cập nhật mỗi 2 giây (PowerShell):**
```powershell
while ($true) {
  Clear-Host
  docker exec postgres psql -U streaming -d streaming_db -c "SELECT DISTINCT ON (symbol) symbol, window_start, tick_count, ROUND(avg_price::numeric, 4) AS avg_price, ROUND(min_price::numeric, 4) AS min_price, ROUND(max_price::numeric, 4) AS max_price, total_volume AS vol_usd FROM stock_windows WHERE window_size = '5s' AND symbol IN ('BTC','ETH','SOL','BNB','XRP') ORDER BY symbol, window_start DESC;"
  Start-Sleep -Seconds 2
}
```

**Xem bảng giá 5 cổ phiếu (khung `5s`, có thể đổi thành `'1s'` hoặc `'1m'`):**
```powershell
docker exec postgres psql -U streaming -d streaming_db -c "SELECT DISTINCT ON (symbol) symbol, window_start, tick_count, ROUND(avg_price::numeric, 2) AS avg_price, ROUND(min_price::numeric, 2) AS min_price, ROUND(max_price::numeric, 2) AS max_price, total_volume FROM stock_windows WHERE window_size = '5s' AND symbol IN ('AAPL','MSFT','NVDA','TSLA','AMZN') ORDER BY symbol, window_start DESC;"
```

**Xem luồng message trực tiếp trên Redpanda:**
```powershell
docker exec -it redpanda rpk topic consume stock_ticks --offset end
```
