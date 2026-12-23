# Phần III, chủ đề 1 (nửa sau): Phân tích và hiển thị

Phần này đọc bảng `stock_windows` do Flink ghi, tính chỉ báo rồi hiển thị bằng Streamlit.

| Yêu cầu | File | Nơi xem trên dashboard |
|---|---|---|
| Giá, MA, khối lượng | `dashboard/charts.py`, `dashboard/app.py` | Theo dõi > Giá và chỉ báo |
| Bảng tổng hợp | `summary_table` trong `dashboard/indicators.py` | Theo dõi > So sánh 5 mã |
| MA, RSI, cảnh báo | `dashboard/indicators.py` | Theo dõi > Giá và chỉ báo, Cảnh báo |
| Dự báo ARIMA | `dashboard/forecast.py` | Dự báo |
| Tương quan 5 mã | `returns_matrix` trong `dashboard/indicators.py` | Tương quan |
| Replay từ CSV | `dashboard/data_source.py`, `producer/producer.py` | Nguồn dữ liệu ở thanh bên |

## Bước 1. Tạo file cấu hình

Mở Docker Desktop, rồi ở thư mục gốc của dự án:

```powershell
Copy-Item .env.example .env
```

Nếu đã có `.env` từ bản dùng Kafka, vẫn phải chép lại vì địa chỉ broker đã đổi thành `redpanda:29092`.

Chọn nguồn bằng `DATA_MODE` trong `.env`:

| `DATA_MODE` | Dữ liệu | Khi nào dùng |
|---|---|---|
| `yahoo_live` (mặc định) | Giá trực tiếp, không cần key | Sàn Mỹ mở: 9:30–16:00 giờ New York (giờ Việt Nam: 21:30–4:00 mùa đông, 20:30–3:00 mùa hè) |
| `alpaca_live` | Giá trực tiếp, cần điền API key trong `.env` | Sàn Mỹ mở |
| `yahoo_replay` | Phiên gần nhất, phát lại mỗi giây | Sàn đóng cửa |
| `csv_replay` | File `data/replay_1m.csv`, 1 phút thị trường mỗi giây | Demo nhanh, có ngay nhiều khung 1m |

## Bước 2. Chạy pipeline

```powershell
docker compose up -d --build
```

```powershell
docker compose exec flink-jobmanager flink run -d -py /opt/flink/usrlib/job.py
```

Chỉ submit job **một lần**. Nếu đã `docker compose down` thì lần chạy sau phải submit lại.

Kiểm tra từng lớp:

```powershell
docker logs producer --tail 5
```

```powershell
docker exec redpanda rpk topic consume stock_ticks --num 5
```

```powershell
docker exec postgres psql -U streaming -d streaming_db -c "SELECT window_size, count(*), max(window_start) FROM stock_windows GROUP BY 1"
```

Mở dashboard tại http://localhost:8501 và Flink UI tại http://localhost:8081.

**Dữ liệu trực tiếp cần thời gian tích lũy.** MA30 cần 30 khung và ARIMA cần 60 khung: ở khung `5s` là 2,5 phút và 5 phút, ở khung `1m` là 30 phút và 1 giờ. Hãy bật pipeline trước giờ demo.

**Đổi `DATA_MODE`:** sửa `.env`, xóa dữ liệu cũ rồi chạy lại hai lệnh ở trên. Lệnh xóa toàn bộ dữ liệu Redpanda và PostgreSQL của dự án:

```powershell
docker compose down -v
```

Bước xóa này bắt buộc với `csv_replay`: CSV mang thời gian quá khứ nên Flink sẽ bỏ vì đến muộn nếu đã xử lý dữ liệu mới hơn.

### Phương án dự phòng: chỉ chạy dashboard bằng CSV

Dùng khi mất mạng hoặc Docker lỗi. Tắt container dashboard trước vì dùng chung cổng 8501.

```powershell
cd dashboard
```

```powershell
pip install -r requirements.txt
```

```powershell
python -m streamlit run app.py
```

Chọn **Replay CSV** ở thanh bên. Tải CSV mới (từ thư mục gốc, cần `pip install yfinance`):

```powershell
python tools/make_replay_csv.py --sessions 2
```

## Bước 3. Hiểu cách tính để trả lời câu hỏi

**MA (trung bình động đơn giản).** Trung bình `avg_price` của N khung gần nhất. Mặc định MA10 và MA30. MA ngắn cắt lên MA dài là tín hiệu xu hướng tăng, cắt xuống là giảm. MA luôn trễ so với giá.

**RSI (Wilder, 14 khung).** `RSI = 100 × TB_tăng / (TB_tăng + TB_giảm)`, tương đương `100 − 100/(1+RS)`. Trên 70 là quá mua, dưới 30 là quá bán.

**Cảnh báo.** Chỉ phát tại khung mà giá trị *cắt qua* ngưỡng, nên không lặp lại liên tục. Khối lượng đột biến so với trung bình 20 khung *trước đó*.

**ARIMA(p,1,q).** `d=1` vì giá không dừng, phải lấy sai phân. `p, q` từ 0 đến 2 được chọn theo AIC, chỉ trên 80% dữ liệu đầu. 20% cuối dùng để backtest walk-forward: dự báo một khung, rồi mới cho mô hình biết giá thật.

**Vì sao so với naive.** Naive đoán giá khung sau bằng giá hiện tại. Giá ngắn hạn gần với bước ngẫu nhiên, nên ARIMA thường chỉ ngang naive. Đường dự báo gần như nằm ngang là bình thường, không phải lỗi.

**Tương quan.** Tính Pearson trên *lợi suất* từng khung, không phải trên giá: hai chuỗi giá cùng có xu hướng sẽ cho tương quan cao giả tạo. Bước nhảy qua đêm bị loại.

**Vì sao chọn ARIMA thay vì LSTM.** Mỗi lần chỉ có vài trăm khung, quá ít cho LSTM. ARIMA khớp trong vài giây và cho sẵn khoảng tin cậy.

## Giới hạn cần nêu trong báo cáo

1. Flink không ghi giá đóng cửa, nên MA, RSI và ARIMA dùng **giá trung bình khung**. Lấy trung bình trong khung tự tạo ra tự tương quan nhẹ giữa các khung liền nhau, nên phần ARIMA hơn naive (nếu có) không đồng nghĩa với kiếm được lợi nhuận.
2. Ở `yahoo_replay` và `csv_replay`, giá từng giây được **nội suy** từ nến 1 phút theo cùng một khuôn cho cả 5 mã. RSI và tương quan ở khung 1s, 5s vì vậy không phản ánh thị trường. Khi phân tích hãy dùng khung `1m`, hoặc một nguồn trực tiếp.
3. Khối lượng ở hai chế độ đó cũng được rải ngẫu nhiên theo giây, nên tổng trong Flink cao hơn khối lượng thật khoảng 10% (đo trên file CSV đi kèm).
4. Khi đọc CSV trực tiếp, giá trung bình khung được xấp xỉ bằng (H+L+C)/3 nên lệch nhẹ so với kết quả qua Flink.

5. `yahoo_live` gửi khoảng một báo giá mỗi giây cho mỗi mã, không phải từng lệnh khớp. Khối lượng mỗi tick là hiệu của khối lượng lũy kế trong ngày.

## Thay đổi ở nửa đầu của đề tài

`flink_job/job.py`: `sink.buffer-flush.max-rows` tăng từ 5 lên 1000. Với lô 5 dòng, PostgreSQL ghi không kịp khi Flink xử lý dữ liệu tồn. Nghẽn quá 5 giây làm partition bị coi là idle, watermark nhảy vọt và dữ liệu bị bỏ. Khi replay ở 600x, bản cũ mất khoảng một nửa số khung `1m`, bản mới ghi đủ. Độ trễ không đổi vì sink vẫn ghi mỗi 1 giây.

Broker đổi từ Kafka sang Redpanda theo yêu cầu đề. Redpanda dùng cùng giao thức Kafka nên producer và Flink chỉ đổi địa chỉ kết nối.

## Kiểm thử

```powershell
pip install pytest
python -m pytest dashboard/tests
```
