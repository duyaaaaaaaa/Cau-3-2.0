import os
import time

import pandas as pd
import psycopg
import streamlit as st

import charts
from data_source import STEP, load_csv, load_postgres, replay_slice
from forecast import MIN_POINTS, run_forecast
from indicators import add_indicators, find_alerts, returns_matrix, summary_table

st.set_page_config(page_title="Real-Time Stock Dashboard", page_icon="📈", layout="wide")


def env_symbols(name: str, default: str) -> list[str]:
    return [s.strip().upper() for s in os.getenv(name, default).split(",") if s.strip()][:5]


GROUPS = {"Cổ phiếu": env_symbols("STOCK_SYMBOLS", "AAPL,MSFT,NVDA,TSLA,AMZN"),
          "Crypto": env_symbols("CRYPTO_SYMBOLS", "BTC,ETH,SOL,BNB,XRP")}
MODE = os.getenv("DATA_MODE", "").strip().lower()
MODE_LABELS = {"yahoo_live": "Yahoo Finance trực tiếp", "alpaca_live": "Alpaca IEX trực tiếp",
               "binance_crypto": "Binance trực tiếp", "yahoo_replay": "Phát lại phiên gần nhất từ Yahoo",
               "csv_replay": "Phát lại từ CSV"}
LIVE, CSV = "Redpanda + Flink", "Replay CSV (không cần Docker)"
NO_BAR = {"displayModeBar": False}
WARMUP = 60  # số phút có sẵn khi bắt đầu replay, đủ để MA/RSI có giá trị ngay

# ---------------------------------------------------------------- Sidebar
with st.sidebar:
    st.header("Tùy chọn")
    source = st.radio("Nguồn dữ liệu", [LIVE, CSV])
    if source == LIVE:
        default_group = 1 if MODE == "binance_crypto" else 0
        symbols = GROUPS[st.radio("Nhóm mã", list(GROUPS), index=default_group, horizontal=True)]
        window_size = st.radio("Khung thời gian", list(STEP), index=1, horizontal=True)
        refresh = st.slider("Làm mới mỗi (giây)", 1, 10, 2)
    else:
        symbols, window_size, refresh = GROUPS["Cổ phiếu"], "1m", 1
        st.caption("CSV là nến 1 phút nên khung cố định `1m`.")
        speed = st.slider("Tốc độ (phút thị trường / giây)", 1, 30, 5)
    symbol = st.selectbox("Mã xem chi tiết", symbols)
    limit = st.slider("Số khung hiển thị", 60, 600, 200, step=20)
    st.subheader("Chỉ báo")
    ma_short = st.number_input("MA ngắn", 2, 50, 10)
    ma_long = st.number_input("MA dài", 5, 200, 30)
    rsi_period = st.number_input("Chu kỳ RSI", 2, 50, 14)
    rsi_low, rsi_high = st.slider("Ngưỡng RSI", 0, 100, (30, 70))
    vol_mult = st.slider("Khối lượng đột biến (lần)", 1.5, 10.0, 3.0, 0.5)

if ma_short >= ma_long:
    st.error("MA ngắn phải nhỏ hơn MA dài.")
    st.stop()
STEP_NOW = STEP[window_size]
csv_data = st.cache_data(load_csv)

# ---------------------------------------------------------------- Replay
if source == CSV:
    # Lưu mốc (vị trí, thời điểm); vị trí hiện tại = mốc + thời gian trôi qua * tốc độ
    rp = st.session_state.setdefault("replay", {"pos": WARMUP, "t": time.time(), "playing": True, "speed": speed})

    def replay_position() -> int:
        moved = (time.time() - rp["t"]) * rp["speed"] if rp["playing"] else 0
        return int(min(rp["pos"] + moved, csv_data()["window_start"].nunique()))

    def rebase(**changes):
        rp.update({"pos": replay_position(), "t": time.time(), **changes})

    if rp["speed"] != speed:
        rebase(speed=speed)
    with st.sidebar:
        c1, c2 = st.columns(2)
        c1.button("Tạm dừng" if rp["playing"] else "Chạy tiếp", width="stretch",
                  on_click=lambda: rebase(playing=not rp["playing"]))
        c2.button("Phát lại", width="stretch", on_click=lambda: rebase(pos=WARMUP, playing=True))


def load_data(n: int) -> pd.DataFrame:
    """n khung gần nhất. Trả DataFrame rỗng kèm thông báo thân thiện nếu chưa có dữ liệu."""
    if source == CSV:
        try:
            return replay_slice(csv_data(), replay_position(), n)
        except FileNotFoundError:
            st.error("Chưa có `data/replay_1m.csv`. Chạy `python tools/make_replay_csv.py` trước.")
            return pd.DataFrame()
    try:
        df = load_postgres(symbols, window_size, n)
    except psycopg.OperationalError as exc:
        st.error(f"Chưa kết nối được PostgreSQL: {exc}")
        return pd.DataFrame()
    if df.empty:
        st.info(f"⏳ Đang chờ Flink ghi khung `{window_size}` đầu tiên cho {', '.join(symbols)}. "
                "Kiểm tra job đã được submit tại http://localhost:8081.")
    return df


# ---------------------------------------------------------------- Phần tự cập nhật
@st.fragment(run_every=refresh)
def live_view():
    # Lấy dư để MA dài có giá trị ngay từ khung đầu tiên hiển thị
    full = load_data(limit + int(ma_long))
    if full.empty:
        return
    shown = full[full["window_start"].isin(full["window_start"].drop_duplicates().nlargest(limit))]
    summary = summary_table(shown).set_index("symbol").reindex(symbols).dropna(how="all").reset_index()

    status = f"Khung mới nhất: **{shown['window_start'].max():%d/%m/%Y %H:%M:%S} UTC**"
    if source == LIVE:
        # Khung đóng khi watermark (trễ 3 giây) vượt qua cuối khung
        lag = (pd.Timestamp.now(tz="UTC").tz_localize(None) - shown["window_start"].max() - STEP_NOW).total_seconds()
        status = f"Nguồn: **{MODE_LABELS.get(MODE, MODE or 'không rõ')}** · {status}"
        if MODE != "csv_replay":
            status += f" · trễ {max(lag, 0):,.0f} giây"
            if lag > STEP_NOW.total_seconds() + 60:
                st.warning("Dữ liệu đã ngừng cập nhật. Nếu sàn Mỹ đang đóng cửa (mở 9:30–16:00 giờ New York), "
                           "hãy đổi DATA_MODE sang yahoo_replay. Nếu không, kiểm tra producer và Flink job.")
    if source == CSV:
        status += f" · phút {replay_position()}/{csv_data()['window_start'].nunique()} của file CSV"
    st.caption(status)

    for col, row in zip(st.columns(len(summary)), summary.itertuples()):
        col.metric(row.symbol, f"{row.last_price:,.2f}", f"{row.change_pct:+.2f}%", border=True)
    st.caption(f"Phần trăm thay đổi tính từ khung đầu tiên trong {shown['window_start'].nunique()} khung đang hiển thị.")

    ind = {s: add_indicators(g, int(ma_short), int(ma_long), int(rsi_period)) for s, g in full.groupby("symbol")}
    alerts = pd.concat([find_alerts(d, rsi_low, rsi_high, vol_mult) for d in ind.values()])
    alerts = alerts[alerts["window_start"] >= shown["window_start"].min()]
    alerts = alerts.sort_values("window_start", ascending=False, ignore_index=True)

    tab_price, tab_alerts, tab_market = st.tabs(["Giá và chỉ báo", f"Cảnh báo ({len(alerts)})", "So sánh 5 mã"])
    with tab_price:
        if symbol not in ind:
            st.info(f"Chưa có dữ liệu cho {symbol}.")
        else:
            d = ind[symbol]
            d = d[d["window_start"] >= shown["window_start"].min()]
            st.plotly_chart(charts.price_volume_rsi(d, STEP_NOW, ma_short, ma_long, rsi_low, rsi_high),
                            key="price", width="stretch", config=NO_BAR)
    with tab_alerts:
        st.caption("Cảnh báo kỹ thuật phục vụ học tập, không phải khuyến nghị mua bán.")
        if alerts.empty:
            st.info("Chưa có cảnh báo nào trong khoảng đang hiển thị.")
        else:
            st.dataframe(alerts.head(100), hide_index=True, width="stretch", column_config={
                "window_start": st.column_config.DatetimeColumn("Thời gian (UTC)", format="DD/MM HH:mm:ss"),
                "symbol": "Mã", "alert": "Cảnh báo", "detail": "Chi tiết",
                "price": st.column_config.NumberColumn("Giá", format="%.2f")})
    with tab_market:
        left, right = st.columns([3, 2])
        left.subheader("Biến động giá (khung đầu = 100)")
        left.plotly_chart(charts.indexed_prices(shown, symbols, STEP_NOW), key="indexed", width="stretch", config=NO_BAR)
        right.subheader("Khối lượng theo mã")
        right.plotly_chart(charts.volume_by_symbol(summary), key="volume", width="stretch", config=NO_BAR)
        st.subheader("Bảng tổng hợp")
        st.dataframe(
            summary[["symbol", "last_price", "change_pct", "low", "high", "range", "volume", "volume_share"]],
            hide_index=True, width="stretch", column_config={
                "symbol": "Mã",
                "last_price": st.column_config.NumberColumn("Giá mới nhất", format="%.2f"),
                "change_pct": st.column_config.NumberColumn("Thay đổi", format="%.2f%%"),
                "low": st.column_config.NumberColumn("Thấp nhất", format="%.2f"),
                "high": st.column_config.NumberColumn("Cao nhất", format="%.2f"),
                "range": st.column_config.NumberColumn("Biên độ", format="%.2f"),
                "volume": st.column_config.NumberColumn("Khối lượng", format="localized"),
                "volume_share": st.column_config.NumberColumn("Tỷ trọng", format="%.1f%%")})


# ---------------------------------------------------------------- Chạy theo nút bấm
@st.fragment
def forecast_view():
    c1, c2, c3 = st.columns([1, 1, 2], vertical_alignment="bottom")
    horizon = c1.number_input("Số khung dự báo", 1, 60, 10)
    n = c2.number_input("Số khung huấn luyện", MIN_POINTS, 1000, 300, step=20)
    if c3.button(f"Dự báo {symbol} (khung {window_size})", type="primary"):
        data = load_data(int(n))
        hist = data[data["symbol"] == symbol].reset_index(drop=True) if not data.empty else data
        try:
            with st.spinner("Đang chọn mô hình và backtest..."):
                result = run_forecast(hist["window_start"], hist["avg_price"], int(horizon)) if len(hist) else None
        except ValueError as exc:
            st.warning(str(exc))
            result = None
        if result:
            st.session_state["forecast"] = (symbol, window_size, source, hist, result)

    saved = st.session_state.get("forecast")
    if not saved or saved[:3] != (symbol, window_size, source):
        st.info("Bấm nút để chạy. Mô hình được chọn trên 80% dữ liệu đầu và kiểm tra trên 20% cuối.")
        return
    hist, result = saved[3], saved[4]
    st.subheader(f"{symbol}: ARIMA{result.order}, {len(result.future)} khung tới")
    st.plotly_chart(charts.forecast_chart(hist, result, STEP_NOW), key="forecast_chart", width="stretch", config=NO_BAR)

    st.subheader("Backtest trên 20% dữ liệu cuối")
    left, right = st.columns([3, 2])
    left.plotly_chart(charts.backtest_chart(result.backtest, STEP_NOW), key="backtest", width="stretch", config=NO_BAR)
    with right:
        st.dataframe(result.metrics.style.format("{:.4f}"), width="stretch")
        gain = (1 - result.metrics.loc["ARIMA", "RMSE"] / result.metrics.loc["Naive", "RMSE"]) * 100
        verdict = "bằng" if abs(gain) < 0.05 else f"{'thấp' if gain > 0 else 'cao'} hơn {abs(gain):.1f}% so với"
        st.markdown(f"RMSE của ARIMA **{verdict}** naive (đoán giá khung sau bằng giá hiện tại).")
        with st.expander("Bảng AIC khi chọn mô hình"):
            st.dataframe(result.aic_table.assign(order=result.aic_table["order"].astype(str)), hide_index=True)


@st.fragment(run_every=max(refresh, 5))
def correlation_view():
    data = load_data(limit)
    if data.empty:
        return
    returns = returns_matrix(data, STEP_NOW)
    if len(returns) < 20 or returns.shape[1] < 2:
        st.info(f"Cần ít nhất 20 khung chung của các mã, hiện có {len(returns)}.")
        return
    st.caption(f"Pearson trên lợi suất từng khung, n = {len(returns)} khung {window_size}.")
    if window_size != "1m" and MODE in ("yahoo_replay", "csv_replay"):
        st.warning("Đang phát lại: giá trong mỗi phút là nội suy nên tương quan khung 1s/5s không phản ánh "
                   "thị trường. Dùng khung 1m, hoặc nguồn trực tiếp.")
    cols = [s for s in symbols if s in returns]
    left, right = st.columns(2)
    left.subheader("Ma trận tương quan")
    left.plotly_chart(charts.correlation_heatmap(returns[cols].corr()), key="corr", width="stretch", config=NO_BAR)
    with right:
        st.subheader("Tương quan trượt")
        c1, c2 = st.columns(2)
        a = c1.selectbox("Mã A", cols, index=0)
        b = c2.selectbox("Mã B", [c for c in cols if c != a])
        roll = returns[a].rolling(20).corr(returns[b]).dropna()
        st.plotly_chart(charts.rolling_correlation(roll, 20), key="rolling", width="stretch", config=NO_BAR)


st.title("Real-Time Stock Dashboard")
page = st.segmented_control("Trang", ["Theo dõi", "Dự báo", "Tương quan"], default="Theo dõi",
                            label_visibility="collapsed")
{"Dự báo": forecast_view, "Tương quan": correlation_view}.get(page, live_view)()
