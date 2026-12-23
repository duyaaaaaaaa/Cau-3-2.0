"""Chỉ báo kỹ thuật, cảnh báo và tương quan. Không phụ thuộc Streamlit nên test được riêng."""
import numpy as np
import pandas as pd


def sma(price: pd.Series, window: int) -> pd.Series:
    """Trung bình động đơn giản. NaN cho tới khi đủ `window` điểm."""
    return price.rolling(window, min_periods=window).mean()


def rsi(price: pd.Series, period: int = 14) -> pd.Series:
    """RSI theo Wilder: giá trị đầu là trung bình đơn giản, sau đó làm mượt hệ số 1/period."""
    out = pd.Series(np.nan, index=price.index, dtype=float)
    delta = price.diff().to_numpy()[1:]
    if len(delta) < period:
        return out
    gain, loss = np.clip(delta, 0, None), np.clip(-delta, 0, None)
    avg_gain, avg_loss = gain[:period].mean(), loss[:period].mean()
    for i in range(period, len(delta) + 1):
        if i > period:
            avg_gain = (avg_gain * (period - 1) + gain[i - 1]) / period
            avg_loss = (avg_loss * (period - 1) + loss[i - 1]) / period
        total = avg_gain + avg_loss
        out.iloc[i] = 50.0 if total == 0 else 100 * avg_gain / total
    return out


def add_indicators(df: pd.DataFrame, ma_short: int, ma_long: int, rsi_period: int) -> pd.DataFrame:
    """df: dữ liệu MỘT mã, đã sắp theo window_start."""
    df = df.copy()
    df["ma_short"] = sma(df["avg_price"], ma_short)
    df["ma_long"] = sma(df["avg_price"], ma_long)
    df["rsi"] = rsi(df["avg_price"], rsi_period)
    # Trung bình 20 khung TRƯỚC ĐÓ (shift 1) để khung đột biến không tự kéo mức nền lên
    df["vol_base"] = df["total_volume"].shift(1).rolling(20, min_periods=20).mean()
    return df


def find_alerts(df: pd.DataFrame, rsi_low: float, rsi_high: float, vol_mult: float) -> pd.DataFrame:
    """Chỉ báo tại thời điểm CẮT NGƯỠNG, không lặp lại ở mọi khung còn nằm ngoài ngưỡng."""
    diff = df["ma_short"] - df["ma_long"]
    prev_diff, prev_rsi = diff.shift(1), df["rsi"].shift(1)
    rules = [
        ((prev_diff <= 0) & (diff > 0), "MA cắt lên",
         lambda r: f"MA ngắn {r.ma_short:,.2f} vượt MA dài {r.ma_long:,.2f}"),
        ((prev_diff >= 0) & (diff < 0), "MA cắt xuống",
         lambda r: f"MA ngắn {r.ma_short:,.2f} xuống dưới MA dài {r.ma_long:,.2f}"),
        ((prev_rsi < rsi_high) & (df["rsi"] >= rsi_high), "RSI quá mua",
         lambda r: f"RSI = {r.rsi:.1f} (ngưỡng {rsi_high})"),
        ((prev_rsi > rsi_low) & (df["rsi"] <= rsi_low), "RSI quá bán",
         lambda r: f"RSI = {r.rsi:.1f} (ngưỡng {rsi_low})"),
        ((df["vol_base"] > 0) & (df["total_volume"] >= vol_mult * df["vol_base"]), "Khối lượng đột biến",
         lambda r: f"Gấp {r.total_volume / r.vol_base:.1f} lần trung bình 20 khung trước"),
    ]
    rows = [
        {"window_start": r.window_start, "symbol": r.symbol, "alert": name,
         "price": r.avg_price, "detail": describe(r)}
        for mask, name, describe in rules
        for r in df[mask].itertuples()
    ]
    cols = ["window_start", "symbol", "alert", "price", "detail"]
    return pd.DataFrame(rows, columns=cols).sort_values("window_start", ascending=False, ignore_index=True)


def returns_matrix(df: pd.DataFrame, step: pd.Timedelta) -> pd.DataFrame:
    """Lợi suất (%) từng mã, căn theo window_start. Bỏ khung thiếu mã và bước nhảy qua đêm."""
    prices = df.pivot(index="window_start", columns="symbol", values="avg_price").dropna()
    contiguous = prices.index.to_series().diff() == step
    return (prices.pct_change() * 100)[contiguous]


def summary_table(df: pd.DataFrame) -> pd.DataFrame:
    """Bảng tổng hợp theo mã trên khoảng dữ liệu đang hiển thị."""
    g = df.sort_values("window_start").groupby("symbol")
    out = pd.DataFrame({
        "last_price": g["avg_price"].last(),
        "change_pct": (g["avg_price"].last() / g["avg_price"].first() - 1) * 100,
        "low": g["min_price"].min(),
        "high": g["max_price"].max(),
        "volume": g["total_volume"].sum(),
        "last_window": g["window_start"].last(),
    })
    out["range"] = out["high"] - out["low"]
    out["volume_share"] = out["volume"] / out["volume"].sum() * 100
    return out.reset_index()
