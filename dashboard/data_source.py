"""Hai nguồn dữ liệu, cùng trả về các cột của bảng `stock_windows`."""
import os

import pandas as pd
import psycopg

COLUMNS = ["window_start", "symbol", "tick_count", "avg_price", "min_price", "max_price", "total_volume"]
STEP = {"1s": pd.Timedelta(seconds=1), "5s": pd.Timedelta(seconds=5), "1m": pd.Timedelta(minutes=1)}
CSV_PATH = os.getenv("CSV_PATH", os.path.join(os.path.dirname(__file__), "..", "data", "replay_1m.csv"))

QUERY = """
SELECT w.* FROM unnest(%s::text[]) AS s(symbol)
CROSS JOIN LATERAL (
    SELECT window_start, symbol, tick_count, avg_price, min_price, max_price, total_volume
    FROM stock_windows
    WHERE symbol = s.symbol AND window_size = %s
    ORDER BY window_start DESC
    LIMIT %s
) w
ORDER BY w.window_start, w.symbol
"""


def load_postgres(symbols: list[str], window_size: str, limit: int) -> pd.DataFrame:
    """`limit` khung mới nhất của từng mã do Flink ghi vào PostgreSQL."""
    with psycopg.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=os.getenv("POSTGRES_PORT", "5432"),
        dbname=os.getenv("POSTGRES_DB", "streaming_db"),
        user=os.getenv("POSTGRES_USER", "streaming"),
        password=os.getenv("POSTGRES_PASSWORD", "streaming_pass"),
        connect_timeout=3,
    ) as conn:
        rows = conn.execute(QUERY, (symbols, window_size, limit)).fetchall()
    df = pd.DataFrame(rows, columns=COLUMNS)
    df["window_start"] = pd.to_datetime(df["window_start"])
    return df


def load_csv(path: str = CSV_PATH) -> pd.DataFrame:
    """Đọc nến 1 phút và quy về cùng cột với Flink. avg_price xấp xỉ bằng (H+L+C)/3."""
    raw = pd.read_csv(path)
    df = pd.DataFrame({
        "window_start": pd.to_datetime(raw["timestamp"], utc=True).dt.tz_localize(None),
        "symbol": raw["symbol"],
        "tick_count": 1,
        "avg_price": (raw["high"] + raw["low"] + raw["close"]) / 3,
        "min_price": raw["low"],
        "max_price": raw["high"],
        "total_volume": raw["volume"],
    })
    return df.sort_values(["window_start", "symbol"], ignore_index=True)


def replay_slice(df: pd.DataFrame, position: int, limit: int) -> pd.DataFrame:
    """Dữ liệu 'đã xảy ra' tới phút thứ `position`, giữ `limit` phút gần nhất."""
    minutes = df["window_start"].drop_duplicates().sort_values()
    shown = minutes.iloc[max(0, position - limit):position]
    return df[df["window_start"].isin(shown)]
