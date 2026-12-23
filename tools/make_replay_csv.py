"""Tải nến 1 phút của 5 mã từ Yahoo Finance và lưu thành data/replay_1m.csv.

Chạy: python tools/make_replay_csv.py            (2 phiên gần nhất)
      python tools/make_replay_csv.py --sessions 5
"""
import argparse
from pathlib import Path

import pandas as pd
import yfinance as yf

DEFAULT_SYMBOLS = "AAPL,MSFT,NVDA,TSLA,AMZN"
OUT = Path(__file__).resolve().parent.parent / "data" / "replay_1m.csv"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--symbols", default=DEFAULT_SYMBOLS)
    ap.add_argument("--sessions", type=int, default=2, help="số phiên giao dịch gần nhất (tối đa ~5)")
    ap.add_argument("--out", type=Path, default=OUT)
    args = ap.parse_args()

    frames = []
    for sym in args.symbols.split(","):
        h = yf.Ticker(sym).history(period="5d", interval="1m", auto_adjust=False)
        if h.empty:
            raise SystemExit(f"Yahoo không trả dữ liệu cho {sym}, thử lại sau.")
        h = h.tz_convert("UTC").reset_index().rename(columns=str.lower)
        h = h.rename(columns={"datetime": "timestamp"})
        h["symbol"] = sym
        frames.append(h[["timestamp", "symbol", "open", "high", "low", "close", "volume"]])

    df = pd.concat(frames)
    days = sorted(df["timestamp"].dt.date.unique())[-args.sessions:]
    df = df[df["timestamp"].dt.date.isin(days)].sort_values(["timestamp", "symbol"])
    df["timestamp"] = df["timestamp"].dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    args.out.parent.mkdir(parents=True, exist_ok=True)
    df.round(4).to_csv(args.out, index=False)
    print(f"Đã lưu {len(df)} nến, phiên {', '.join(map(str, days))} -> {args.out}")


if __name__ == "__main__":
    main()
