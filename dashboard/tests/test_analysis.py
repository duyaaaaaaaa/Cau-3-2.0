import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from data_source import load_csv, replay_slice
from forecast import run_forecast
from indicators import add_indicators, find_alerts, returns_matrix, rsi, sma

MIN = pd.Timedelta(minutes=1)


def frame(prices, volumes=None, symbol="AAPL"):
    n = len(prices)
    return pd.DataFrame({
        "window_start": pd.date_range("2026-12-18 14:30", periods=n, freq="1min"), "symbol": symbol,
        "avg_price": np.asarray(prices, float), "min_price": prices, "max_price": prices,
        "total_volume": volumes if volumes is not None else [100] * n})


def test_sma():
    assert sma(pd.Series([1.0, 2, 3, 4]), 3).tolist()[2:] == [2, 3]
    assert sma(pd.Series([1.0, 2, 3, 4]), 3).isna().sum() == 2


def test_rsi_hand_computed():
    # delta = +2, -1, +3 ; period 2
    out = rsi(pd.Series([10.0, 12, 11, 14]), 2)
    assert out.isna().sum() == 2
    assert out[2] == pytest.approx(100 * 1 / 1.5)        # gain 1.0, loss 0.5
    assert out[3] == pytest.approx(100 * 2 / 2.25)       # gain (1+3)/2, loss (0.5+0)/2


def test_rsi_extremes():
    assert rsi(pd.Series(np.arange(30.0)), 14).iloc[-1] == 100
    assert rsi(pd.Series(np.arange(30.0)[::-1]), 14).iloc[-1] == 0
    assert rsi(pd.Series([5.0] * 30), 14).iloc[-1] == 50


def test_alerts_fire_once_per_crossing():
    prices = [100.0] * 25 + list(np.linspace(101, 120, 20))
    volumes = [100] * 44 + [1000]
    out = find_alerts(add_indicators(frame(prices, volumes), 3, 10, 5), 30, 70, 3)
    assert out["alert"].value_counts().to_dict() == {"MA cắt lên": 1, "RSI quá mua": 1, "Khối lượng đột biến": 1}


def test_returns_skip_overnight_gap_and_correlate():
    a = frame([100, 101, 100, 102, 101, 103])
    b = frame([50, 50.5, 50, 51, 50.5, 51.5], symbol="MSFT")
    df = pd.concat([a, b])
    df.loc[df["window_start"] >= a["window_start"][3], "window_start"] += pd.Timedelta(hours=17)
    r = returns_matrix(df, MIN)
    assert len(r) == 4  # 5 bước nhảy, bỏ bước qua đêm
    assert r.corr().loc["AAPL", "MSFT"] == pytest.approx(1)


def test_forecast_beats_naive_on_predictable_series_only():
    rng = np.random.default_rng(0)
    noise = rng.normal(0, 1, 301)
    steps = np.zeros(300)
    for i in range(1, 300):
        steps[i] = 0.7 * steps[i - 1] + noise[i]
    s = pd.Series(500 + steps.cumsum())
    t = pd.Series(pd.date_range("2026-01-01", periods=300, freq="1min"))
    res = run_forecast(t, s, 5)
    assert res.metrics.loc["ARIMA", "RMSE"] < 0.9 * res.metrics.loc["Naive", "RMSE"]
    assert len(res.future) == 5 and (res.future["lower"] < res.future["upper"]).all()
    with pytest.raises(ValueError):
        run_forecast(t[:30], s[:30], 5)


def test_replay_never_shows_the_future():
    df = load_csv()
    minutes = sorted(df["window_start"].unique())
    part = replay_slice(df, 100, 40)
    assert part["window_start"].max() == minutes[99]
    assert part["window_start"].nunique() == 40
