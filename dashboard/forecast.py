"""Dự báo giá bằng ARIMA, luôn so với mốc naive (giá khung sau = giá khung hiện tại)."""
import warnings
from dataclasses import dataclass

import numpy as np
import pandas as pd
from statsmodels.tsa.arima.model import ARIMA

MIN_POINTS = 60
ORDERS = [(p, 1, q) for p in range(3) for q in range(3)]


@dataclass
class ForecastResult:
    order: tuple
    aic_table: pd.DataFrame
    future: pd.DataFrame    # step, mean, lower, upper (khoảng tin cậy 95%)
    backtest: pd.DataFrame  # window_start, actual, arima, naive
    metrics: pd.DataFrame   # MAE, RMSE, MAPE của ARIMA và naive


def _fit(values: np.ndarray, order: tuple):
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return ARIMA(values, order=order).fit()


def _metrics(actual: np.ndarray, pred: np.ndarray) -> dict:
    err = actual - pred
    return {"MAE": np.abs(err).mean(), "RMSE": np.sqrt((err ** 2).mean()),
            "MAPE (%)": np.abs(err / actual).mean() * 100}


def run_forecast(times: pd.Series, price: pd.Series, horizon: int, test_ratio: float = 0.2) -> ForecastResult:
    values = price.to_numpy(dtype=float)
    if len(values) < MIN_POINTS:
        raise ValueError(f"Cần ít nhất {MIN_POINTS} khung, hiện có {len(values)}.")

    n_test = max(10, int(len(values) * test_ratio))
    train, test = values[:-n_test], values[-n_test:]

    # 1. Chọn (p,1,q) theo AIC, CHỈ trên tập train để không rò rỉ dữ liệu test
    scores = []
    for order in ORDERS:
        try:
            scores.append({"order": order, "AIC": _fit(train, order).aic})
        except (ValueError, np.linalg.LinAlgError):
            continue
    if not scores:
        raise ValueError("Không khớp được ARIMA nào (giá có thể không đổi trong cả đoạn).")
    aic = pd.DataFrame(scores).sort_values("AIC", ignore_index=True)
    order = aic.loc[0, "order"]

    # 2. Backtest walk-forward: dự báo 1 bước, rồi mới cho mô hình thấy giá thật của bước đó
    fitted, preds = _fit(train, order), []
    for actual in test:
        preds.append(fitted.forecast(1)[0])
        fitted = fitted.append([actual], refit=False)
    preds, naive = np.array(preds), values[-n_test - 1:-1]
    backtest = pd.DataFrame({"window_start": times.to_numpy()[-n_test:], "actual": test,
                             "arima": preds, "naive": naive})
    metrics = pd.DataFrame({"ARIMA": _metrics(test, preds), "Naive": _metrics(test, naive)}).T

    # 3. Khớp lại trên toàn bộ dữ liệu rồi dự báo tương lai
    pred = _fit(values, order).get_forecast(horizon)
    ci = pred.conf_int(alpha=0.05)
    future = pd.DataFrame({"step": range(1, horizon + 1), "mean": pred.predicted_mean,
                           "lower": ci[:, 0], "upper": ci[:, 1]})
    return ForecastResult(order, aic, future, backtest, metrics)
