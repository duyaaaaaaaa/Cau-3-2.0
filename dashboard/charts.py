"""Các biểu đồ Plotly. Mỗi mã giữ một màu cố định, mỗi biểu đồ chỉ có một trục y."""
import pandas as pd
import plotly.graph_objects as go
from plotly.subplots import make_subplots

SERIES = ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac"]
BLUE, ORANGE, AQUA = SERIES[:3]
INK, MUTED, GRID = "#191919", "#666666", "#ececec"
DIVERGING = [[0, "#dc3c3d"], [0.5, "#efefef"], [1, "#257de0"]]


def _style(fig: go.Figure, height: int, **layout) -> go.Figure:
    fig.update_layout(
        height=height, margin=dict(l=10, r=10, t=36, b=10), template="plotly_white",
        font=dict(color=INK, size=13), hovermode="x unified", uirevision="keep",
        legend=dict(orientation="h", traceorder="normal", y=1.02, yanchor="bottom", x=0), **layout)
    fig.update_traces(mode="lines", selector=dict(type="scatter"))
    fig.update_xaxes(gridcolor=GRID, tickfont_color=MUTED)
    fig.update_yaxes(gridcolor=GRID, tickfont_color=MUTED, zeroline=False)
    return fig


def _hide_gaps(fig: go.Figure, times: pd.Series, step: pd.Timedelta) -> None:
    """Ẩn khoảng nghỉ dài (qua đêm, cuối tuần) để không có đoạn trống giữa hai phiên."""
    t = times.drop_duplicates().sort_values()
    prev = t.shift(1)
    breaks = [dict(bounds=[p + step, c]) for p, c in zip(prev, t) if pd.notna(p) and c - p > 30 * step]
    if breaks:
        fig.update_xaxes(rangebreaks=breaks)


def price_volume_rsi(df, step, ma_short, ma_long, rsi_low, rsi_high) -> go.Figure:
    fig = make_subplots(rows=3, cols=1, shared_xaxes=True, vertical_spacing=0.05,
                        row_heights=[0.56, 0.2, 0.24])
    x = df["window_start"]
    fig.add_scatter(x=x, y=df["max_price"], line=dict(width=0), showlegend=False, hoverinfo="skip", row=1, col=1)
    fig.add_scatter(x=x, y=df["min_price"], line=dict(width=0), fill="tonexty", name="Biên độ min–max",
                    fillcolor="rgba(37,125,224,0.15)", hoverinfo="skip", row=1, col=1)
    for col, name, color in [("avg_price", "Giá trung bình khung", BLUE),
                             ("ma_short", f"MA{ma_short}", ORANGE), ("ma_long", f"MA{ma_long}", AQUA)]:
        fig.add_scatter(x=x, y=df[col], name=name, line=dict(color=color, width=2),
                        hovertemplate="%{y:,.2f}", row=1, col=1)
    fig.add_bar(x=x, y=df["total_volume"], name="Khối lượng", marker_color="#84b9f3", showlegend=False,
                hovertemplate="%{y:,.0f}", row=2, col=1)
    fig.add_scatter(x=x, y=df["rsi"], name="RSI", line=dict(color=BLUE, width=2), showlegend=False,
                    hovertemplate="%{y:.1f}", row=3, col=1)
    for level, label, pos in [(rsi_high, "Quá mua", "top left"), (rsi_low, "Quá bán", "bottom left")]:
        fig.add_hline(y=level, line=dict(color=MUTED, width=1, dash="dash"), row=3, col=1,
                      annotation_text=f"{label} {level}", annotation_font_color=MUTED,
                      annotation_position=pos)
    _style(fig, 640)
    fig.update_yaxes(title_text="Giá (USD)", row=1, col=1)
    fig.update_yaxes(title_text="Khối lượng", row=2, col=1)
    fig.update_yaxes(title_text="RSI", range=[0, 100], row=3, col=1)
    fig.update_xaxes(title_text="Thời gian (UTC)", row=3, col=1)
    _hide_gaps(fig, x, step)
    return fig


def indexed_prices(df, symbols, step) -> go.Figure:
    """Đưa 5 mã về cùng mốc 100 để so sánh được trên một trục."""
    fig = go.Figure()
    for sym, color in zip(symbols, SERIES):
        d = df[df["symbol"] == sym]
        if d.empty:
            continue
        fig.add_scatter(x=d["window_start"], y=d["avg_price"] / d["avg_price"].iloc[0] * 100, name=sym,
                        line=dict(color=color, width=2), hovertemplate="%{y:.2f}")
    _style(fig, 340)
    fig.update_yaxes(title_text="Khung đầu = 100")
    _hide_gaps(fig, df["window_start"], step)
    return fig


def volume_by_symbol(summary) -> go.Figure:
    s = summary.sort_values("volume")
    fig = go.Figure(go.Bar(
        x=s["volume"], y=s["symbol"], orientation="h", marker_color=BLUE, width=0.55, cliponaxis=False,
        text=[f"{v:,.0f} ({p:.0f}%)" for v, p in zip(s["volume"], s["volume_share"])], textposition="outside",
        hovertemplate="%{y}: %{x:,.0f}<extra></extra>"))
    _style(fig, 340)
    fig.update_layout(hovermode="closest")
    fig.update_xaxes(range=[0, s["volume"].max() * 1.45], showticklabels=False, showgrid=False)
    return fig


def correlation_heatmap(corr) -> go.Figure:
    fig = go.Figure(go.Heatmap(
        z=corr.values, x=corr.columns, y=corr.index, zmin=-1, zmax=1, colorscale=DIVERGING,
        texttemplate="%{z:.2f}", xgap=2, ygap=2, hovertemplate="%{y} – %{x}: %{z:.3f}<extra></extra>",
        colorbar=dict(title="r")))
    _style(fig, 420)
    fig.update_layout(hovermode="closest")
    fig.update_yaxes(autorange="reversed")
    return fig


def rolling_correlation(series, window) -> go.Figure:
    fig = go.Figure(go.Scatter(x=series.index, y=series, line=dict(color=BLUE, width=2),
                               hovertemplate="%{y:.2f}<extra></extra>"))
    _style(fig, 420)
    fig.update_yaxes(range=[-1.05, 1.05], title_text=f"r trên {window} khung gần nhất")
    if len(series) > 1:
        _hide_gaps(fig, series.index.to_series(), series.index.to_series().diff().min())
    return fig


def forecast_chart(history, result, step) -> go.Figure:
    """Lịch sử và dự báo nối tiếp theo thời gian thật."""
    h = history.tail(80)
    last_t, last_p = h["window_start"].iloc[-1], h["avg_price"].iloc[-1]
    f = result.future
    fx = [last_t] + [last_t + step * int(k) for k in f["step"]]
    fig = go.Figure()
    fig.add_scatter(x=fx, y=[last_p, *f["upper"]], line=dict(width=0), showlegend=False, hoverinfo="skip")
    fig.add_scatter(x=fx, y=[last_p, *f["lower"]], line=dict(width=0), fill="tonexty",
                    fillcolor="rgba(244,114,48,0.18)", name="Khoảng tin cậy 95%", hoverinfo="skip")
    fig.add_scatter(x=h["window_start"], y=h["avg_price"], name="Giá thực tế",
                    line=dict(color=BLUE, width=2), hovertemplate="%{y:,.2f}")
    fig.add_scatter(x=fx, y=[last_p, *f["mean"]], name="ARIMA dự báo",
                    line=dict(color=ORANGE, width=2), hovertemplate="%{y:,.2f}")
    _style(fig, 400)
    fig.update_yaxes(title_text="Giá (USD)")
    _hide_gaps(fig, h["window_start"], step)
    return fig


def backtest_chart(bt, step) -> go.Figure:
    fig = go.Figure()
    for col, name, color in [("actual", "Thực tế", BLUE), ("arima", "ARIMA dự báo 1 bước", ORANGE)]:
        fig.add_scatter(x=bt["window_start"], y=bt[col], name=name, line=dict(color=color, width=2),
                        hovertemplate="%{y:,.2f}")
    _style(fig, 340)
    fig.update_yaxes(title_text="Giá (USD)")
    _hide_gaps(fig, bt["window_start"], step)
    return fig
