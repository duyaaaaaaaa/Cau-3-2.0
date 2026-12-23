import asyncio
import json
import logging
import os
import random
import signal
import sys
import time
from datetime import datetime, timedelta, timezone
from typing import Dict, List, Tuple

import pandas as pd
import websockets
import yfinance as yf
from kafka import KafkaProducer
from kafka.errors import KafkaError, NoBrokersAvailable

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
    stream=sys.stdout,
)
logger = logging.getLogger("market-producer")

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "redpanda:29092")
TOPIC = os.getenv("KAFKA_TOPIC", "stock_ticks")
DATA_MODE = os.getenv("DATA_MODE", "yahoo_replay").strip().lower()

STOCK_SYMBOLS = [
    s.strip().upper()
    for s in os.getenv("STOCK_SYMBOLS", "AAPL,MSFT,NVDA,TSLA,AMZN").split(",")
    if s.strip()
]
CRYPTO_SYMBOLS = [
    s.strip().upper()
    for s in os.getenv("CRYPTO_SYMBOLS", "BTC,ETH,SOL,BNB,XRP").split(",")
    if s.strip()
]

ACTIVE_SYMBOLS = CRYPTO_SYMBOLS if DATA_MODE == "binance_crypto" else STOCK_SYMBOLS

REPLAY_INTERVAL_SECONDS = float(os.getenv("REPLAY_INTERVAL_SECONDS", "1.0"))
LATE_EVENT_PROBABILITY = float(os.getenv("LATE_EVENT_PROBABILITY", "0.0"))
CSV_PATH = os.getenv("CSV_PATH", "/data/replay_1m.csv")
REPLAY_SPEED = float(os.getenv("REPLAY_SPEED", "60"))
RETRY_DELAY_SECONDS = float(os.getenv("RETRY_DELAY_SECONDS", "3.0"))

ALPACA_API_KEY = os.getenv("ALPACA_API_KEY", "").strip()
ALPACA_SECRET_KEY = os.getenv("ALPACA_SECRET_KEY", "").strip()
ALPACA_FEED = os.getenv("ALPACA_FEED", "iex").strip().lower()

BINANCE_ENDPOINTS = [
    "wss://data-stream.binance.vision/stream",
    "wss://stream.binance.com:9443/stream",
]

# Deterministic 1-to-1 partition assignment across 5 Kafka partitions so no partition stays idle
SYMBOL_TO_PARTITION: Dict[str, int] = {sym: idx % 5 for idx, sym in enumerate(ACTIVE_SYMBOLS)}

# Fallback reference prices used only if Yahoo Finance is unreachable or rate-limited
FALLBACK_BASE_PRICES: Dict[str, float] = {
    "AAPL": 228.50,
    "MSFT": 425.00,
    "NVDA": 135.40,
    "TSLA": 252.30,
    "AMZN": 210.80,
}

running = True


def handle_shutdown(signum, _frame):
    global running
    logger.info("Received signal %s, shutting down producer gracefully...", signum)
    running = False


def create_producer(bootstrap_servers: str) -> KafkaProducer:
    """Create KafkaProducer with retry loop until Kafka broker is ready."""
    attempt = 0
    while running:
        attempt += 1
        try:
            producer = KafkaProducer(
                bootstrap_servers=bootstrap_servers.split(","),
                key_serializer=lambda k: k.encode("utf-8") if k is not None else None,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                acks="all",
                retries=5,
                retry_backoff_ms=500,
                linger_ms=50,
                request_timeout_ms=10000,
            )
            logger.info(
                "Connected to Kafka at %s (attempt %d)", bootstrap_servers, attempt
            )
            return producer
        except (NoBrokersAvailable, KafkaError, OSError) as exc:
            logger.warning(
                "Kafka not ready at %s (attempt %d): %s. Retrying in %.1fs...",
                bootstrap_servers,
                attempt,
                exc,
                RETRY_DELAY_SECONDS,
            )
            time.sleep(RETRY_DELAY_SECONDS)
    raise SystemExit(0)


def format_utc_timestamp(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def normalize_iso_utc(ts_str: str) -> str:
    """Normalize Alpaca RFC-3339 timestamps (may include nanoseconds) to YYYY-MM-DDTHH:MM:SSZ."""
    try:
        cleaned = ts_str.replace("Z", "+00:00")
        if "." in cleaned:
            prefix, rest = cleaned.split(".", 1)
            tz_idx = max(rest.find("+"), rest.find("-"))
            if tz_idx != -1:
                frac = rest[:tz_idx][:6]
                tz = rest[tz_idx:]
                cleaned = f"{prefix}.{frac}{tz}"
            else:
                cleaned = f"{prefix}.{rest[:6]}+00:00"
        dt = datetime.fromisoformat(cleaned)
        return format_utc_timestamp(dt)
    except Exception:
        return format_utc_timestamp(datetime.now(timezone.utc))


def send_tick(
    producer: KafkaProducer,
    symbol: str,
    price: float,
    volume: int,
    timestamp_str: str,
    tag: str = "",
) -> KafkaProducer:
    """Send a single tick synchronously (used in low-rate replay/Alpaca modes)."""
    payload = {
        "symbol": symbol,
        "price": round(float(price), 4),
        "volume": max(1, int(volume)),
        "timestamp": timestamp_str,
    }
    partition = SYMBOL_TO_PARTITION.get(symbol)

    while running:
        try:
            future = producer.send(
                TOPIC,
                key=symbol,
                value=payload,
                partition=partition,
            )
            meta = future.get(timeout=10)
            suffix = f" {tag}" if tag else ""
            logger.info(
                "Sent -> topic=%s partition=%d offset=%d key=%s%s payload=%s",
                meta.topic,
                meta.partition,
                meta.offset,
                symbol,
                suffix,
                json.dumps(payload),
            )
            return producer
        except (KafkaError, OSError) as exc:
            logger.warning(
                "Failed to send tick for %s (%s). Reconnecting in %.1fs...",
                symbol,
                exc,
                RETRY_DELAY_SECONDS,
            )
            try:
                producer.close(timeout=2)
            except Exception:
                pass
            time.sleep(RETRY_DELAY_SECONDS)
            producer = create_producer(BOOTSTRAP_SERVERS)
    return producer


def expand_minute_bars_to_ticks(df: pd.DataFrame) -> List[Tuple[float, int]]:
    """Interpolate 1-minute OHLCV bars into 60 realistic 1-second (price, volume) ticks per bar."""
    ticks: List[Tuple[float, int]] = []
    if df is None or df.empty:
        return ticks

    latest_date = df.index.max().date()
    session_df = df[df.index.date == latest_date]
    if session_df.empty:
        session_df = df.tail(390)

    for _, row in session_df.iterrows():
        try:
            o = float(row["Open"])
            h = float(row["High"])
            l = float(row["Low"])
            c = float(row["Close"])
            v = int(row["Volume"]) if pd.notna(row["Volume"]) else 6000
        except Exception:
            continue

        if pd.isna(o) or pd.isna(c):
            continue
        h = max(h, o, c)
        l = min(l, o, c)

        if c >= o:
            waypoints = [(0, o), (18, l), (42, h), (59, c)]
        else:
            waypoints = [(0, o), (18, h), (42, l), (59, c)]

        avg_sec_vol = max(10, v // 60) if v > 0 else random.randint(50, 300)
        spread = max(h - l, o * 0.0005)

        for sec in range(60):
            for idx in range(len(waypoints) - 1):
                x0, y0 = waypoints[idx]
                x1, y1 = waypoints[idx + 1]
                if x0 <= sec <= x1:
                    ratio = (sec - x0) / max(1, x1 - x0)
                    base_price = y0 + (y1 - y0) * ratio
                    jitter = random.uniform(-spread * 0.15, spread * 0.15)
                    price = min(h, max(l, base_price + jitter))
                    vol = max(1, int(avg_sec_vol * random.uniform(0.4, 1.8)))
                    ticks.append((round(price, 2), vol))
                    break

    return ticks


def load_yahoo_replay_data(symbols: List[str]) -> Dict[str, List[Tuple[float, int]]]:
    """Download latest 1m session data from Yahoo Finance and expand into 1-second tick streams."""
    streams: Dict[str, List[Tuple[float, int]]] = {}

    for sym in symbols:
        try:
            logger.info("Fetching latest 1m session data from Yahoo Finance for %s...", sym)
            ticker = yf.Ticker(sym)
            hist = ticker.history(period="5d", interval="1m", auto_adjust=False)
            ticks = expand_minute_bars_to_ticks(hist)
            if ticks:
                streams[sym] = ticks
                logger.info(
                    "Loaded %d interpolated 1s ticks for %s (latest close=%.2f)",
                    len(ticks),
                    sym,
                    ticks[-1][0],
                )
                continue
            logger.warning("Yahoo Finance returned empty 1m history for %s; using synthetic fallback.", sym)
        except Exception as exc:
            logger.warning(
                "Failed to fetch Yahoo Finance data for %s (%s); using synthetic fallback.",
                sym,
                exc,
            )

        price = FALLBACK_BASE_PRICES.get(sym, 100.0)
        fallback_ticks: List[Tuple[float, int]] = []
        for _ in range(3600):
            price = max(1.0, round(price * (1.0 + random.uniform(-0.0015, 0.0015)), 2))
            vol = random.randint(50, 800)
            fallback_ticks.append((price, vol))
        streams[sym] = fallback_ticks

    return streams


def run_yahoo_replay(producer: KafkaProducer) -> None:
    """Replay interpolated Yahoo Finance 1m session ticks every second with live UTC timestamps."""
    logger.info("Running in YAHOO_REPLAY mode for symbols=%s (interval=%.2fs)", STOCK_SYMBOLS, REPLAY_INTERVAL_SECONDS)
    streams = load_yahoo_replay_data(STOCK_SYMBOLS)
    cursors = {sym: 0 for sym in STOCK_SYMBOLS}

    while running:
        loop_start = time.monotonic()
        now_utc = datetime.now(timezone.utc)

        for sym in STOCK_SYMBOLS:
            if not running:
                break
            ticks = streams[sym]
            idx = cursors[sym]
            price, volume = ticks[idx]
            cursors[sym] = (idx + 1) % len(ticks)

            late_seconds = 0
            if LATE_EVENT_PROBABILITY > 0 and random.random() < LATE_EVENT_PROBABILITY:
                late_seconds = random.randint(1, 2)
                ts_str = format_utc_timestamp(now_utc - timedelta(seconds=late_seconds))
                tag = f"[REPLAY LATE -{late_seconds}s]"
            else:
                ts_str = format_utc_timestamp(now_utc)
                tag = "[REPLAY]"

            producer = send_tick(producer, sym, price, volume, ts_str, tag=tag)

        elapsed = time.monotonic() - loop_start
        sleep_time = REPLAY_INTERVAL_SECONDS - elapsed
        if sleep_time > 0 and running:
            time.sleep(sleep_time)


def run_csv_replay(producer: KafkaProducer) -> None:
    """Replay 1m bars from CSV once, keeping the ORIGINAL event time.

    REPLAY_SPEED=60 means one minute of market time per real second. Flink windows are driven by
    event time, so 1s/5s/1m windows stay correct at any speed.
    """
    bars = pd.read_csv(CSV_PATH, parse_dates=["timestamp"])
    bars = bars[bars["symbol"].isin(STOCK_SYMBOLS)]
    bars = bars.rename(columns=str.capitalize).set_index("Timestamp").sort_index()
    minutes = list(bars.groupby(level=0))
    logger.info("Running in CSV_REPLAY mode: %d minutes from %s at %gx", len(minutes), CSV_PATH, REPLAY_SPEED)

    start = time.monotonic()
    for i, (minute, group) in enumerate(minutes):
        ticks = {sym: expand_minute_bars_to_ticks(g) for sym, g in group.groupby("Symbol")}
        for sec in range(60):
            if not running:
                return
            ts_str = format_utc_timestamp(minute + timedelta(seconds=sec))
            for sym, sym_ticks in ticks.items():
                price, volume = sym_ticks[sec]
                producer.send(
                    TOPIC,
                    key=sym,
                    value={"symbol": sym, "price": price, "volume": volume, "timestamp": ts_str},
                    partition=SYMBOL_TO_PARTITION[sym],
                )
            delay = start + (i * 60 + sec + 1) / REPLAY_SPEED - time.monotonic()
            if delay > 0:
                time.sleep(delay)
        logger.info("[CSV_REPLAY] minute %d/%d (%s) sent", i + 1, len(minutes), minute)

    producer.flush()
    logger.info("CSV replay finished. Idling (a second pass would be dropped by Flink as late data).")
    while running:
        time.sleep(1)


async def run_yahoo_live_loop(producer: KafkaProducer) -> None:
    """Stream live quotes from Yahoo Finance WebSocket (no API key, only while the US market trades)."""
    last_day_volume: Dict[str, int] = {}
    last_logged = time.monotonic()
    sent = 0
    logger.info("Running in YAHOO_LIVE mode -> symbols=%s", STOCK_SYMBOLS)

    while running:
        client = yf.AsyncWebSocket(verbose=False)
        try:
            await client.subscribe(STOCK_SYMBOLS)
            logger.info("Connected to Yahoo Finance live stream")
            while running:
                # client.listen() never resubscribes after a dropped connection, so read the socket directly
                try:
                    raw = await asyncio.wait_for(client._ws.recv(), timeout=60)
                except asyncio.TimeoutError:
                    logger.warning(
                        "No Yahoo quote for 60s. The US market is probably closed "
                        "(open 09:30-16:00 New York time); use DATA_MODE=yahoo_replay or csv_replay."
                    )
                    continue
                quote = client._decode_message(json.loads(raw).get("message", ""))
                symbol = quote.get("id")
                if symbol not in SYMBOL_TO_PARTITION or "price" not in quote or "time" not in quote:
                    continue

                # Yahoo sends cumulative day volume; the difference is what traded since the last quote
                day_volume = int(quote.get("day_volume", 0))
                previous = last_day_volume.get(symbol, day_volume)
                last_day_volume[symbol] = max(day_volume, previous)

                event_time = datetime.fromtimestamp(int(quote["time"]) / 1000.0, tz=timezone.utc)
                future = producer.send(
                    TOPIC,
                    key=symbol,
                    value={
                        "symbol": symbol,
                        "price": round(float(quote["price"]), 4),
                        "volume": max(0, day_volume - previous),
                        "timestamp": format_utc_timestamp(event_time),
                    },
                    partition=SYMBOL_TO_PARTITION[symbol],
                )
                future.add_errback(lambda exc: logger.warning("Kafka send error: %s", exc))
                sent += 1
                if time.monotonic() - last_logged >= 5:
                    logger.info("[YAHOO_LIVE] %d quotes sent, latest %s = %.2f", sent, symbol, quote["price"])
                    last_logged = time.monotonic()
        except Exception as exc:
            if not running:
                break
            logger.warning("Yahoo stream interrupted (%s). Reconnecting in %.1fs...", exc, RETRY_DELAY_SECONDS)
            await asyncio.sleep(RETRY_DELAY_SECONDS)
        finally:
            await client.close()


async def run_alpaca_live_loop(producer: KafkaProducer) -> None:
    """Stream real-time stock trade ticks from Alpaca Market Data WebSocket v2."""
    if not ALPACA_API_KEY or not ALPACA_SECRET_KEY:
        logger.error(
            "DATA_MODE=alpaca_live requires ALPACA_API_KEY and ALPACA_SECRET_KEY. "
            "Falling back to yahoo_replay mode."
        )
        run_yahoo_replay(producer)
        return

    ws_url = f"wss://stream.data.alpaca.markets/v2/{ALPACA_FEED}"
    logger.info("Running in ALPACA_LIVE mode -> url=%s symbols=%s", ws_url, STOCK_SYMBOLS)

    while running:
        try:
            async with websockets.connect(
                ws_url,
                ping_interval=20,
                ping_timeout=20,
                close_timeout=5,
            ) as ws:
                welcome = await ws.recv()
                logger.info("Alpaca WS connected: %s", welcome)

                auth_msg = {
                    "action": "auth",
                    "key": ALPACA_API_KEY,
                    "secret": ALPACA_SECRET_KEY,
                }
                await ws.send(json.dumps(auth_msg))
                auth_resp = await ws.recv()
                logger.info("Alpaca WS auth response: %s", auth_resp)

                parsed_auth = json.loads(auth_resp)
                if any(item.get("T") == "error" for item in parsed_auth):
                    logger.error("Alpaca authentication failed: %s", auth_resp)
                    await asyncio.sleep(10)
                    continue

                sub_msg = {
                    "action": "subscribe",
                    "trades": STOCK_SYMBOLS,
                }
                await ws.send(json.dumps(sub_msg))
                sub_resp = await ws.recv()
                logger.info("Alpaca WS subscription response: %s", sub_resp)

                while running:
                    raw = await ws.recv()
                    events = json.loads(raw)
                    for evt in events:
                        if evt.get("T") != "t":
                            continue
                        symbol = evt.get("S")
                        if symbol not in SYMBOL_TO_PARTITION:
                            continue
                        price = float(evt["p"])
                        volume = int(evt.get("s", 1))
                        ts_str = normalize_iso_utc(evt.get("t", ""))
                        producer = send_tick(
                            producer,
                            symbol,
                            price,
                            volume,
                            ts_str,
                            tag="[ALPACA_LIVE]",
                        )
        except Exception as exc:
            if not running:
                break
            logger.warning(
                "Alpaca WebSocket disconnected (%s). Reconnecting in %.1fs...",
                exc,
                RETRY_DELAY_SECONDS,
            )
            await asyncio.sleep(RETRY_DELAY_SECONDS)


async def run_binance_crypto_loop(producer: KafkaProducer) -> None:
    """Stream live 24/7 aggregated trades from Binance Public WebSocket (no API key needed)."""
    pair_to_symbol = {f"{sym}USDT": sym for sym in CRYPTO_SYMBOLS}
    stream_path = "/".join(f"{sym.lower()}usdt@aggTrade" for sym in CRYPTO_SYMBOLS)
    endpoint_idx = 0

    last_logged_at: Dict[str, float] = {}
    ticks_since_log: Dict[str, int] = {sym: 0 for sym in CRYPTO_SYMBOLS}

    def on_send_error(excp):
        logger.warning("Async Kafka send error: %s", excp)

    logger.info(
        "Running in BINANCE_CRYPTO mode (24/7 live) -> symbols=%s (volume = USD notional)",
        CRYPTO_SYMBOLS,
    )

    while running:
        base_url = BINANCE_ENDPOINTS[endpoint_idx % len(BINANCE_ENDPOINTS)]
        ws_url = f"{base_url}?streams={stream_path}"
        try:
            logger.info("Connecting to Binance WebSocket: %s", ws_url)
            async with websockets.connect(
                ws_url,
                ping_interval=20,
                ping_timeout=20,
                close_timeout=5,
            ) as ws:
                logger.info("Connected to Binance live stream for %s!", CRYPTO_SYMBOLS)
                while running:
                    raw = await asyncio.wait_for(ws.recv(), timeout=30)
                    msg = json.loads(raw)
                    data = msg.get("data", msg)
                    if data.get("e") != "aggTrade":
                        continue

                    pair = data.get("s", "").upper()
                    symbol = pair_to_symbol.get(pair)
                    if symbol is None:
                        continue

                    price = round(float(data["p"]), 4)
                    qty = float(data["q"])
                    # Quote volume in USD (notional value) for apples-to-apples BIGINT comparison across coins
                    usd_volume = max(1, round(price * qty))

                    trade_ms = int(data.get("T") or data.get("E") or time.time() * 1000)
                    ts_str = format_utc_timestamp(
                        datetime.fromtimestamp(trade_ms / 1000.0, tz=timezone.utc)
                    )

                    payload = {
                        "symbol": symbol,
                        "price": price,
                        "volume": usd_volume,
                        "timestamp": ts_str,
                    }
                    partition = SYMBOL_TO_PARTITION[symbol]

                    future = producer.send(
                        TOPIC,
                        key=symbol,
                        value=payload,
                        partition=partition,
                    )
                    future.add_errback(on_send_error)

                    ticks_since_log[symbol] += 1
                    now_mono = time.monotonic()
                    if now_mono - last_logged_at.get(symbol, 0.0) >= 1.5:
                        count = ticks_since_log[symbol]
                        ticks_since_log[symbol] = 0
                        last_logged_at[symbol] = now_mono
                        logger.info(
                            "[BINANCE_LIVE] %s -> partition=%d (+%d ticks) price=%.4f vol_usd=%d ts=%s",
                            symbol,
                            partition,
                            count,
                            price,
                            usd_volume,
                            ts_str,
                        )
        except Exception as exc:
            if not running:
                break
            endpoint_idx += 1
            logger.warning(
                "Binance WebSocket interrupted (%s). Switching endpoint & retrying in %.1fs...",
                exc,
                RETRY_DELAY_SECONDS,
            )
            await asyncio.sleep(RETRY_DELAY_SECONDS)


def main():
    signal.signal(signal.SIGINT, handle_shutdown)
    signal.signal(signal.SIGTERM, handle_shutdown)

    logger.info(
        "Starting Market Producer -> mode=%s, bootstrap=%s, topic=%s, symbols=%s",
        DATA_MODE,
        BOOTSTRAP_SERVERS,
        TOPIC,
        ACTIVE_SYMBOLS,
    )

    producer = create_producer(BOOTSTRAP_SERVERS)

    try:
        if DATA_MODE == "binance_crypto":
            asyncio.run(run_binance_crypto_loop(producer))
        elif DATA_MODE == "alpaca_live":
            asyncio.run(run_alpaca_live_loop(producer))
        elif DATA_MODE == "yahoo_live":
            asyncio.run(run_yahoo_live_loop(producer))
        elif DATA_MODE == "csv_replay":
            run_csv_replay(producer)
        else:
            run_yahoo_replay(producer)
    finally:
        logger.info("Flushing and closing Kafka producer...")
        try:
            producer.flush(timeout=5)
            producer.close(timeout=5)
        except Exception as exc:
            logger.error("Error while closing producer: %s", exc)
        logger.info("Market producer stopped cleanly.")


if __name__ == "__main__":
    main()
