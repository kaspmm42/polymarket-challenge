import asyncio
import json
import time
import aiohttp
import websockets
from feeds.state import MarketState
import config

BINANCE_REST = "https://api.binance.com/api/v3/klines"

def _wilders_rsi_seed(closes: list, period: int) -> tuple[float, float]:
    """Seed Wilder's RSI: simple average over first `period` deltas."""
    deltas = [closes[i] - closes[i - 1] for i in range(1, len(closes))]
    seed = deltas[:period]
    avg_gain = sum(d for d in seed if d > 0) / period
    avg_loss = sum(-d for d in seed if d < 0) / period
    # apply smoothing for remaining deltas
    for d in deltas[period:]:
        avg_gain = (avg_gain * (period - 1) + max(d, 0)) / period
        avg_loss = (avg_loss * (period - 1) + max(-d, 0)) / period
    return avg_gain, avg_loss

def _wilders_rsi_update(avg_gain: float, avg_loss: float, new_close: float,
                        prev_close: float, period: int) -> tuple[float, float, float]:
    """One Wilder's smoothing step. Returns (avg_gain, avg_loss, rsi)."""
    delta = new_close - prev_close
    gain  = max(delta, 0.0)
    loss  = max(-delta, 0.0)
    avg_gain = (avg_gain * (period - 1) + gain) / period
    avg_loss = (avg_loss * (period - 1) + loss) / period
    if avg_gain == 0 and avg_loss == 0:
        return avg_gain, avg_loss, 50.0
    if avg_loss == 0:
        return avg_gain, avg_loss, 100.0
    rs = avg_gain / avg_loss
    return avg_gain, avg_loss, round(100 - (100 / (1 + rs)), 2)

async def _bootstrap_rsi(state: MarketState, session: aiohttp.ClientSession):
    """Fetch last N+1 1m closes and seed Wilder's RSI averages."""
    period = config.RSI_PERIOD
    try:
        async with session.get(
            BINANCE_REST,
            params={"symbol": "BTCUSDT", "interval": "1m", "limit": period + 10},
            timeout=aiohttp.ClientTimeout(total=8),
        ) as resp:
            klines = await resp.json()
        closes = [float(k[4]) for k in klines]
        avg_gain, avg_loss = _wilders_rsi_seed(closes, period)
        rs = avg_gain / avg_loss if avg_loss > 0 else 999
        rsi_val = round(100 - (100 / (1 + rs)), 2) if avg_loss > 0 else (50.0 if avg_gain == 0 else 100.0)

        with state.lock:
            for close in closes:
                state.rsi_prices.append(close)
                if not state.ema_initialized:
                    state.ema_fast = close
                    state.ema_slow = close
                    state.ema_initialized = True
                else:
                    state.ema_fast = _ema(state.ema_fast, close, config.EMA_FAST_PERIOD)
                    state.ema_slow = _ema(state.ema_slow, close, config.EMA_SLOW_PERIOD)
            state.rsi_avg_gain  = avg_gain
            state.rsi_avg_loss  = avg_loss
            state.rsi_value     = rsi_val
            state.rsi_initialized = True
        print(f"[binance] RSI bootstrap: {len(closes)} candles, RSI={rsi_val:.1f} (Wilder's)")
    except Exception as e:
        print(f"[binance] RSI bootstrap failed: {e}")

SPOT_STREAMS = "btcusdt@bookTicker/btcusdt@aggTrade/btcusdt@kline_1m"
SPOT_WS = f"wss://stream.binance.com:9443/stream?streams={SPOT_STREAMS}"
FUTURES_WS = "wss://fstream.binance.com/stream?streams=btcusdt@forceOrder"

def _ema(prev: float, price: float, period: int) -> float:
    k = 2 / (period + 1)
    return price * k + prev * (1 - k)

def _compute_rsi(prices: list, period: int = 14) -> float:
    """Simple-average RSI used only in tests; live code uses Wilder's via state."""
    if len(prices) < period + 1:
        return 50.0
    deltas = [prices[i] - prices[i - 1] for i in range(1, len(prices))]
    gains = sum(d for d in deltas[-period:] if d > 0)
    losses = sum(-d for d in deltas[-period:] if d < 0)
    avg_gain = gains / period
    avg_loss = losses / period
    if avg_gain == 0 and avg_loss == 0:
        return 50.0
    if avg_loss == 0:
        return 100.0
    rs = avg_gain / avg_loss
    return round(100 - (100 / (1 + rs)), 2)

async def _run_spot(state: MarketState):
    while True:
        try:
            async with websockets.connect(SPOT_WS, ping_interval=20) as ws:
                async for raw in ws:
                    msg = json.loads(raw)
                    data = msg.get("data", {})
                    stream = msg.get("stream", "")

                    if "@bookTicker" in stream:
                        with state.lock:
                            state.best_bid = float(data["b"])
                            state.best_ask = float(data["a"])
                            state.bid_qty  = float(data["B"])
                            state.ask_qty  = float(data["A"])

                    elif "@aggTrade" in stream:
                        price = float(data["p"])
                        qty   = float(data["q"])
                        usdc_val = price * qty
                        if usdc_val >= config.LARGE_TRADE_THRESHOLD:
                            now = time.time()
                            side = "SELL" if data["m"] else "BUY"
                            with state.lock:
                                if side == "BUY":
                                    state.large_buys.append((now, usdc_val))
                                else:
                                    state.large_sells.append((now, usdc_val))

                    elif "@kline" in stream:
                        k = data["k"]
                        close = float(k["c"])
                        closed = k["x"]
                        with state.lock:
                            if closed:
                                if not state.ema_initialized:
                                    state.ema_fast = close
                                    state.ema_slow = close
                                    state.ema_initialized = True
                                else:
                                    state.ema_fast = _ema(state.ema_fast, close, config.EMA_FAST_PERIOD)
                                    state.ema_slow = _ema(state.ema_slow, close, config.EMA_SLOW_PERIOD)
                            # Update RSI on every tick using Wilder's smoothing
                            if state.rsi_initialized and len(state.rsi_prices) > 0:
                                prev = state.rsi_prices[-1]
                                ag, al, rsi = _wilders_rsi_update(
                                    state.rsi_avg_gain, state.rsi_avg_loss,
                                    close, prev, config.RSI_PERIOD,
                                )
                                state.rsi_avg_gain = ag
                                state.rsi_avg_loss = al
                                state.rsi_value    = rsi
                            if closed:
                                state.rsi_prices.append(close)

        except Exception as e:
            print(f"[binance spot ws error] {e} — reconnecting in 3s")
            await asyncio.sleep(3)

async def _run_futures_liquidations(state: MarketState):
    while True:
        try:
            async with websockets.connect(FUTURES_WS, ping_interval=20) as ws:
                async for raw in ws:
                    msg = json.loads(raw)
                    data = msg.get("data", {})
                    order = data.get("o", {})
                    if not order:
                        continue
                    side  = order.get("S", "")
                    qty   = float(order.get("q", 0))
                    price = float(order.get("p", 0))
                    usdc_val = qty * price
                    now = time.time()
                    with state.lock:
                        if side == "BUY":
                            state.short_liquidations.append((now, usdc_val))
                        elif side == "SELL":
                            state.long_liquidations.append((now, usdc_val))

        except Exception as e:
            print(f"[binance futures ws error] {e} — reconnecting in 3s")
            await asyncio.sleep(3)

async def run_binance_feeds(state: MarketState):
    async with aiohttp.ClientSession() as session:
        await _bootstrap_rsi(state, session)
    await asyncio.gather(
        _run_spot(state),
        _run_futures_liquidations(state),
    )
