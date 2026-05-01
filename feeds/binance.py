import asyncio
import json
import time
import aiohttp
import websockets
from feeds.state import MarketState
import config

BINANCE_REST = "https://api.binance.com/api/v3/klines"

async def _bootstrap_rsi(state: MarketState, session: aiohttp.ClientSession):
    """Fetch last 20 1m closes from REST API and pre-populate RSI on startup."""
    try:
        async with session.get(
            BINANCE_REST,
            params={"symbol": "BTCUSDT", "interval": "1m", "limit": 20},
            timeout=aiohttp.ClientTimeout(total=8),
        ) as resp:
            klines = await resp.json()
        closes = [float(k[4]) for k in klines]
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
            state.rsi_value = _compute_rsi(list(state.rsi_prices))
            if len(state.rsi_prices) >= config.RSI_PERIOD + 1:
                state.rsi_initialized = True
        print(f"[binance] RSI bootstrap: {len(closes)} candles, RSI={state.rsi_value:.1f} init={state.rsi_initialized}")
    except Exception as e:
        print(f"[binance] RSI bootstrap failed: {e}")

SPOT_STREAMS = "btcusdt@bookTicker/btcusdt@aggTrade/btcusdt@kline_1m"
SPOT_WS = f"wss://stream.binance.com:9443/stream?streams={SPOT_STREAMS}"
FUTURES_WS = "wss://fstream.binance.com/stream?streams=btcusdt@forceOrder"

def _ema(prev: float, price: float, period: int) -> float:
    k = 2 / (period + 1)
    return price * k + prev * (1 - k)

def _compute_rsi(prices: list, period: int = 14) -> float:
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
                        if k["x"]:  # candle closed
                            close = float(k["c"])
                            with state.lock:
                                if not state.ema_initialized:
                                    state.ema_fast = close
                                    state.ema_slow = close
                                    state.ema_initialized = True
                                else:
                                    state.ema_fast = _ema(state.ema_fast, close, config.EMA_FAST_PERIOD)
                                    state.ema_slow = _ema(state.ema_slow, close, config.EMA_SLOW_PERIOD)
                                state.rsi_prices.append(close)
                                state.rsi_value = _compute_rsi(list(state.rsi_prices))
                                if len(state.rsi_prices) >= config.RSI_PERIOD + 1:
                                    state.rsi_initialized = True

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
