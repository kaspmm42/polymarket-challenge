# Polymarket BTC Up/Down Challenge Bot — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a live Polymarket BTC Up/Down 5min trading bot that grows 40.70 USDC → 10,000 USDC by exploiting microstructure divergences between Binance order flow and Polymarket token pricing.

**Architecture:** Binance WebSocket feeds real-time order flow (book imbalance, liquidations, large trades, EMA momentum) into a shared state object. Every 10 seconds, the edge engine computes a divergence score against Polymarket's UP/DOWN token prices. When edge exceeds 8%, Kelly-sized orders are placed via py-clob-client. One position open at a time; compound winnings.

**Tech Stack:** Python 3.11+, asyncio, websockets, aiohttp, py-clob-client, rich, python-dotenv

---

## File Map

| File | Responsibility |
|------|---------------|
| `main.py` | asyncio entrypoint, wires all tasks |
| `config.py` | all tunable parameters + .env loading |
| `.env` | credentials (never committed) |
| `feeds/state.py` | thread-safe shared market state |
| `feeds/binance.py` | Binance WebSocket → state updates |
| `feeds/polymarket.py` | Polymarket REST polling → state updates |
| `strategy/signals.py` | individual signal calculators (pure functions) |
| `strategy/edge.py` | combines signals → edge score |
| `strategy/sizing.py` | Kelly position sizing |
| `trading/client.py` | py-clob-client wrapper |
| `trading/executor.py` | signal → order → position lifecycle |
| `monitor/display.py` | rich live terminal dashboard |
| `monitor/logger.py` | JSON trade log |
| `tests/test_signals.py` | unit tests for signal calculators |
| `tests/test_edge.py` | unit tests for edge calculation |
| `tests/test_sizing.py` | unit tests for Kelly sizing |
| `requirements.txt` | dependencies |

---

## Task 1: Project Scaffold

**Files:**
- Create: `requirements.txt`
- Create: `.env.example`
- Create: `config.py`
- Create: `feeds/__init__.py`, `strategy/__init__.py`, `trading/__init__.py`, `monitor/__init__.py`, `tests/__init__.py`

- [ ] **Step 1: Create project root and requirements**

```bash
cd /home/crypt/polymarket-challenge
```

Create `requirements.txt`:
```
websockets>=12.0
aiohttp>=3.9
py-clob-client>=0.15
python-dotenv>=1.0
rich>=13.0
```

- [ ] **Step 2: Create `.env.example`**

```
PRIVATE_KEY=0x...
POLY_API_KEY=
POLY_API_SECRET=
POLY_API_PASSPHRASE=
```

- [ ] **Step 3: Create `config.py`**

```python
from dotenv import load_dotenv
import os

load_dotenv()

PRIVATE_KEY     = os.getenv("PRIVATE_KEY", "")
API_KEY         = os.getenv("POLY_API_KEY", "")
API_SECRET      = os.getenv("POLY_API_SECRET", "")
API_PASSPHRASE  = os.getenv("POLY_API_PASSPHRASE", "")

CLOB_API_URL    = "https://clob.polymarket.com"
GAMMA_API_URL   = "https://gamma-api.polymarket.com"

MIN_EDGE                = float(os.getenv("MIN_EDGE", "0.08"))
KELLY_FRACTION_BASE     = float(os.getenv("KELLY_FRACTION_BASE", "0.30"))
KELLY_FRACTION_HIGH     = float(os.getenv("KELLY_FRACTION_HIGH", "0.50"))
KELLY_HIGH_THRESHOLD    = float(os.getenv("KELLY_HIGH_THRESHOLD", "0.20"))
MAX_POSITION_PCT        = float(os.getenv("MAX_POSITION_PCT", "0.40"))
MIN_POSITION_USDC       = float(os.getenv("MIN_POSITION_USDC", "2.0"))

SIGNAL_INTERVAL_SEC     = int(os.getenv("SIGNAL_INTERVAL_SEC", "10"))
LARGE_TRADE_THRESHOLD   = float(os.getenv("LARGE_TRADE_THRESHOLD", "50000"))
LIQUIDATION_WINDOW_SEC  = int(os.getenv("LIQUIDATION_WINDOW_SEC", "60"))
LARGE_TRADE_WINDOW_SEC  = int(os.getenv("LARGE_TRADE_WINDOW_SEC", "30"))
EMA_FAST_PERIOD         = int(os.getenv("EMA_FAST_PERIOD", "3"))
EMA_SLOW_PERIOD         = int(os.getenv("EMA_SLOW_PERIOD", "8"))

TRADING_ENABLED         = os.getenv("TRADING_ENABLED", "0") == "1"
```

- [ ] **Step 4: Create package `__init__.py` files**

```bash
mkdir -p feeds strategy trading monitor tests data
touch feeds/__init__.py strategy/__init__.py trading/__init__.py monitor/__init__.py tests/__init__.py
```

- [ ] **Step 5: Install dependencies**

```bash
pip install -r requirements.txt
```

Expected: all packages install without error.

- [ ] **Step 6: Commit**

```bash
git init
git add requirements.txt .env.example config.py feeds/__init__.py strategy/__init__.py trading/__init__.py monitor/__init__.py tests/__init__.py
git commit -m "feat: project scaffold"
```

---

## Task 2: Shared State

**Files:**
- Create: `feeds/state.py`
- Create: `tests/test_state.py`

- [ ] **Step 1: Write failing test**

```python
# tests/test_state.py
from feeds.state import MarketState

def test_state_defaults():
    s = MarketState()
    assert s.best_bid == 0.0
    assert s.best_ask == 0.0
    assert s.up_token_price == 0.50
    assert len(s.long_liquidations) == 0

def test_state_update_bid_ask():
    s = MarketState()
    with s.lock:
        s.best_bid = 70000.0
        s.best_ask = 70001.0
        s.bid_qty = 5.0
        s.ask_qty = 3.0
    assert s.best_bid == 70000.0
    assert s.bid_qty == 5.0
```

- [ ] **Step 2: Run test to verify it fails**

```bash
python -m pytest tests/test_state.py -v
```

Expected: `ModuleNotFoundError` or `ImportError`

- [ ] **Step 3: Implement `feeds/state.py`**

```python
import threading
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Deque, Tuple

@dataclass
class MarketState:
    # Orderbook
    best_bid: float = 0.0
    best_ask: float = 0.0
    bid_qty: float = 0.0
    ask_qty: float = 0.0

    # Liquidations: deque of (timestamp, usdc_value, side) where side in {"LONG","SHORT"}
    long_liquidations: Deque[Tuple[float, float]] = field(default_factory=lambda: deque(maxlen=500))
    short_liquidations: Deque[Tuple[float, float]] = field(default_factory=lambda: deque(maxlen=500))

    # Large trades: deque of (timestamp, usdc_value, side) where side in {"BUY","SELL"}
    large_buys: Deque[Tuple[float, float]] = field(default_factory=lambda: deque(maxlen=500))
    large_sells: Deque[Tuple[float, float]] = field(default_factory=lambda: deque(maxlen=500))

    # EMA (updated on each 1m candle close)
    ema_fast: float = 0.0
    ema_slow: float = 0.0
    ema_initialized: bool = False

    # Polymarket
    up_token_price: float = 0.50
    down_token_price: float = 0.50
    up_token_id: str = ""
    down_token_id: str = ""
    market_id: str = ""

    # Position tracking
    position_open: bool = False
    position_side: str = ""  # "UP" or "DOWN"
    position_size: float = 0.0

    # Bankroll (updated after each resolution)
    bankroll: float = 0.0

    lock: threading.Lock = field(default_factory=threading.Lock)
```

- [ ] **Step 4: Run test to verify it passes**

```bash
python -m pytest tests/test_state.py -v
```

Expected: `PASSED`

- [ ] **Step 5: Commit**

```bash
git add feeds/state.py tests/test_state.py
git commit -m "feat: shared market state"
```

---

## Task 3: Signal Calculators

**Files:**
- Create: `strategy/signals.py`
- Create: `tests/test_signals.py`

- [ ] **Step 1: Write failing tests**

```python
# tests/test_signals.py
import time
from feeds.state import MarketState
from strategy.signals import orderbook_imbalance, liquidation_pressure, large_trade_momentum, momentum_score

def make_state(**kwargs):
    s = MarketState()
    for k, v in kwargs.items():
        setattr(s, k, v)
    return s

def test_orderbook_imbalance_bullish():
    s = make_state(bid_qty=7.0, ask_qty=3.0)
    result = orderbook_imbalance(s)
    assert abs(result - 0.4) < 0.001  # (7-3)/10 = 0.4

def test_orderbook_imbalance_zero_volume():
    s = make_state(bid_qty=0.0, ask_qty=0.0)
    assert orderbook_imbalance(s) == 0.0

def test_orderbook_imbalance_bearish():
    s = make_state(bid_qty=2.0, ask_qty=8.0)
    result = orderbook_imbalance(s)
    assert abs(result - (-0.6)) < 0.001  # (2-8)/10 = -0.6

def test_liquidation_pressure_bullish():
    # Short liquidations → bears squeezed → bullish
    s = MarketState()
    now = time.time()
    s.short_liquidations.append((now, 100_000.0))
    result = liquidation_pressure(s, window_sec=60)
    assert result > 0.0

def test_liquidation_pressure_bearish():
    # Long liquidations → bulls squeezed → bearish
    s = MarketState()
    now = time.time()
    s.long_liquidations.append((now, 100_000.0))
    result = liquidation_pressure(s, window_sec=60)
    assert result < 0.0

def test_liquidation_pressure_no_data():
    s = MarketState()
    assert liquidation_pressure(s, window_sec=60) == 0.0

def test_large_trade_momentum_bullish():
    s = MarketState()
    now = time.time()
    s.large_buys.append((now, 200_000.0))
    s.large_sells.append((now, 50_000.0))
    result = large_trade_momentum(s, window_sec=30)
    assert result > 0.0

def test_large_trade_momentum_no_data():
    s = MarketState()
    assert large_trade_momentum(s, window_sec=30) == 0.0

def test_momentum_score_bullish():
    s = make_state(ema_fast=70100.0, ema_slow=70000.0, ema_initialized=True)
    result = momentum_score(s)
    assert result > 0.0

def test_momentum_score_not_initialized():
    s = make_state(ema_initialized=False)
    assert momentum_score(s) == 0.0
```

- [ ] **Step 2: Run tests to verify they fail**

```bash
python -m pytest tests/test_signals.py -v
```

Expected: `ImportError`

- [ ] **Step 3: Implement `strategy/signals.py`**

```python
import time
from feeds.state import MarketState

def orderbook_imbalance(state: MarketState) -> float:
    total = state.bid_qty + state.ask_qty
    if total == 0:
        return 0.0
    return (state.bid_qty - state.ask_qty) / total

def liquidation_pressure(state: MarketState, window_sec: int = 60) -> float:
    now = time.time()
    long_liq = sum(v for t, v in state.long_liquidations if now - t < window_sec)
    short_liq = sum(v for t, v in state.short_liquidations if now - t < window_sec)
    total = long_liq + short_liq
    if total == 0:
        return 0.0
    # short liquidations → bears getting squeezed → bullish signal
    return (short_liq - long_liq) / total

def large_trade_momentum(state: MarketState, window_sec: int = 30) -> float:
    now = time.time()
    buy_vol = sum(v for t, v in state.large_buys if now - t < window_sec)
    sell_vol = sum(v for t, v in state.large_sells if now - t < window_sec)
    total = buy_vol + sell_vol
    if total == 0:
        return 0.0
    return (buy_vol - sell_vol) / total

def momentum_score(state: MarketState) -> float:
    if not state.ema_initialized or state.ema_slow == 0:
        return 0.0
    raw = (state.ema_fast - state.ema_slow) / state.ema_slow
    # normalize: clamp to [-1, 1] (typical BTC 3/8 EMA diff is <0.5%)
    return max(-1.0, min(1.0, raw * 200))
```

- [ ] **Step 4: Run tests to verify they pass**

```bash
python -m pytest tests/test_signals.py -v
```

Expected: all `PASSED`

- [ ] **Step 5: Commit**

```bash
git add strategy/signals.py tests/test_signals.py
git commit -m "feat: signal calculators"
```

---

## Task 4: Edge Calculator

**Files:**
- Create: `strategy/edge.py`
- Create: `tests/test_edge.py`

- [ ] **Step 1: Write failing tests**

```python
# tests/test_edge.py
import time
from feeds.state import MarketState
from strategy.edge import compute_edge

def test_edge_zero_when_signals_neutral_and_market_fair():
    s = MarketState()
    s.bid_qty = 5.0
    s.ask_qty = 5.0
    s.up_token_price = 0.50
    s.ema_initialized = False
    result = compute_edge(s)
    assert abs(result) < 0.01

def test_edge_positive_when_bullish_signals_and_market_underprices_up():
    s = MarketState()
    s.bid_qty = 9.0
    s.ask_qty = 1.0     # strong buy imbalance
    s.up_token_price = 0.50  # market still at 50/50
    s.ema_initialized = False
    now = time.time()
    s.short_liquidations.append((now, 500_000.0))  # shorts getting squeezed
    s.large_buys.append((now, 300_000.0))
    result = compute_edge(s)
    assert result > 0.08  # strong bullish edge

def test_edge_negative_when_bearish():
    s = MarketState()
    s.bid_qty = 1.0
    s.ask_qty = 9.0
    s.up_token_price = 0.50
    s.ema_initialized = False
    now = time.time()
    s.long_liquidations.append((now, 500_000.0))
    s.large_sells.append((now, 300_000.0))
    result = compute_edge(s)
    assert result < -0.08

def test_edge_reduced_when_market_already_priced_in():
    s = MarketState()
    s.bid_qty = 9.0
    s.ask_qty = 1.0
    s.up_token_price = 0.70  # market already pricing in bullishness
    s.ema_initialized = False
    now = time.time()
    s.short_liquidations.append((now, 500_000.0))
    result = compute_edge(s)
    # raw_score would be bullish, but polymarket_implied = 0.70-0.50=0.20 reduces edge
    assert result < 0.20  # edge should be lower than raw signal
```

- [ ] **Step 2: Run tests to verify they fail**

```bash
python -m pytest tests/test_edge.py -v
```

Expected: `ImportError`

- [ ] **Step 3: Implement `strategy/edge.py`**

```python
import config
from feeds.state import MarketState
from strategy.signals import (
    orderbook_imbalance,
    liquidation_pressure,
    large_trade_momentum,
    momentum_score,
)

WEIGHTS = {
    'imbalance':   0.35,
    'liquidation': 0.30,
    'large_trade': 0.20,
    'momentum':    0.15,
}

def compute_edge(state: MarketState) -> float:
    imbalance  = orderbook_imbalance(state)
    liquidation = liquidation_pressure(state, window_sec=config.LIQUIDATION_WINDOW_SEC)
    large_trade = large_trade_momentum(state, window_sec=config.LARGE_TRADE_WINDOW_SEC)
    momentum   = momentum_score(state)

    raw_score = (
        WEIGHTS['imbalance']   * imbalance +
        WEIGHTS['liquidation'] * liquidation +
        WEIGHTS['large_trade'] * large_trade +
        WEIGHTS['momentum']    * momentum
    )

    polymarket_implied = state.up_token_price - 0.50
    edge = raw_score - polymarket_implied
    return edge
```

- [ ] **Step 4: Run tests to verify they pass**

```bash
python -m pytest tests/test_edge.py -v
```

Expected: all `PASSED`

- [ ] **Step 5: Commit**

```bash
git add strategy/edge.py tests/test_edge.py
git commit -m "feat: edge calculator"
```

---

## Task 5: Kelly Position Sizing

**Files:**
- Create: `strategy/sizing.py`
- Create: `tests/test_sizing.py`

- [ ] **Step 1: Write failing tests**

```python
# tests/test_sizing.py
import sys, types

# stub config
cfg = types.SimpleNamespace(
    KELLY_FRACTION_BASE=0.30,
    KELLY_FRACTION_HIGH=0.50,
    KELLY_HIGH_THRESHOLD=0.20,
    MAX_POSITION_PCT=0.40,
    MIN_POSITION_USDC=2.0,
)

import importlib, unittest.mock
with unittest.mock.patch.dict('sys.modules', {'config': cfg}):
    from strategy.sizing import kelly_size

def test_kelly_base_fraction():
    size = kelly_size(edge=0.10, bankroll=100.0, cfg=cfg)
    expected = 100.0 * 0.30 * 0.10  # 3.0
    assert abs(size - expected) < 0.01

def test_kelly_high_fraction():
    size = kelly_size(edge=0.25, bankroll=100.0, cfg=cfg)
    expected = 100.0 * 0.50 * 0.25  # 12.5
    assert abs(size - expected) < 0.01

def test_kelly_capped_at_max_position():
    size = kelly_size(edge=1.0, bankroll=100.0, cfg=cfg)
    assert size == 40.0  # capped at 40% of 100

def test_kelly_returns_zero_when_below_min():
    size = kelly_size(edge=0.01, bankroll=10.0, cfg=cfg)
    assert size == 0.0  # 10 * 0.30 * 0.01 = 0.03 < MIN_POSITION_USDC=2.0

def test_kelly_uses_abs_edge():
    size_pos = kelly_size(edge=0.15, bankroll=100.0, cfg=cfg)
    size_neg = kelly_size(edge=-0.15, bankroll=100.0, cfg=cfg)
    assert abs(size_pos - size_neg) < 0.001
```

- [ ] **Step 2: Run tests to verify they fail**

```bash
python -m pytest tests/test_sizing.py -v
```

Expected: `ImportError`

- [ ] **Step 3: Implement `strategy/sizing.py`**

```python
from types import SimpleNamespace
import config as _config

def kelly_size(edge: float, bankroll: float, cfg=None) -> float:
    if cfg is None:
        cfg = _config
    abs_edge = abs(edge)
    fraction = cfg.KELLY_FRACTION_HIGH if abs_edge >= cfg.KELLY_HIGH_THRESHOLD else cfg.KELLY_FRACTION_BASE
    size = bankroll * fraction * abs_edge
    size = min(size, bankroll * cfg.MAX_POSITION_PCT)
    if size < cfg.MIN_POSITION_USDC:
        return 0.0
    return round(size, 2)
```

- [ ] **Step 4: Run tests to verify they pass**

```bash
python -m pytest tests/test_sizing.py -v
```

Expected: all `PASSED`

- [ ] **Step 5: Run full test suite**

```bash
python -m pytest tests/ -v
```

Expected: all tests `PASSED`

- [ ] **Step 6: Commit**

```bash
git add strategy/sizing.py tests/test_sizing.py
git commit -m "feat: kelly position sizing"
```

---

## Task 6: Binance WebSocket Feed

**Files:**
- Create: `feeds/binance.py`

No unit tests for WebSocket (live external service). Manual verification in Task 11.

- [ ] **Step 1: Implement `feeds/binance.py`**

```python
import asyncio
import json
import time
import websockets
from feeds.state import MarketState
import config

SPOT_STREAMS = "btcusdt@bookTicker/btcusdt@aggTrade/btcusdt@kline_1m"
SPOT_WS = f"wss://stream.binance.com:9443/stream?streams={SPOT_STREAMS}"
FUTURES_WS = "wss://fstream.binance.com/stream?streams=btcusdt@forceOrder"

def _ema(prev: float, price: float, period: int) -> float:
    k = 2 / (period + 1)
    return price * k + prev * (1 - k)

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
                    side = order.get("S", "")
                    qty  = float(order.get("q", 0))
                    price = float(order.get("p", 0))
                    usdc_val = qty * price
                    now = time.time()
                    with state.lock:
                        if side == "BUY":
                            # forced buy = short liquidation
                            state.short_liquidations.append((now, usdc_val))
                        elif side == "SELL":
                            # forced sell = long liquidation
                            state.long_liquidations.append((now, usdc_val))

        except Exception as e:
            print(f"[binance futures ws error] {e} — reconnecting in 3s")
            await asyncio.sleep(3)

async def run_binance_feeds(state: MarketState):
    await asyncio.gather(
        _run_spot(state),
        _run_futures_liquidations(state),
    )
```

- [ ] **Step 2: Commit**

```bash
git add feeds/binance.py
git commit -m "feat: binance websocket feed"
```

---

## Task 7: Polymarket Feed + Market Discovery

**Files:**
- Create: `feeds/polymarket.py`

- [ ] **Step 1: Implement `feeds/polymarket.py`**

```python
import asyncio
import aiohttp
import config
from feeds.state import MarketState

GAMMA_MARKETS_URL = f"{config.GAMMA_API_URL}/markets"

async def _find_active_btc_updown_market(session: aiohttp.ClientSession) -> dict | None:
    params = {
        "active": "true",
        "closed": "false",
        "tag_slug": "crypto",
        "limit": 100,
    }
    async with session.get(GAMMA_MARKETS_URL, params=params) as resp:
        markets = await resp.json()

    for m in markets:
        slug = (m.get("slug") or "").lower()
        question = (m.get("question") or "").lower()
        if ("btc" in slug or "bitcoin" in slug or "btc" in question) and \
           ("up" in slug or "up" in question) and \
           ("5" in slug or "5" in question):
            return m
    return None

def _extract_tokens(market: dict) -> tuple[str, str]:
    tokens = market.get("tokens") or market.get("outcomes") or []
    up_id = ""
    down_id = ""
    for t in tokens:
        outcome = (t.get("outcome") or "").upper()
        if "UP" in outcome:
            up_id = t.get("token_id") or t.get("id") or ""
        elif "DOWN" in outcome:
            down_id = t.get("token_id") or t.get("id") or ""
    return up_id, down_id

async def _fetch_token_price(session: aiohttp.ClientSession, token_id: str) -> float:
    try:
        url = f"{config.CLOB_API_URL}/midpoint?token_id={token_id}"
        async with session.get(url) as resp:
            data = await resp.json()
            return float(data.get("mid", 0.50))
    except Exception:
        return 0.50

async def run_polymarket_feed(state: MarketState):
    async with aiohttp.ClientSession() as session:
        # discover market once at startup
        market = None
        while market is None:
            market = await _find_active_btc_updown_market(session)
            if market is None:
                print("[polymarket] no active BTC Up/Down 5min market found, retrying in 10s...")
                await asyncio.sleep(10)

        up_id, down_id = _extract_tokens(market)
        with state.lock:
            state.market_id   = market.get("id") or market.get("condition_id") or ""
            state.up_token_id = up_id
            state.down_token_id = down_id
        print(f"[polymarket] market found: {market.get('question')}")
        print(f"[polymarket] UP token: {up_id[:20]}... DOWN token: {down_id[:20]}...")

        # poll prices
        while True:
            try:
                if up_id and down_id:
                    up_price   = await _fetch_token_price(session, up_id)
                    down_price = await _fetch_token_price(session, down_id)
                    with state.lock:
                        state.up_token_price   = up_price
                        state.down_token_price = down_price

                    # check if market resolved → re-discover
                    if up_price == 0.0 and down_price == 0.0:
                        print("[polymarket] market appears resolved, re-discovering...")
                        market = None
                        while market is None:
                            market = await _find_active_btc_updown_market(session)
                            if market is None:
                                await asyncio.sleep(5)
                        up_id, down_id = _extract_tokens(market)
                        with state.lock:
                            state.market_id   = market.get("id") or market.get("condition_id") or ""
                            state.up_token_id   = up_id
                            state.down_token_id = down_id
                        print(f"[polymarket] new market: {market.get('question')}")

            except Exception as e:
                print(f"[polymarket feed error] {e}")

            await asyncio.sleep(10)
```

- [ ] **Step 2: Commit**

```bash
git add feeds/polymarket.py
git commit -m "feat: polymarket feed + market discovery"
```

---

## Task 8: Polymarket Trading Client

**Files:**
- Create: `trading/client.py`

- [ ] **Step 1: Implement `trading/client.py`**

```python
from py_clob_client.client import ClobClient
from py_clob_client.constants import POLYGON
from py_clob_client.clob_types import ApiCreds, OrderArgs, OrderType
import config

def build_client() -> ClobClient:
    creds = ApiCreds(
        api_key=config.API_KEY,
        api_secret=config.API_SECRET,
        api_passphrase=config.API_PASSPHRASE,
    )
    return ClobClient(
        host=config.CLOB_API_URL,
        key=config.PRIVATE_KEY,
        chain_id=POLYGON,
        creds=creds,
        signature_type=2,
    )

def get_balance(client: ClobClient) -> float:
    try:
        from py_clob_client.clob_types import BalanceAllowanceParams, AssetType
        result = client.get_balance_allowance(
            BalanceAllowanceParams(asset_type=AssetType.COLLATERAL)
        )
        raw = result.get("balance", 0) if isinstance(result, dict) else getattr(result, "balance", 0)
        val = float(raw)
        return val / 1e6 if val > 1e4 else val
    except Exception as e:
        print(f"[client] balance error: {e}")
        return 0.0

def get_best_ask(client: ClobClient, token_id: str) -> float | None:
    try:
        book = client.get_order_book(token_id)
        if book and book.asks:
            return float(book.asks[0].price)
    except Exception:
        pass
    return None

def place_market_order(client: ClobClient, token_id: str, size_usdc: float) -> dict | None:
    try:
        ask = get_best_ask(client, token_id)
        if ask is None:
            print("[client] no ask available")
            return None
        order = client.create_and_post_order(OrderArgs(
            token_id=token_id,
            price=round(ask, 4),
            size=round(size_usdc, 2),
            side="BUY",
            order_type=OrderType.FOK,  # Fill or Kill — no partial fills
        ))
        return order
    except Exception as e:
        print(f"[client] order error: {e}")
        return None
```

- [ ] **Step 2: Commit**

```bash
git add trading/client.py
git commit -m "feat: polymarket trading client"
```

---

## Task 9: Executor (Strategy Loop → Orders)

**Files:**
- Create: `trading/executor.py`

- [ ] **Step 1: Implement `trading/executor.py`**

```python
import asyncio
import time
from feeds.state import MarketState
from strategy.edge import compute_edge
from strategy.sizing import kelly_size
from trading.client import build_client, get_balance, place_market_order
from monitor.logger import log_trade
import config

async def run_executor(state: MarketState):
    client = build_client()

    # fetch initial bankroll
    bankroll = get_balance(client)
    with state.lock:
        state.bankroll = bankroll
    print(f"[executor] starting bankroll: {bankroll:.2f} USDC")

    while True:
        await asyncio.sleep(config.SIGNAL_INTERVAL_SEC)

        with state.lock:
            position_open = state.position_open
            bankroll      = state.bankroll
            up_id         = state.up_token_id
            down_id       = state.down_token_id

        if position_open:
            continue
        if not up_id or not down_id:
            continue
        if bankroll < config.MIN_POSITION_USDC:
            print(f"[executor] bankroll too low: {bankroll:.2f}")
            continue

        edge = compute_edge(state)

        if abs(edge) < config.MIN_EDGE:
            continue

        size = kelly_size(edge, bankroll)
        if size == 0.0:
            continue

        side     = "UP" if edge > 0 else "DOWN"
        token_id = up_id if side == "UP" else down_id

        print(f"[executor] edge={edge:.3f} side={side} size={size:.2f} USDC")

        if not config.TRADING_ENABLED:
            print("[executor] TRADING_DISABLED — skipping order")
            continue

        order = place_market_order(client, token_id, size)
        if order is None:
            print("[executor] order failed")
            continue

        with state.lock:
            state.position_open = True
            state.position_side = side
            state.position_size = size

        log_trade({
            "ts": time.time(),
            "side": side,
            "size": size,
            "edge": edge,
            "bankroll_before": bankroll,
            "order_id": str(order),
        })

        # poll for resolution
        asyncio.create_task(_wait_resolution(client, state))

async def _wait_resolution(client, state: MarketState):
    await asyncio.sleep(15)  # markets resolve every 5min; check every 15s
    while True:
        bankroll = get_balance(client)
        with state.lock:
            prev = state.bankroll
            if bankroll != prev:
                state.bankroll = bankroll
                state.position_open = False
                side = state.position_side
                pnl = bankroll - prev
                print(f"[executor] resolved: side={side} pnl={pnl:+.2f} bankroll={bankroll:.2f}")
                log_trade({
                    "ts": time.time(),
                    "event": "resolution",
                    "side": side,
                    "pnl": pnl,
                    "bankroll_after": bankroll,
                })
                return
        await asyncio.sleep(15)
```

- [ ] **Step 2: Commit**

```bash
git add trading/executor.py
git commit -m "feat: executor — strategy loop and order lifecycle"
```

---

## Task 10: Logger + Display

**Files:**
- Create: `monitor/logger.py`
- Create: `monitor/display.py`

- [ ] **Step 1: Implement `monitor/logger.py`**

```python
import json
import os
import time

LOG_PATH = "data/trades.jsonl"
os.makedirs("data", exist_ok=True)

def log_trade(entry: dict):
    with open(LOG_PATH, "a") as f:
        f.write(json.dumps(entry) + "\n")
```

- [ ] **Step 2: Implement `monitor/display.py`**

```python
import asyncio
from rich.live import Live
from rich.table import Table
from rich.panel import Panel
from rich.columns import Columns
from rich import box
from feeds.state import MarketState

def _build_table(state: MarketState) -> Panel:
    with state.lock:
        bankroll   = state.bankroll
        bid        = state.best_bid
        ask        = state.best_ask
        up_price   = state.up_token_price
        down_price = state.down_token_price
        pos_open   = state.position_open
        pos_side   = state.position_side
        pos_size   = state.position_size
        ema_fast   = state.ema_fast
        ema_slow   = state.ema_slow

    t = Table(box=box.SIMPLE, show_header=False, padding=(0, 1))
    t.add_column("Key",   style="bold cyan",  width=20)
    t.add_column("Value", style="white",       width=20)

    t.add_row("Bankroll",      f"[green]{bankroll:.2f} USDC[/green]")
    t.add_row("BTC Bid/Ask",   f"{bid:.0f} / {ask:.0f}")
    t.add_row("UP token",      f"{up_price:.4f}")
    t.add_row("DOWN token",    f"{down_price:.4f}")
    t.add_row("EMA fast/slow", f"{ema_fast:.0f} / {ema_slow:.0f}")
    t.add_row("Position",      f"[yellow]{pos_side} {pos_size:.2f}[/yellow]" if pos_open else "[dim]none[/dim]")

    return Panel(t, title="[bold]Polymarket Challenge Bot[/bold]", border_style="blue")

async def run_display(state: MarketState):
    with Live(refresh_per_second=1) as live:
        while True:
            live.update(_build_table(state))
            await asyncio.sleep(1)
```

- [ ] **Step 3: Commit**

```bash
git add monitor/logger.py monitor/display.py data/.gitkeep
git commit -m "feat: logger and terminal display"
```

---

## Task 11: Main Entrypoint + Integration Check

**Files:**
- Create: `main.py`

- [ ] **Step 1: Implement `main.py`**

```python
import asyncio
from feeds.state import MarketState
from feeds.binance import run_binance_feeds
from feeds.polymarket import run_polymarket_feed
from trading.executor import run_executor
from monitor.display import run_display

async def main():
    state = MarketState()
    await asyncio.gather(
        run_binance_feeds(state),
        run_polymarket_feed(state),
        run_executor(state),
        run_display(state),
    )

if __name__ == "__main__":
    asyncio.run(main())
```

- [ ] **Step 2: Dry-run smoke test (TRADING_ENABLED=0)**

```bash
TRADING_ENABLED=0 python main.py
```

Expected:
- Binance WebSocket connects, BTC bid/ask appears in display
- Polymarket feed discovers an active BTC Up/Down market and logs its question
- Display updates every second with live prices
- Edge calculations run every 10s (watch stdout for `[executor] edge=...` lines)
- No orders placed (`TRADING_ENABLED — skipping order`)

Let it run for ~2 minutes to confirm all feeds stable.

- [ ] **Step 3: Verify balance fetch**

Set real credentials in `.env`, then:
```bash
python -c "from trading.client import build_client, get_balance; c=build_client(); print(get_balance(c))"
```

Expected: prints current USDC balance (should be ~40.70)

- [ ] **Step 4: Enable live trading**

In `.env`, set:
```
TRADING_ENABLED=1
```

Then start the bot:
```bash
python main.py
```

- [ ] **Step 5: Commit**

```bash
git add main.py
git commit -m "feat: main entrypoint — bot ready for live trading"
```

---

## Self-Review Checklist

- [x] **Spec coverage:** all components mapped (feeds, signals, edge, sizing, executor, display, logger)
- [x] **Kelly compounding:** `bankroll` is refreshed from actual balance after each resolution — compounding is live
- [x] **Market rediscovery:** `run_polymarket_feed` re-discovers when prices go to 0.0
- [x] **No placeholder steps:** all code blocks contain real, complete code
- [x] **Type consistency:** `MarketState` defined in Task 2, imported identically in all subsequent tasks
- [x] **Min-size guard:** `kelly_size` returns 0.0 when below `MIN_POSITION_USDC`, executor skips
- [x] **TRADING_ENABLED gate:** dry-run possible without credentials
- [x] **Fee awareness:** `MIN_EDGE=0.08` (8%) built into config — covers Polymarket fees with margin
