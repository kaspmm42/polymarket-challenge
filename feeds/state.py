import threading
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

    # Liquidations: deque of (timestamp, usdc_value)
    long_liquidations: Deque[Tuple[float, float]] = field(default_factory=lambda: deque(maxlen=500))
    short_liquidations: Deque[Tuple[float, float]] = field(default_factory=lambda: deque(maxlen=500))

    # Large trades: deque of (timestamp, usdc_value)
    large_buys: Deque[Tuple[float, float]] = field(default_factory=lambda: deque(maxlen=500))
    large_sells: Deque[Tuple[float, float]] = field(default_factory=lambda: deque(maxlen=500))

    # EMA (updated on each 1m candle close)
    ema_fast: float = 0.0
    ema_slow: float = 0.0
    ema_initialized: bool = False

    # RSI(14) — Wilder's smoothed averages
    rsi_prices: Deque[float] = field(default_factory=lambda: deque(maxlen=30))
    rsi_avg_gain: float = 0.0
    rsi_avg_loss: float = 0.0
    rsi_value: float = 50.0
    rsi_initialized: bool = False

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
