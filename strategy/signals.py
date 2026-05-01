import time
import config as _cfg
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
    # short liquidations → bears getting squeezed → bullish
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
    # normalize to [-1, 1]: typical BTC 3/8 EMA diff is <0.5%, so *200 scales it
    return max(-1.0, min(1.0, raw * 200))

def rsi_filter_passes(state: MarketState, side: str) -> bool:
    if not state.rsi_initialized:
        return True
    if side == "UP" and state.rsi_value > _cfg.RSI_OVERBOUGHT:
        return False
    if side == "DOWN" and state.rsi_value < _cfg.RSI_OVERSOLD:
        return False
    return True
