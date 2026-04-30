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
    assert abs(result - 0.4) < 0.001

def test_orderbook_imbalance_zero_volume():
    s = make_state(bid_qty=0.0, ask_qty=0.0)
    assert orderbook_imbalance(s) == 0.0

def test_orderbook_imbalance_bearish():
    s = make_state(bid_qty=2.0, ask_qty=8.0)
    result = orderbook_imbalance(s)
    assert abs(result - (-0.6)) < 0.001

def test_liquidation_pressure_bullish():
    s = MarketState()
    now = time.time()
    s.short_liquidations.append((now, 100_000.0))
    result = liquidation_pressure(s, window_sec=60)
    assert result > 0.0

def test_liquidation_pressure_bearish():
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
