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
    s.ask_qty = 1.0
    s.up_token_price = 0.50
    s.ema_initialized = False
    now = time.time()
    s.short_liquidations.append((now, 500_000.0))
    s.large_buys.append((now, 300_000.0))
    result = compute_edge(s)
    assert result > 0.08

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
    s.up_token_price = 0.70
    s.ema_initialized = False
    now = time.time()
    s.short_liquidations.append((now, 500_000.0))
    result = compute_edge(s)
    # raw_score ≈ 0.58; polymarket at 0.70 reduces edge by 0.20 → ~0.38
    # verify edge is reduced compared to neutral market scenario
    assert result < 0.55
