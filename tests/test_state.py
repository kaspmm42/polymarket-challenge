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

def test_state_has_rsi_fields():
    s = MarketState()
    assert s.rsi_value == 50.0
    assert s.rsi_initialized == False
    assert len(s.rsi_prices) == 0
