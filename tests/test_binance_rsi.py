from feeds.binance import _compute_rsi

def test_rsi_neutral_when_no_change():
    prices = [100.0] * 15
    assert _compute_rsi(prices) == 50.0

def test_rsi_high_on_all_gains():
    prices = [100.0 + i for i in range(15)]
    assert _compute_rsi(prices) == 100.0

def test_rsi_low_on_all_losses():
    prices = [100.0 - i for i in range(15)]
    assert _compute_rsi(prices) == 0.0

def test_rsi_returns_50_when_insufficient_data():
    assert _compute_rsi([100.0, 101.0]) == 50.0

def test_rsi_midrange():
    # Alternating up/down → RSI ≈ 50
    prices = [100.0, 101.0, 100.0, 101.0, 100.0,
              101.0, 100.0, 101.0, 100.0, 101.0,
              100.0, 101.0, 100.0, 101.0, 100.0]
    result = _compute_rsi(prices)
    assert 40.0 < result < 60.0
