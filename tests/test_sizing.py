import types

cfg = types.SimpleNamespace(
    KELLY_FRACTION_BASE=0.30,
    KELLY_FRACTION_HIGH=0.50,
    KELLY_HIGH_THRESHOLD=0.20,
    MAX_POSITION_PCT=0.40,
    MIN_POSITION_USDC=2.0,
)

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
    assert size == 40.0

def test_kelly_returns_zero_when_below_min():
    size = kelly_size(edge=0.01, bankroll=10.0, cfg=cfg)
    assert size == 0.0

def test_kelly_uses_abs_edge():
    size_pos = kelly_size(edge=0.15, bankroll=100.0, cfg=cfg)
    size_neg = kelly_size(edge=-0.15, bankroll=100.0, cfg=cfg)
    assert abs(size_pos - size_neg) < 0.001
