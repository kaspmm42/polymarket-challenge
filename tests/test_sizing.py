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
    # edge=0.10, bankroll=100: 100*0.30*0.10=3.0 → above MIN=2.0
    size = kelly_size(edge=0.10, bankroll=100.0, cfg=cfg)
    assert abs(size - 3.0) < 0.01

def test_kelly_high_fraction():
    # edge=0.25, bankroll=100: 100*0.50*0.25=12.5, cap=40 → 12.5
    size = kelly_size(edge=0.25, bankroll=100.0, cfg=cfg)
    assert abs(size - 12.5) < 0.01

def test_kelly_capped_at_max_position():
    size = kelly_size(edge=1.0, bankroll=100.0, cfg=cfg)
    assert size == 40.0

def test_kelly_returns_zero_when_bankroll_below_min():
    size = kelly_size(edge=0.50, bankroll=1.0, cfg=cfg)
    assert size == 0.0

def test_kelly_uses_abs_edge():
    size_pos = kelly_size(edge=0.15, bankroll=100.0, cfg=cfg)
    size_neg = kelly_size(edge=-0.15, bankroll=100.0, cfg=cfg)
    assert abs(size_pos - size_neg) < 0.001

def test_kelly_minimum_position():
    # Small kelly result bumped to MIN_POSITION_USDC
    size = kelly_size(edge=0.01, bankroll=100.0, cfg=cfg)
    assert size == cfg.MIN_POSITION_USDC
