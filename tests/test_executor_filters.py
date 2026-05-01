import types
from feeds.state import MarketState

def _make_cfg(**overrides):
    cfg = types.SimpleNamespace(
        MIN_EDGE=0.13,
        HOUR_BLACKLIST=[3, 8, 21],
        RSI_OVERBOUGHT=70.0,
        RSI_OVERSOLD=30.0,
    )
    for k, v in overrides.items():
        setattr(cfg, k, v)
    return cfg

def test_hour_blacklist_blocks_trade():
    from trading.executor import _should_skip
    s = MarketState()
    s.rsi_initialized = False
    cfg = _make_cfg()
    assert _should_skip(state=s, side="UP", hour=3, cfg=cfg) == True
    assert _should_skip(state=s, side="UP", hour=8, cfg=cfg) == True
    assert _should_skip(state=s, side="UP", hour=21, cfg=cfg) == True

def test_allowed_hour_passes():
    from trading.executor import _should_skip
    s = MarketState()
    s.rsi_initialized = False
    cfg = _make_cfg()
    assert _should_skip(state=s, side="UP", hour=22, cfg=cfg) == False

def test_rsi_overbought_blocks_up():
    from trading.executor import _should_skip
    s = MarketState()
    s.rsi_value = 75.0
    s.rsi_initialized = True
    cfg = _make_cfg()
    assert _should_skip(state=s, side="UP", hour=22, cfg=cfg) == True

def test_rsi_oversold_blocks_down():
    from trading.executor import _should_skip
    s = MarketState()
    s.rsi_value = 25.0
    s.rsi_initialized = True
    cfg = _make_cfg()
    assert _should_skip(state=s, side="DOWN", hour=22, cfg=cfg) == True

def test_rsi_neutral_allows_trade():
    from trading.executor import _should_skip
    s = MarketState()
    s.rsi_value = 55.0
    s.rsi_initialized = True
    cfg = _make_cfg()
    assert _should_skip(state=s, side="UP", hour=22, cfg=cfg) == False
