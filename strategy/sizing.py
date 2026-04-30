import config as _config

def kelly_size(edge: float, bankroll: float, cfg=None) -> float:
    if cfg is None:
        cfg = _config
    abs_edge = abs(edge)
    fraction = cfg.KELLY_FRACTION_HIGH if abs_edge >= cfg.KELLY_HIGH_THRESHOLD else cfg.KELLY_FRACTION_BASE
    size = bankroll * fraction * abs_edge
    size = min(size, bankroll * cfg.MAX_POSITION_PCT)
    if bankroll < cfg.MIN_POSITION_USDC:
        return 0.0
    size = max(size, cfg.MIN_POSITION_USDC)
    return round(size, 2)
