import config
from feeds.state import MarketState
from strategy.signals import (
    orderbook_imbalance,
    liquidation_pressure,
    large_trade_momentum,
    momentum_score,
)

WEIGHTS = {
    'imbalance':   0.35,
    'liquidation': 0.30,
    'large_trade': 0.20,
    'momentum':    0.15,
}

def compute_edge(state: MarketState) -> float:
    return compute_edge_detailed(state)["edge"]

def compute_edge_detailed(state: MarketState) -> dict:
    imbalance   = orderbook_imbalance(state)
    liquidation = liquidation_pressure(state, window_sec=config.LIQUIDATION_WINDOW_SEC)
    large_trade = large_trade_momentum(state, window_sec=config.LARGE_TRADE_WINDOW_SEC)
    momentum    = momentum_score(state)

    raw_score = (
        WEIGHTS['imbalance']   * imbalance +
        WEIGHTS['liquidation'] * liquidation +
        WEIGHTS['large_trade'] * large_trade +
        WEIGHTS['momentum']    * momentum
    )

    polymarket_implied = state.up_token_price - 0.50
    edge = raw_score - polymarket_implied

    with state.lock:
        rsi = state.rsi_value
        rsi_init = state.rsi_initialized

    return {
        "edge":              round(edge, 4),
        "raw_score":         round(raw_score, 4),
        "polymarket_implied": round(polymarket_implied, 4),
        "signals": {
            "imbalance":   round(imbalance, 4),
            "liquidation": round(liquidation, 4),
            "large_trade": round(large_trade, 4),
            "momentum":    round(momentum, 4),
        },
        "weights": WEIGHTS,
        "rsi":           round(rsi, 1),
        "rsi_initialized": rsi_init,
    }
