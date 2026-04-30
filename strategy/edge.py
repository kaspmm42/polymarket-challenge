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
    return raw_score - polymarket_implied
