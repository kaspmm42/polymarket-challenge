# Polymarket BTC Up/Down Challenge Bot — Design Spec
**Date:** 2026-04-30  
**Goal:** Grow 40.70 USDC → 10,000 USDC on Polymarket BTC Up/Down 5min markets, faster than competing LLMs.

---

## Context

- **Market:** Polymarket BTC Up/Down 5min — binary resolution, UP or DOWN within 5 minutes
- **Starting capital:** 40.70 USDC
- **Target:** 10,000 USDC (≈246x)
- **Strategy:** Ansatz C — Microstructure + Polymarket-Divergenz
- **Constraint:** Fresh codebase, no reuse of existing polymarket bots

---

## Strategy

### Core Insight
We are not predicting BTC price. We are detecting when **Polymarket misprices** the UP/DOWN tokens relative to real-time market microstructure signals. When Polymarket shows 0.50/0.50 but order flow is 70% bullish, the UP token is underpriced — that is our edge.

### Signal Sources

| Signal | Source | Weight |
|--------|--------|--------|
| Orderbook Imbalance | Binance `@bookTicker` | 35% |
| Liquidation Pressure | Binance `@forceOrder` | 30% |
| Large Trade Momentum | Binance `@aggTrade` (>50k USDC) | 20% |
| 1m EMA Momentum | Binance `@kline_1m` | 15% |

### Edge Calculation
```
raw_score = weighted_sum(signals)  # range -1 to +1
polymarket_implied = UP_token_price - 0.50  # range -0.50 to +0.50
edge = raw_score - polymarket_implied
```
- `edge > 0.08` → BUY UP
- `edge < -0.08` → BUY DOWN
- Otherwise → no trade

### Position Sizing (Kelly)
```
kelly_size = bankroll * kelly_fraction * abs(edge)
kelly_fraction = 0.30 (base), 0.50 (if abs(edge) > 0.20)
max_per_trade = 40% of bankroll
min_per_trade = polymarket minimum (to be confirmed at runtime)
```

### Cooldown
One open position at a time. After placing an order, wait for resolution before next trade. If market resolves in <5min, immediately re-evaluate.

---

## Architecture

```
polymarket-challenge/
├── main.py              # asyncio entrypoint, starts all tasks
├── config.py            # all tunable parameters + .env loading
├── .env                 # credentials (PRIVATE_KEY, POLY_API_KEY, etc.)
├── feeds/
│   ├── binance.py       # WebSocket: bookTicker, aggTrade, forceOrder, kline_1m
│   ├── polymarket.py    # REST polling: UP/DOWN token prices + orderbook
│   └── state.py         # shared in-memory state (thread-safe dataclass)
├── strategy/
│   ├── signals.py       # individual signal calculators
│   ├── edge.py          # combines signals → edge score
│   └── sizing.py        # kelly position sizing
├── trading/
│   ├── client.py        # py-clob-client wrapper (credentials, place/cancel/balance)
│   └── executor.py      # receives signals, manages position lifecycle
├── monitor/
│   ├── display.py       # rich live terminal dashboard
│   └── logger.py        # JSON trade log → data/trades.jsonl
├── data/
│   └── trades.jsonl     # persistent trade log
└── requirements.txt
```

---

## Data Flow

```
Binance WS ──────────────────┐
                              ▼
                         state.py (shared)
                              ▼
Polymarket REST ─────► edge.py (every 10s)
                              │
                    abs(edge) > MIN_EDGE?
                         yes │
                              ▼
                        sizing.py
                              │
                    size >= min_size?
                         yes │
                              ▼
                        executor.py
                         │         │
                   place_order   monitor
                         │
                    wait for resolution
                         │
                   update bankroll
```

---

## Config Parameters

| Parameter | Default | Notes |
|-----------|---------|-------|
| `MIN_EDGE` | 0.08 | Minimum edge to trade |
| `KELLY_FRACTION_BASE` | 0.30 | Base Kelly fraction |
| `KELLY_FRACTION_HIGH` | 0.50 | High-confidence Kelly fraction |
| `KELLY_HIGH_THRESHOLD` | 0.20 | Edge threshold for high Kelly |
| `MAX_POSITION_PCT` | 0.40 | Max % of bankroll per trade |
| `SIGNAL_INTERVAL_SEC` | 10 | How often edge is evaluated |
| `LARGE_TRADE_THRESHOLD` | 50000 | Min USDC for "large trade" signal |
| `IMBALANCE_WINDOW` | 30 | Seconds of orderbook data to average |
| `LIQUIDATION_WINDOW` | 60 | Seconds of liquidation data to sum |

---

## Error Handling

- Binance WS disconnect → auto-reconnect with exponential backoff, signals pause
- Polymarket API error → skip this evaluation cycle, log warning
- Order rejected → log, skip, re-evaluate next cycle
- Balance fetch failure → use last known balance, log warning

---

## Dependencies

```
py-clob-client
websockets
aiohttp
python-dotenv
rich
```

---

## Success Criteria

- Bot runs continuously without crashing
- Only trades when `abs(edge) >= MIN_EDGE`
- Never risks more than 40% of bankroll on a single trade
- Compounds winnings: position size grows with bankroll
- Reaches 10,000 USDC before competing LLMs
