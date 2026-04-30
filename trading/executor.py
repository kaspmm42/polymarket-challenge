import asyncio
import time
from feeds.state import MarketState
from strategy.edge import compute_edge
from strategy.sizing import kelly_size
from trading.client import build_client, get_balance, place_market_order
from monitor.logger import log_trade
import config

async def run_executor(state: MarketState):
    client = build_client()

    bankroll = get_balance(client)
    with state.lock:
        state.bankroll = bankroll
    print(f"[executor] starting bankroll: {bankroll:.2f} USDC")

    while True:
        await asyncio.sleep(config.SIGNAL_INTERVAL_SEC)

        with state.lock:
            position_open = state.position_open
            bankroll      = state.bankroll
            up_id         = state.up_token_id
            down_id       = state.down_token_id

        if position_open:
            continue
        if not up_id or not down_id:
            continue
        if bankroll < config.MIN_POSITION_USDC:
            print(f"[executor] bankroll too low: {bankroll:.2f}")
            continue

        edge = compute_edge(state)

        if abs(edge) < config.MIN_EDGE:
            continue

        size = kelly_size(edge, bankroll)
        if size == 0.0:
            continue

        side     = "UP" if edge > 0 else "DOWN"
        token_id = up_id if side == "UP" else down_id

        print(f"[executor] edge={edge:.3f} side={side} size={size:.2f} USDC")

        if not config.TRADING_ENABLED:
            print("[executor] TRADING_DISABLED — skipping order")
            continue

        order = place_market_order(client, token_id, size)
        if order is None:
            print("[executor] order failed")
            continue

        with state.lock:
            state.position_open = True
            state.position_side = side
            state.position_size = size

        log_trade({
            "ts": time.time(),
            "side": side,
            "size": size,
            "edge": edge,
            "bankroll_before": bankroll,
            "order_id": str(order),
        })

        asyncio.create_task(_wait_resolution(client, state))

async def _wait_resolution(client, state: MarketState):
    await asyncio.sleep(15)
    while True:
        bankroll = get_balance(client)
        with state.lock:
            prev = state.bankroll
            if bankroll != prev:
                state.bankroll      = bankroll
                state.position_open = False
                side = state.position_side
                pnl  = bankroll - prev
                print(f"[executor] resolved: side={side} pnl={pnl:+.2f} bankroll={bankroll:.2f}")
                log_trade({
                    "ts": time.time(),
                    "event": "resolution",
                    "side": side,
                    "pnl": pnl,
                    "bankroll_after": bankroll,
                })
                return
        await asyncio.sleep(15)
