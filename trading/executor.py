import asyncio
import time
import aiohttp
from feeds.state import MarketState
from strategy.edge import compute_edge
from strategy.sizing import kelly_size
from trading.client import build_client, place_market_order, get_best_ask
from monitor.logger import log_trade
import config

async def run_executor(state: MarketState):
    client = build_client()

    with state.lock:
        state.bankroll = config.INITIAL_BANKROLL
    print(f"[executor] starting bankroll: {state.bankroll:.2f} USDC")

    while True:
        await asyncio.sleep(config.SIGNAL_INTERVAL_SEC)

        with state.lock:
            position_open = state.position_open
            bankroll      = state.bankroll
            up_id         = state.up_token_id
            down_id       = state.down_token_id
            market_id     = state.market_id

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

        # get entry price for P&L calculation
        entry_price = get_best_ask(client, token_id)
        if entry_price is None or entry_price <= 0:
            print("[executor] no entry price available")
            continue

        shares = round(size / entry_price, 4)

        print(f"[executor] edge={edge:.3f} side={side} size={size:.2f} USDC @ {entry_price:.4f} → {shares:.2f} shares")

        if not config.TRADING_ENABLED:
            print("[executor] TRADING_DISABLED — skipping order")
            continue

        order = place_market_order(client, token_id, size)
        if order is None:
            print("[executor] order failed")
            continue

        with state.lock:
            state.position_open  = True
            state.position_side  = side
            state.position_size  = size
            state.bankroll      -= size  # deduct stake immediately

        log_trade({
            "ts": time.time(),
            "event": "open",
            "side": side,
            "size": size,
            "entry_price": entry_price,
            "shares": shares,
            "edge": edge,
            "bankroll_after": state.bankroll,
            "market_id": market_id,
        })

        asyncio.create_task(_wait_resolution(state, market_id, side, shares))

async def _wait_resolution(state: MarketState, market_id: str, side: str, shares: float):
    """Poll gamma API until market resolves, then update bankroll."""
    async with aiohttp.ClientSession() as session:
        # wait a minimum of 4 minutes (markets are 5min)
        await asyncio.sleep(240)
        for _ in range(40):  # poll up to 10 more minutes
            try:
                url = f"{config.GAMMA_API_URL}/markets/{market_id}"
                async with session.get(url, timeout=aiohttp.ClientTimeout(total=10)) as resp:
                    market = await resp.json()

                resolved = market.get("resolutionTimestamp") or market.get("resolvedBy")
                if not resolved and not market.get("closed"):
                    await asyncio.sleep(15)
                    continue

                # determine winner
                outcomes = market.get("outcomes") or []
                resolution = market.get("resolution") or ""
                winning_outcome = resolution.upper() if resolution else ""

                # fallback: check outcome_prices (winner has price=1)
                if not winning_outcome:
                    tokens = market.get("tokens") or []
                    for t in tokens:
                        if float(t.get("price", 0)) >= 0.99:
                            winning_outcome = (t.get("outcome") or "").upper()
                            break

                won = side.upper() in winning_outcome
                payout = shares * 1.0 if won else 0.0

                with state.lock:
                    state.bankroll      += payout
                    state.position_open  = False
                    pnl = payout - (0 if won else 0)  # stake already deducted
                    bankroll = state.bankroll

                result = "WIN" if won else "LOSS"
                print(f"[executor] {result}: side={side} payout={payout:.2f} bankroll={bankroll:.2f}")
                log_trade({
                    "ts": time.time(),
                    "event": "resolution",
                    "side": side,
                    "result": result,
                    "payout": payout,
                    "bankroll_after": bankroll,
                    "winning_outcome": winning_outcome,
                })
                return

            except Exception as e:
                print(f"[executor] resolution poll error: {e}")
                await asyncio.sleep(15)

        # timeout — release position lock
        with state.lock:
            state.position_open = False
        print(f"[executor] resolution timeout for market {market_id}")
