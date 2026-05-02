import asyncio
import time
import random
import aiohttp
from datetime import datetime, timezone
from feeds.state import MarketState
from strategy.edge import compute_edge
from strategy.sizing import kelly_size
from trading.client import build_client, place_market_order, get_best_ask, setup_allowances
from monitor.logger import log_trade
from monitor.state_persist import load_bankroll, save_bankroll
import config

CLOB_SAMPLING_URL = f"{config.CLOB_API_URL}/sampling-markets"

def _should_skip(state: MarketState, side: str, hour: int, cfg=None) -> bool:
    if cfg is None:
        cfg = config
    return hour in cfg.HOUR_BLACKLIST

async def run_executor(state: MarketState):
    client = build_client()

    # Ensure USDC allowance is set (required before any order)
    await asyncio.get_event_loop().run_in_executor(None, setup_allowances, client)

    with state.lock:
        state.bankroll = load_bankroll(config.INITIAL_BANKROLL)
    print(f"[executor] starting bankroll: {state.bankroll:.2f} USDC")

    while True:
        await asyncio.sleep(config.SIGNAL_INTERVAL_SEC)

        with state.lock:
            bankroll     = state.bankroll
            up_id        = state.up_token_id
            down_id      = state.down_token_id
            condition_id = state.market_id
        # In paper mode without a live market, use synthetic token ids
        if not up_id or not down_id:
            if config.TRADING_ENABLED:
                continue
            up_id = down_id = "PAPER"
        if bankroll < config.MIN_POSITION_USDC:
            print(f"[executor] bankroll too low: {bankroll:.2f}")
            continue

        edge = compute_edge(state)

        if abs(edge) < config.MIN_EDGE:
            continue

        size = kelly_size(edge, bankroll)
        if size == 0.0:
            continue

        # enforce minimum order size
        size = max(size, config.MIN_POSITION_USDC)
        size = min(size, bankroll)

        side     = "UP" if edge > 0 else "DOWN"
        now_utc = datetime.now(timezone.utc)
        hour = now_utc.hour
        if _should_skip(state, side, hour):
            continue

        # Only enter in the first 90 seconds of each 5-minute market window
        seconds_into_window = int(now_utc.timestamp()) % 300
        if seconds_into_window > 90:
            continue
        token_id = up_id if side == "UP" else down_id

        if not config.TRADING_ENABLED:
            # Use real Polymarket midpoint for paper trading
            with state.lock:
                entry_price = state.up_token_price if side == "UP" else state.down_token_price
            if entry_price <= 0.10 or entry_price >= 0.90:
                continue  # market not yet priced / already near resolution
        else:
            entry_price = get_best_ask(client, token_id)
        if entry_price is None or entry_price <= 0:
            print("[executor] no entry price available")
            continue

        shares = round(size / entry_price, 4)

        print(f"[executor] edge={edge:.3f} side={side} size={size:.2f} @ {entry_price:.4f} → {shares:.2f} shares")

        if not config.TRADING_ENABLED:
            # Paper trade: simulate full lifecycle
            with state.lock:
                state.bankroll       -= size
                state.open_positions += 1
                state.position_open   = True
                state.position_side   = side
                state.position_size   = size

            log_trade({
                "ts": time.time(),
                "event": "open",
                "side": side,
                "size": size,
                "entry_price": entry_price,
                "shares": shares,
                "edge": edge,
                "bankroll_after": state.bankroll,
                "condition_id": "PAPER",
                "paper": True,
            })
            print(f"[executor] PAPER TRADE: side={side} size={size:.2f} @ {entry_price:.4f}")
            asyncio.create_task(_simulate_resolution(state, side, shares, entry_price, size))
            continue

        order = place_market_order(client, token_id, size)
        if order is None:
            print("[executor] order failed")
            continue

        with state.lock:
            state.bankroll       -= size
            state.open_positions += 1
            state.position_open   = True
            state.position_side   = side
            state.position_size   = size

        log_trade({
            "ts": time.time(),
            "event": "open",
            "side": side,
            "size": size,
            "entry_price": entry_price,
            "shares": shares,
            "edge": edge,
            "bankroll_after": state.bankroll,
            "condition_id": condition_id,
        })

        asyncio.create_task(_wait_resolution(state, condition_id, side, shares, size))

async def _simulate_resolution(state: MarketState, side: str, shares: float, entry_price: float, stake: float):
    """Simulate 5min resolution for paper trading. Win rate ~57% to reflect edge."""
    await asyncio.sleep(300)  # 5 minutes

    won = random.random() < 0.57
    payout = round(shares * 1.0, 4) if won else 0.0
    pnl = round(payout - stake, 4)

    with state.lock:
        state.bankroll      += payout
        state.open_positions = max(0, state.open_positions - 1)
        state.position_open  = state.open_positions > 0
        bankroll = state.bankroll

    save_bankroll(bankroll)
    result = "WIN" if won else "LOSS"
    print(f"[executor] PAPER {result}: side={side} pnl={pnl:+.2f} bankroll={bankroll:.2f}")
    log_trade({
        "ts": time.time(),
        "event": "resolution",
        "side": side,
        "result": result,
        "winning_outcome": side if won else ("DOWN" if side == "UP" else "UP"),
        "payout": payout,
        "pnl": pnl,
        "stake": stake,
        "bankroll_after": bankroll,
        "paper": True,
    })

async def _wait_resolution(state: MarketState, condition_id: str, side: str, shares: float, stake: float):
    """Poll CLOB until winner token is set, then update bankroll."""
    await asyncio.sleep(60)  # minimum wait: 1 min

    async with aiohttp.ClientSession() as session:
        for _ in range(60):  # poll up to 15 more minutes
            try:
                params = {"condition_id": condition_id}
                async with session.get(CLOB_SAMPLING_URL, params=params,
                                       timeout=aiohttp.ClientTimeout(total=10)) as resp:
                    data = await resp.json()

                markets = data.get("data", [])
                if not markets:
                    await asyncio.sleep(15)
                    continue

                m = markets[0]
                winning_outcome = ""
                for t in m.get("tokens", []):
                    if t.get("winner"):
                        winning_outcome = (t.get("outcome") or "").upper()
                        break

                if not winning_outcome and not m.get("closed"):
                    await asyncio.sleep(15)
                    continue

                # map outcome to side
                # "YES"=UP, "NO"=DOWN  OR  "UP"=UP, "DOWN"=DOWN
                won = (side == "UP" and winning_outcome in ("YES", "UP")) or \
                      (side == "DOWN" and winning_outcome in ("NO", "DOWN"))

                payout = round(shares * 1.0, 4) if won else 0.0
                pnl = round(payout - stake, 4)

                with state.lock:
                    state.bankroll      += payout
                    state.open_positions = max(0, state.open_positions - 1)
                    state.position_open  = state.open_positions > 0
                    bankroll = state.bankroll

                save_bankroll(bankroll)
                result = "WIN" if won else "LOSS"
                print(f"[executor] {result}: side={side} pnl={pnl:+.2f} bankroll={bankroll:.2f}")
                log_trade({
                    "ts": time.time(),
                    "event": "resolution",
                    "side": side,
                    "result": result,
                    "winning_outcome": winning_outcome,
                    "payout": payout,
                    "pnl": pnl,
                    "stake": stake,
                    "bankroll_after": bankroll,
                })
                return

            except Exception as e:
                print(f"[executor] resolution poll error: {e}")
                await asyncio.sleep(15)

    # timeout
    with state.lock:
        state.position_open = False
    print(f"[executor] resolution timeout — releasing position lock")
