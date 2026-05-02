import asyncio
import json
import os
from aiohttp import web
from feeds.state import MarketState
from strategy.edge import compute_edge_detailed
import config

DASHBOARD_HTML = os.path.join(os.path.dirname(__file__), "dashboard.html")

def _load_paired_trades(limit: int = 50) -> list:
    """Return paired open+resolution records, newest first."""
    path = "data/trades.jsonl"
    if not os.path.exists(path):
        return []
    try:
        with open(path) as f:
            all_trades = [json.loads(l) for l in f if l.strip()]
    except Exception:
        return []

    opens = [t for t in all_trades if t.get("event") == "open"]
    resolutions = [t for t in all_trades if t.get("event") == "resolution"]

    paired = []
    for o, r in zip(opens, resolutions):
        paired.append({
            "ts":           r["ts"],
            "side":         o.get("side", ""),
            "result":       r.get("result", ""),
            "edge":         round(o.get("edge", 0), 4),
            "entry_price":  round(o.get("entry_price", 0), 4),
            "shares":       round(o.get("shares", 0), 4),
            "stake":        round(o.get("size", r.get("stake", 0)), 2),
            "pnl":          round(r.get("pnl", 0), 2),
            "bankroll_after": round(r.get("bankroll_after", 0), 2),
            "paper":        o.get("paper", False),
        })

    return paired[-limit:][::-1]

def _build_state_json(state: MarketState) -> dict:
    with state.lock:
        bankroll   = state.bankroll
        bid        = state.best_bid
        ask        = state.best_ask
        up_price   = state.up_token_price
        up_bid     = state.up_bid
        up_ask     = state.up_ask
        down_price = state.down_token_price
        down_bid   = state.down_bid
        down_ask   = state.down_ask
        pos_open   = state.position_open
        pos_side   = state.position_side
        pos_size   = state.position_size
        ema_fast   = state.ema_fast
        ema_slow   = state.ema_slow
        market_id  = state.market_id

    detail = compute_edge_detailed(state)
    edge   = detail["edge"]

    trades = _load_paired_trades()
    wins   = sum(1 for t in trades if t.get("result") == "WIN")
    losses = sum(1 for t in trades if t.get("result") == "LOSS")
    total  = wins + losses

    return {
        "bankroll":      round(bankroll, 2),
        "target":        10000.0,
        "initial":       config.INITIAL_BANKROLL,
        "progress_pct":  round((bankroll - config.INITIAL_BANKROLL) / (10000 - config.INITIAL_BANKROLL) * 100, 2),
        "btc_bid":       round(bid, 0),
        "btc_ask":       round(ask, 0),
        "up_price":      round(up_price, 4),
        "up_bid":        round(up_bid, 4),
        "up_ask":        round(up_ask, 4),
        "down_price":    round(down_price, 4),
        "down_bid":      round(down_bid, 4),
        "down_ask":      round(down_ask, 4),
        "edge":          edge,
        "edge_side":     "UP" if edge > 0 else "DOWN",
        "raw_score":     detail["raw_score"],
        "polymarket_implied": detail["polymarket_implied"],
        "signals":       detail["signals"],
        "weights":       detail["weights"],
        "ema_fast":      round(ema_fast, 0),
        "ema_slow":      round(ema_slow, 0),
        "position_open": pos_open,
        "position_side": pos_side,
        "position_size": round(pos_size, 2),
        "market_id":     market_id[:16] + "..." if len(market_id) > 16 else market_id,
        "wins":          wins,
        "losses":        losses,
        "win_rate":      round(wins / total * 100, 1) if total > 0 else 0.0,
        "trades":        trades,
        "trading_enabled": config.TRADING_ENABLED,
    }

async def run_web(state: MarketState, port: int = 8080):
    async def handle_state(request):
        data = _build_state_json(state)
        return web.Response(
            text=json.dumps(data),
            content_type="application/json",
            headers={"Access-Control-Allow-Origin": "*"},
        )

    async def handle_index(request):
        with open(DASHBOARD_HTML) as f:
            html = f.read()
        return web.Response(text=html, content_type="text/html")

    app = web.Application()
    app.router.add_get("/", handle_index)
    app.router.add_get("/api/state", handle_state)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "0.0.0.0", port)
    await site.start()
    print(f"[web] dashboard: http://localhost:{port}")
    await asyncio.Event().wait()
