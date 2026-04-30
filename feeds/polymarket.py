import asyncio
import aiohttp
import config
from feeds.state import MarketState

CLOB_SAMPLING_URL = f"{config.CLOB_API_URL}/sampling-markets"
CLOB_MIDPOINT_URL = f"{config.CLOB_API_URL}/midpoint"

async def _find_btc_updown_market(session: aiohttp.ClientSession) -> dict | None:
    """Find the currently active BTC Up/Down 5min market on the CLOB."""
    next_cursor = ""
    while True:
        params = {"next_cursor": next_cursor} if next_cursor else {}
        try:
            async with session.get(CLOB_SAMPLING_URL, params=params, timeout=aiohttp.ClientTimeout(total=10)) as resp:
                data = await resp.json()
        except Exception as e:
            print(f"[polymarket] sampling-markets error: {e}")
            return None

        markets = data.get("data", [])
        for m in markets:
            slug = (m.get("market_slug") or "").lower()
            if "btc" in slug and ("updown" in slug or "up-down" in slug or "up_down" in slug):
                if m.get("active") and m.get("accepting_orders") and not m.get("closed"):
                    return m

        next_cursor = data.get("next_cursor", "")
        if not next_cursor or next_cursor == "LTE=":
            break

    return None

def _extract_tokens(market: dict) -> tuple[str, str, float, float]:
    """Returns (up_token_id, down_token_id, up_price, down_price)."""
    tokens = market.get("tokens") or []
    up_id, down_id = "", ""
    up_price, down_price = 0.50, 0.50

    for t in tokens:
        outcome = (t.get("outcome") or "").upper()
        tid = str(t.get("token_id") or "")
        price = float(t.get("price") or 0.50)

        # Polymarket BTC Up/Down uses "Yes"=Up, "No"=Down
        # but slug may also use "Up"/"Down" directly
        if outcome in ("YES", "UP"):
            up_id = tid
            up_price = price
        elif outcome in ("NO", "DOWN"):
            down_id = tid
            down_price = price

    return up_id, down_id, up_price, down_price

async def _fetch_midpoint(session: aiohttp.ClientSession, token_id: str) -> float:
    try:
        async with session.get(CLOB_MIDPOINT_URL, params={"token_id": token_id},
                               timeout=aiohttp.ClientTimeout(total=5)) as resp:
            data = await resp.json()
            return float(data.get("mid", 0.50))
    except Exception:
        return 0.50

async def _check_resolved(session: aiohttp.ClientSession, condition_id: str) -> tuple[bool, str]:
    """Check if market resolved. Returns (resolved, winning_outcome)."""
    try:
        async with session.get(CLOB_SAMPLING_URL,
                               params={"condition_id": condition_id},
                               timeout=aiohttp.ClientTimeout(total=5)) as resp:
            data = await resp.json()
        markets = data.get("data", [])
        if not markets:
            return False, ""
        m = markets[0]
        for t in m.get("tokens", []):
            if t.get("winner"):
                outcome = (t.get("outcome") or "").upper()
                return True, outcome
        if m.get("closed"):
            return True, ""
    except Exception:
        pass
    return False, ""

async def run_polymarket_feed(state: MarketState):
    async with aiohttp.ClientSession() as session:
        # discover initial market
        market = None
        while market is None:
            market = await _find_btc_updown_market(session)
            if market is None:
                print("[polymarket] no BTC Up/Down market found, retrying in 15s...")
                await asyncio.sleep(15)

        up_id, down_id, up_price, down_price = _extract_tokens(market)
        condition_id = market.get("condition_id", "")
        with state.lock:
            state.market_id     = condition_id
            state.up_token_id   = up_id
            state.down_token_id = down_id
            state.up_token_price   = up_price
            state.down_token_price = down_price

        slug = market.get("market_slug", "")
        print(f"[polymarket] market: {slug}")
        print(f"[polymarket] UP={up_id[:16]}... DOWN={down_id[:16]}...")

        while True:
            try:
                if up_id and down_id:
                    up_price   = await _fetch_midpoint(session, up_id)
                    down_price = await _fetch_midpoint(session, down_id)
                    with state.lock:
                        state.up_token_price   = up_price
                        state.down_token_price = down_price

                # check if resolved or new market available
                resolved, _ = await _check_resolved(session, condition_id)
                if resolved or (up_price < 0.01 and down_price < 0.01):
                    print("[polymarket] market resolved, finding next...")
                    market = None
                    await asyncio.sleep(5)
                    while market is None:
                        market = await _find_btc_updown_market(session)
                        if market is None:
                            await asyncio.sleep(5)
                    up_id, down_id, up_price, down_price = _extract_tokens(market)
                    condition_id = market.get("condition_id", "")
                    with state.lock:
                        state.market_id     = condition_id
                        state.up_token_id   = up_id
                        state.down_token_id = down_id
                        state.up_token_price   = up_price
                        state.down_token_price = down_price
                    print(f"[polymarket] new market: {market.get('market_slug','')}")

            except Exception as e:
                print(f"[polymarket feed error] {e}")

            await asyncio.sleep(10)
