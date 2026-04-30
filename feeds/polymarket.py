import asyncio
import aiohttp
import config
from feeds.state import MarketState

GAMMA_MARKETS_URL = f"{config.GAMMA_API_URL}/markets"

async def _find_active_btc_updown_market(session: aiohttp.ClientSession) -> dict | None:
    params = {
        "active": "true",
        "closed": "false",
        "tag_slug": "crypto",
        "limit": 100,
    }
    try:
        async with session.get(GAMMA_MARKETS_URL, params=params) as resp:
            markets = await resp.json()
    except Exception as e:
        print(f"[polymarket] gamma api error: {e}")
        return None

    for m in markets:
        slug     = (m.get("slug") or "").lower()
        question = (m.get("question") or "").lower()
        if ("btc" in slug or "bitcoin" in slug or "btc" in question) and \
           ("up" in slug or "up" in question) and \
           ("5" in slug or "5" in question):
            return m
    return None

def _extract_tokens(market: dict) -> tuple[str, str]:
    tokens = market.get("tokens") or market.get("outcomes") or []
    up_id, down_id = "", ""
    for t in tokens:
        outcome = (t.get("outcome") or "").upper()
        if "UP" in outcome:
            up_id = t.get("token_id") or t.get("id") or ""
        elif "DOWN" in outcome:
            down_id = t.get("token_id") or t.get("id") or ""
    return up_id, down_id

async def _fetch_token_price(session: aiohttp.ClientSession, token_id: str) -> float:
    try:
        url = f"{config.CLOB_API_URL}/midpoint?token_id={token_id}"
        async with session.get(url) as resp:
            data = await resp.json()
            return float(data.get("mid", 0.50))
    except Exception:
        return 0.50

async def run_polymarket_feed(state: MarketState):
    async with aiohttp.ClientSession() as session:
        market = None
        while market is None:
            market = await _find_active_btc_updown_market(session)
            if market is None:
                print("[polymarket] no active BTC Up/Down 5min market found, retrying in 10s...")
                await asyncio.sleep(10)

        up_id, down_id = _extract_tokens(market)
        with state.lock:
            state.market_id     = market.get("id") or market.get("condition_id") or ""
            state.up_token_id   = up_id
            state.down_token_id = down_id
        print(f"[polymarket] market: {market.get('question')}")
        print(f"[polymarket] UP={up_id[:16]}... DOWN={down_id[:16]}...")

        while True:
            try:
                if up_id and down_id:
                    up_price   = await _fetch_token_price(session, up_id)
                    down_price = await _fetch_token_price(session, down_id)
                    with state.lock:
                        state.up_token_price   = up_price
                        state.down_token_price = down_price

                    if up_price == 0.0 and down_price == 0.0:
                        print("[polymarket] market resolved, re-discovering...")
                        market = None
                        while market is None:
                            market = await _find_active_btc_updown_market(session)
                            if market is None:
                                await asyncio.sleep(5)
                        up_id, down_id = _extract_tokens(market)
                        with state.lock:
                            state.market_id     = market.get("id") or market.get("condition_id") or ""
                            state.up_token_id   = up_id
                            state.down_token_id = down_id
                        print(f"[polymarket] new market: {market.get('question')}")

            except Exception as e:
                print(f"[polymarket feed error] {e}")

            await asyncio.sleep(10)
