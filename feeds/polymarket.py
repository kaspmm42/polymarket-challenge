import asyncio
import json
import time
import aiohttp
import config
from feeds.state import MarketState

GAMMA_EVENTS_URL = f"{config.GAMMA_API_URL}/events"
CLOB_PRICE_URL = f"{config.CLOB_API_URL}/price"

async def _find_btc_updown_market(session: aiohttp.ClientSession) -> dict | None:
    """Find the currently active BTC Up/Down 5min market via Gamma API."""
    now = int(time.time())
    for offset in range(0, 4):
        ts = (now // 300) * 300 + offset * 300
        slug = f"btc-updown-5m-{ts}"
        try:
            async with session.get(
                GAMMA_EVENTS_URL,
                params={"slug": slug},
                headers={"User-Agent": "Mozilla/5.0"},
                timeout=aiohttp.ClientTimeout(total=8),
            ) as resp:
                data = await resp.json()
            if data and not data[0].get("closed"):
                m = data[0]["markets"][0]
                if m.get("acceptingOrders"):
                    return data[0]
        except Exception as e:
            print(f"[polymarket] gamma lookup {slug}: {e}")
    return None

def _extract_tokens(event: dict) -> tuple[str, str, float, float]:
    """Returns (up_token_id, down_token_id, up_price, down_price) from a Gamma event."""
    m = event["markets"][0]
    token_ids  = json.loads(m.get("clobTokenIds", "[]"))
    outcomes   = json.loads(m.get("outcomes", '["Up","Down"]'))
    prices_raw = json.loads(m.get("outcomePrices", "[0.5,0.5]"))

    up_id, down_id = "", ""
    up_price, down_price = 0.50, 0.50

    for i, outcome in enumerate(outcomes):
        tid   = token_ids[i] if i < len(token_ids) else ""
        price = float(prices_raw[i]) if i < len(prices_raw) else 0.50
        if outcome.lower() == "up":
            up_id, up_price = tid, price
        elif outcome.lower() == "down":
            down_id, down_price = tid, price

    return up_id, down_id, up_price, down_price

async def _fetch_prices(session: aiohttp.ClientSession, token_id: str) -> tuple[float, float, float]:
    """Returns (mid, bid, ask)."""
    try:
        async with session.get(
            CLOB_PRICE_URL,
            params={"token_id": token_id, "side": "buy"}, # side buy for bid/ask info
            timeout=aiohttp.ClientTimeout(total=5),
        ) as resp:
            data = await resp.json()
            # The /price endpoint returns price for a specific size,
            # but for bid/ask we might want orderbook or just use the mid/price returned.
            # Actually CLOB /price?token_id=...&side=buy&amount=100 returns the price to buy.
            # Let's use /book or multiple /price calls if needed.
            # Simple approach: fetch buy and sell prices for a small amount.
            buy_price = float(data.get("price", 0.0))
        
        async with session.get(
            CLOB_PRICE_URL,
            params={"token_id": token_id, "side": "sell"},
            timeout=aiohttp.ClientTimeout(total=5),
        ) as resp:
            data = await resp.json()
            sell_price = float(data.get("price", 0.0))
            
        mid = (buy_price + sell_price) / 2 if buy_price and sell_price else 0.50
        return mid, sell_price, buy_price # sell_price is bid (price you get when selling), buy_price is ask
    except Exception:
        return 0.50, 0.0, 0.0

async def _check_resolved(session: aiohttp.ClientSession, slug: str) -> tuple[bool, str]:
    """Check if market resolved via Gamma API. Returns (resolved, winning_outcome)."""
    try:
        async with session.get(
            GAMMA_EVENTS_URL,
            params={"slug": slug},
            headers={"User-Agent": "Mozilla/5.0"},
            timeout=aiohttp.ClientTimeout(total=5),
        ) as resp:
            data = await resp.json()
        if not data:
            return False, ""
        e = data[0]
        if not e.get("closed"):
            return False, ""
        m = e["markets"][0]
        outcomes   = json.loads(m.get("outcomes", '["Up","Down"]'))
        prices_raw = json.loads(m.get("outcomePrices", "[0.5,0.5]"))
        for outcome, price in zip(outcomes, prices_raw):
            if float(price) >= 1.0:
                return True, outcome.upper()
        return True, ""
    except Exception:
        return False, ""

async def run_polymarket_feed(state: MarketState):
    async with aiohttp.ClientSession() as session:
        market = None
        while market is None:
            market = await _find_btc_updown_market(session)
            if market is None:
                print("[polymarket] no BTC Up/Down market found, retrying in 15s...")
                await asyncio.sleep(15)

        up_id, down_id, up_price, down_price = _extract_tokens(market)
        condition_id = market["markets"][0].get("conditionId", "")
        slug = market.get("slug", "")
        with state.lock:
            state.market_id     = condition_id
            state.up_token_id   = up_id
            state.down_token_id = down_id
            state.up_token_price   = up_price
            state.down_token_price = down_price

        print(f"[polymarket] market: {market.get('title','')}")
        print(f"[polymarket] UP={up_id[:20]}... price={up_price}")
        print(f"[polymarket] DOWN={down_id[:20]}... price={down_price}")

        while True:
            try:
                if up_id and down_id:
                    up_mid, up_bid, up_ask = await _fetch_prices(session, up_id)
                    down_mid, down_bid, down_ask = await _fetch_prices(session, down_id)
                    with state.lock:
                        state.up_token_price   = up_mid
                        state.up_bid           = up_bid
                        state.up_ask           = up_ask
                        state.down_token_price = down_mid
                        state.down_bid         = down_bid
                        state.down_ask         = down_ask

                resolved, _ = await _check_resolved(session, slug)
                if resolved or (up_mid <= 0.01 and down_mid <= 0.01):
                    print("[polymarket] market resolved, finding next...")
                    market = None
                    await asyncio.sleep(2)
                    while market is None:
                        market = await _find_btc_updown_market(session)
                        if market is None:
                            await asyncio.sleep(2)
                    up_id, down_id, up_price, down_price = _extract_tokens(market)
                    condition_id = market["markets"][0].get("conditionId", "")
                    slug = market.get("slug", "")
                    with state.lock:
                        state.market_id     = condition_id
                        state.up_token_id   = up_id
                        state.down_token_id = down_id
                        state.up_token_price   = up_price
                        state.down_token_price = down_price
                    print(f"[polymarket] new market: {market.get('title','')}")

            except Exception as e:
                print(f"[polymarket feed error] {e}")

            await asyncio.sleep(1)
