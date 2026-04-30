import asyncio
from feeds.state import MarketState
from feeds.binance import run_binance_feeds
from feeds.polymarket import run_polymarket_feed
from trading.executor import run_executor
from monitor.display import run_display
from monitor.web import run_web

async def main():
    state = MarketState()
    await asyncio.gather(
        run_binance_feeds(state),
        run_polymarket_feed(state),
        run_executor(state),
        run_display(state),
        run_web(state, port=8080),
    )

if __name__ == "__main__":
    asyncio.run(main())
