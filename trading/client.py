from py_clob_client.client import ClobClient
from py_clob_client.constants import POLYGON
from py_clob_client.clob_types import OrderArgs, OrderType
import config

def build_client() -> ClobClient:
    return ClobClient(
        host=config.CLOB_API_URL,
        key=config.PRIVATE_KEY,
        chain_id=POLYGON,
        signature_type=0,
    )

def setup_allowances(client: ClobClient) -> None:
    try:
        client.set_allowances()
        print("[client] USDC allowances set")
    except Exception as e:
        print(f"[client] allowance setup: {e}")

def get_best_ask(client: ClobClient, token_id: str) -> float | None:
    try:
        book = client.get_order_book(token_id)
        if book and book.asks:
            return float(book.asks[0].price)
    except Exception:
        pass
    return None

def place_market_order(client: ClobClient, token_id: str, size_usdc: float) -> dict | None:
    try:
        ask = get_best_ask(client, token_id)
        if ask is None:
            print("[client] no ask available")
            return None
        order = client.create_and_post_order(OrderArgs(
            token_id=token_id,
            price=round(ask, 4),
            size=round(size_usdc, 2),
            side="BUY",
            order_type=OrderType.FOK,
        ))
        return order
    except Exception as e:
        print(f"[client] order error: {e}")
        return None
