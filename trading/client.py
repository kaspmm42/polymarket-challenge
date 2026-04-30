from py_clob_client.client import ClobClient
from py_clob_client.constants import POLYGON
from py_clob_client.clob_types import ApiCreds, OrderArgs, OrderType
import config

def build_client() -> ClobClient:
    creds = ApiCreds(
        api_key=config.API_KEY,
        api_secret=config.API_SECRET,
        api_passphrase=config.API_PASSPHRASE,
    )
    return ClobClient(
        host=config.CLOB_API_URL,
        key=config.PRIVATE_KEY,
        chain_id=POLYGON,
        creds=creds,
        signature_type=2,
    )

def get_balance(client: ClobClient) -> float:
    try:
        from py_clob_client.clob_types import BalanceAllowanceParams, AssetType
        result = client.get_balance_allowance(
            BalanceAllowanceParams(asset_type=AssetType.COLLATERAL)
        )
        raw = result.get("balance", 0) if isinstance(result, dict) else getattr(result, "balance", 0)
        val = float(raw)
        return val / 1e6 if val > 1e4 else val
    except Exception as e:
        print(f"[client] balance error: {e}")
        return 0.0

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
