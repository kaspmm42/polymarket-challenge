from dotenv import load_dotenv
import os

load_dotenv()

PRIVATE_KEY     = os.getenv("PRIVATE_KEY", "")
API_KEY         = os.getenv("POLY_API_KEY", "")
API_SECRET      = os.getenv("POLY_API_SECRET", "")
API_PASSPHRASE  = os.getenv("POLY_API_PASSPHRASE", "")

CLOB_API_URL    = "https://clob.polymarket.com"
GAMMA_API_URL   = "https://gamma-api.polymarket.com"

MIN_EDGE                = float(os.getenv("MIN_EDGE", "0.13"))
KELLY_FRACTION_BASE     = float(os.getenv("KELLY_FRACTION_BASE", "0.30"))
KELLY_FRACTION_HIGH     = float(os.getenv("KELLY_FRACTION_HIGH", "0.40"))
KELLY_HIGH_THRESHOLD    = float(os.getenv("KELLY_HIGH_THRESHOLD", "0.20"))
MAX_POSITION_PCT        = float(os.getenv("MAX_POSITION_PCT", "0.10"))
MIN_POSITION_USDC       = float(os.getenv("MIN_POSITION_USDC", "5.0"))

SIGNAL_INTERVAL_SEC     = int(os.getenv("SIGNAL_INTERVAL_SEC", "10"))
LARGE_TRADE_THRESHOLD   = float(os.getenv("LARGE_TRADE_THRESHOLD", "50000"))
LIQUIDATION_WINDOW_SEC  = int(os.getenv("LIQUIDATION_WINDOW_SEC", "60"))
LARGE_TRADE_WINDOW_SEC  = int(os.getenv("LARGE_TRADE_WINDOW_SEC", "30"))
EMA_FAST_PERIOD         = int(os.getenv("EMA_FAST_PERIOD", "3"))
EMA_SLOW_PERIOD         = int(os.getenv("EMA_SLOW_PERIOD", "8"))

RSI_PERIOD              = int(os.getenv("RSI_PERIOD", "14"))
RSI_OVERBOUGHT          = float(os.getenv("RSI_OVERBOUGHT", "70.0"))
RSI_OVERSOLD            = float(os.getenv("RSI_OVERSOLD", "30.0"))
HOUR_BLACKLIST          = [int(h) for h in os.getenv("HOUR_BLACKLIST", "3,8,21").split(",")]

TRADING_ENABLED         = os.getenv("TRADING_ENABLED", "0") == "1"
INITIAL_BANKROLL        = float(os.getenv("INITIAL_BANKROLL", "40.70"))
