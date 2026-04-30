import json
import os

STATE_PATH = "data/bot_state.json"

def load_bankroll(initial: float) -> float:
    if os.path.exists(STATE_PATH):
        try:
            with open(STATE_PATH) as f:
                data = json.load(f)
            bankroll = float(data.get("bankroll", initial))
            print(f"[state] loaded bankroll from disk: {bankroll:.2f} USDC")
            return bankroll
        except Exception as e:
            print(f"[state] could not load state: {e}")
    return initial

def save_bankroll(bankroll: float) -> None:
    os.makedirs("data", exist_ok=True)
    try:
        with open(STATE_PATH, "w") as f:
            json.dump({"bankroll": bankroll}, f)
    except Exception as e:
        print(f"[state] could not save state: {e}")
