import json
import os

LOG_PATH = "data/trades.jsonl"
os.makedirs("data", exist_ok=True)

def log_trade(entry: dict):
    with open(LOG_PATH, "a") as f:
        f.write(json.dumps(entry) + "\n")
