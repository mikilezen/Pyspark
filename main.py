import csv, random
from datetime import datetime, timedelta

random.seed(42)
exchanges = ["BINANCE", "COINBASE", "KRAKEN", "BYBIT", "OKX"]
coins = ["BTC", "ETH", "SOL", "XRP", "DOGE"]
rows = []
start = datetime(2026, 8, 1, 8, 0, 0)

for i in range(2000):
    trade_id = f"TRD{i:06d}"
    exchange = random.choice(exchanges)
    coin = random.choice(coins)
    trader_id = f"TRADER{random.randint(1, 300):04d}"
    amount_usd = round(random.choice([
        random.uniform(50, 5000),        # normal trades
        random.uniform(100000, 500000),  # a handful of whale trades
    ]), 2)
    ts = start + timedelta(seconds=random.randint(0, 6 * 3600))
    # sprinkle in a few dirty rows on purpose
    if i % 137 == 0:
        amount_usd = None
    if i % 211 == 0:
        exchange = None
    rows.append([trade_id, exchange, coin, trader_id, amount_usd, ts.isoformat()])

with open("crypto_sample.csv", "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["trade_id", "exchange", "coin", "trader_id", "amount_usd", "event_time"])
    w.writerows(rows)

print("wrote", len(rows), "rows to crypto_sample.csv")
