import os
import requests
base = os.getenv("API_URL", "http://localhost:8000")
for owner, amount in [("Load source", 100000000), ("Load destination", 100000000)]:
    res = requests.post(f"{base}/accounts", json={"owner": owner, "opening_balance_cents": amount}, timeout=5)
    res.raise_for_status()
    print(owner, res.json()["id"])
