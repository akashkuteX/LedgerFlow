import itertools
import os
import uuid
from locust import HttpUser, task, between, events

# Seed accounts separately via scripts/seed.py. Supply their IDs via env vars.
class Transfers(HttpUser):
    wait_time = between(0.01, 0.1)
    @task
    def transfer(self):
        src = os.environ.get("SOURCE_ACCOUNT_ID")
        dst = os.environ.get("DEST_ACCOUNT_ID")
        if not src or not dst:
            raise RuntimeError("Set SOURCE_ACCOUNT_ID and DEST_ACCOUNT_ID")
        key = str(uuid.uuid4())
        self.client.post("/transfers", headers={"Idempotency-Key": key}, json={
            "source_id": src, "destination_id": dst, "amount_cents": 1
        }, name="POST /transfers")
