"""Mixed read/write workload: `locust -f loadtest/locustfile.py --host http://localhost:8000`.

Each simulated user registers, opens a funded account, then mostly transfers
money to random other users (contending for the same rows) and reads balances.
"""

import random
import uuid

from locust import HttpUser, between, task

ACCOUNTS: list[str] = []
PASSWORD = "correct-horse-battery"


class LedgerUser(HttpUser):
    wait_time = between(0.05, 0.2)

    def on_start(self):
        email = f"load-{uuid.uuid4().hex[:12]}@load.dev"
        self.client.post("/auth/register", json={"email": email, "password": PASSWORD}, name="/auth/register")
        token = self.client.post("/auth/login", json={"email": email, "password": PASSWORD}).json()["access_token"]
        self.auth = {"Authorization": f"Bearer {token}"}
        self.account = self.client.post("/accounts", json={"currency": "USD"}, headers=self.auth).json()["id"]
        self._post("/deposits", {"account_id": self.account, "amount": 10_000_000})
        ACCOUNTS.append(self.account)

    def _post(self, path, body, name=None):
        headers = {**self.auth, "Idempotency-Key": str(uuid.uuid4())}
        with self.client.post(path, json=body, headers=headers, name=name or path, catch_response=True) as r:
            # 422 insufficient funds is a correct business outcome, not a failure.
            if r.status_code in (201, 422):
                r.success()

    @task(6)
    def transfer(self):
        others = [a for a in random.sample(ACCOUNTS, min(5, len(ACCOUNTS))) if a != self.account]
        if others:
            self._post(
                "/transfers",
                {"source_account_id": self.account, "destination_account_id": random.choice(others),
                 "amount": random.randint(1, 500)},
            )

    @task(3)
    def read_balance(self):
        self.client.get(f"/accounts/{self.account}", headers=self.auth, name="/accounts/{id}")

    @task(1)
    def read_entries(self):
        self.client.get(f"/accounts/{self.account}/entries?limit=20", headers=self.auth, name="/accounts/{id}/entries")
