"""End-to-end demo against a running stack: `python scripts/smoke.py [base_url]`.

Exercises the full async path: API -> Postgres outbox -> relay -> Kafka -> dispatcher -> webhook sink.
"""

import sys
import time
import uuid

import httpx

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://localhost:8000"
PASSWORD = "correct-horse-battery"


def user(c: httpx.Client, email: str) -> dict:
    c.post("/auth/register", json={"email": email, "password": PASSWORD})
    r = c.post("/auth/login", json={"email": email, "password": PASSWORD})
    r.raise_for_status()
    return {"Authorization": f"Bearer {r.json()['access_token']}"}


def step(msg: str) -> None:
    print(f"\n==> {msg}")


with httpx.Client(base_url=BASE, timeout=10) as c:
    run = uuid.uuid4().hex[:6]
    admin = user(c, "admin@ledgerly.dev")
    alice, bob = user(c, f"alice-{run}@demo.dev"), user(c, f"bob-{run}@demo.dev")

    step("open accounts + register bob's webhook")
    a = c.post("/accounts", json={"currency": "USD"}, headers=alice).json()["id"]
    b = c.post("/accounts", json={"currency": "USD"}, headers=bob).json()["id"]
    hook = c.post("/webhooks", json={"url": "http://webhook-sink:9000/hook"}, headers=bob).json()
    print(f"alice={a}\nbob={b}\nwebhook={hook['id']}")

    step("deposit $100.00 to alice, then retry the same request (same Idempotency-Key)")
    key = {"Idempotency-Key": str(uuid.uuid4())}
    for _ in range(2):
        r = c.post("/deposits", json={"account_id": a, "amount": 10_000}, headers={**alice, **key})
        print(r.status_code, "replayed =", r.headers["idempotent-replayed"])

    step("transfer $25.00 alice -> bob")
    r = c.post(
        "/transfers",
        json={"source_account_id": a, "destination_account_id": b, "amount": 2_500, "description": "dinner"},
        headers={**alice, "Idempotency-Key": str(uuid.uuid4())},
    )
    print(r.status_code, r.json())

    step("overdraft attempt is rejected")
    r = c.post(
        "/transfers",
        json={"source_account_id": a, "destination_account_id": b, "amount": 1_000_000},
        headers={**alice, "Idempotency-Key": str(uuid.uuid4())},
    )
    print(r.status_code, r.json()["error"])

    step("balances")
    print("alice", c.get(f"/accounts/{a}", headers=alice).json()["balance"])
    print("bob  ", c.get(f"/accounts/{b}", headers=bob).json()["balance"])

    step("waiting for webhook delivery to bob (outbox -> kafka -> dispatcher)")
    deadline = time.time() + 30
    while time.time() < deadline:
        deliveries = c.get(f"/webhooks/{hook['id']}/deliveries", headers=bob).json()
        if deliveries and deliveries[0]["status"] != "pending":
            break
        time.sleep(0.5)
    print(deliveries)

    step("admin reconciliation")
    print(c.get("/admin/reconciliation", headers=admin).json())
    print(c.get("/admin/outbox", headers=admin).json())
