# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Job task 1: land ONE new batch of fresh transactions
# MAGIC Used as the first task of the pipeline Job. Each run adds one JSON file of
# MAGIC about 2,000 transactions from the last 60 minutes, like a new hour of data arriving.
# MAGIC (The Phase 1 notebook adds many files at once, so it is not used in the Job.)

# COMMAND ----------

import json
import random
import uuid
from datetime import datetime, timedelta

CATALOG = "workspace"
SCHEMA = "payments"
VOLUME = "raw"
LANDING = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}/upi_txns"

dbutils.fs.mkdirs(LANDING)

BANKS = ["SBI", "HDFC", "ICICI", "Axis", "PNB", "Kotak", "BoB"]
CITIES = ["Delhi", "Mumbai", "Bengaluru", "Hyderabad", "Jaipur", "Pune", "Chennai", "Kolkata"]
CATEGORIES = ["grocery", "food", "fuel", "travel", "utilities", "shopping", "p2p", "education"]
DEVICES = ["android", "ios", "web"]
FAIL_REASONS = ["insufficient_funds", "bank_timeout", "wrong_pin", "limit_exceeded"]
HANDLES = ["okaxis", "oksbi", "ybl", "paytm"]


def make_txn(ts):
    status = random.choices(["SUCCESS", "FAILED", "PENDING"], weights=[90, 8, 2])[0]
    return {
        "txn_id": str(uuid.uuid4()),
        "event_ts": ts.strftime("%Y-%m-%d %H:%M:%S"),
        "payer_vpa": f"user{random.randint(1, 5000)}@{random.choice(HANDLES)}",
        "payee_vpa": f"merchant{random.randint(1, 800)}@{random.choice(HANDLES)}",
        "merchant_category": random.choice(CATEGORIES),
        "amount": round(random.lognormvariate(5.5, 1.1), 2),
        "status": status,
        "failure_reason": random.choice(FAIL_REASONS) if status == "FAILED" else None,
        "bank": random.choice(BANKS),
        "city": random.choice(CITIES),
        "device_type": random.choice(DEVICES),
    }


def dirty(txn):
    """Corrupt about 5% of rows so the Silver layer still has real work to do."""
    r = random.random()
    if r < 0.01:
        txn["amount"] = -abs(txn["amount"])
    elif r < 0.02:
        txn["amount"] = None
    elif r < 0.03:
        txn["payer_vpa"] = None
    elif r < 0.04:
        txn["status"] = random.choice(["success", "Succes", "UNKNOWN"])
    elif r < 0.05:
        txn["event_ts"] = "not-a-timestamp"
    return txn


# COMMAND ----------

N_ROWS = 2000
MINUTES_BACK = 60

now = datetime.utcnow()
rows = [dirty(make_txn(now - timedelta(seconds=random.randint(0, MINUTES_BACK * 60)))) for _ in range(N_ROWS)]
rows += random.sample(rows, k=N_ROWS // 100)   # about 1% duplicates
random.shuffle(rows)

fname = f"{LANDING}/batch_{now.strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:6]}.json"
dbutils.fs.put(fname, "\n".join(json.dumps(r) for r in rows), overwrite=True)
print(f"wrote {len(rows)} rows -> {fname}")