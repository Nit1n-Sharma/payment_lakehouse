# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Phase 1: Synthetic UPI transaction generator
# MAGIC Writes small JSON batch files into a Unity Catalog Volume.
# MAGIC Later, Auto Loader will pick these files up (simulating a stream).
# MAGIC Some rows are deliberately dirty so we can build data quality checks in Phase 4.

# COMMAND ----------

CATALOG = "workspace"
SCHEMA = "payments"
VOLUME = "raw"
LANDING = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}/upi_txns"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.{VOLUME}")
dbutils.fs.mkdirs(LANDING)
print("Landing path:", LANDING)

# COMMAND ----------

import json
import random
import uuid
from datetime import datetime, timedelta

random.seed(42)

BANKS = ["SBI", "HDFC", "ICICI", "Axis", "PNB", "Kotak", "BoB"]
CITIES = ["Delhi", "Mumbai", "Bengaluru", "Hyderabad", "Jaipur", "Pune", "Chennai", "Kolkata"]
CATEGORIES = ["grocery", "food", "fuel", "travel", "utilities", "shopping", "p2p", "education"]
DEVICES = ["android", "ios", "web"]
FAIL_REASONS = ["insufficient_funds", "bank_timeout", "wrong_pin", "limit_exceeded"]


def make_txn(ts):
    status = random.choices(["SUCCESS", "FAILED", "PENDING"], weights=[90, 8, 2])[0]
    return {
        "txn_id": str(uuid.uuid4()),
        "event_ts": ts.strftime("%Y-%m-%d %H:%M:%S"),
        "payer_vpa": f"user{random.randint(1, 5000)}@{random.choice(['okaxis', 'oksbi', 'ybl', 'paytm'])}",
        "payee_vpa": f"merchant{random.randint(1, 800)}@{random.choice(['okaxis', 'oksbi', 'ybl', 'paytm'])}",
        "merchant_category": random.choice(CATEGORIES),
        "amount": round(random.lognormvariate(5.5, 1.1), 2),
        "status": status,
        "failure_reason": random.choice(FAIL_REASONS) if status == "FAILED" else None,
        "bank": random.choice(BANKS),
        "city": random.choice(CITIES),
        "device_type": random.choice(DEVICES),
    }


def dirty(txn):
    """Randomly corrupt ~5% of rows so Silver/quality layers have real work to do."""
    r = random.random()
    if r < 0.01:
        txn["amount"] = -abs(txn["amount"])      # negative amount
    elif r < 0.02:
        txn["amount"] = None                      # missing amount
    elif r < 0.03:
        txn["payer_vpa"] = None                   # missing payer
    elif r < 0.04:
        txn["status"] = random.choice(["success", "Succes", "UNKNOWN"])  # bad status values
    elif r < 0.05:
        txn["event_ts"] = "not-a-timestamp"       # bad timestamp
    return txn





# COMMAND ----------

def write_batch(n_rows=2000, minutes_back=60*24*30):
    now = datetime.now()
    rows = []
    for _ in range(n_rows):
        ts = now - timedelta(seconds=random.randint(0, minutes_back * 60))
        rows.append(dirty(make_txn(ts)))
    # ~1% exact duplicates (same txn_id sent twice)
    rows += random.sample(rows, k=max(1, n_rows // 100))
    random.shuffle(rows)

    fname = f"{LANDING}/batch_{now.strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:6]}.json"
    dbutils.fs.put(fname, "\n".join(json.dumps(r) for r in rows), overwrite=True)
    return fname, len(rows)

# COMMAND ----------

# Generate 15 batch files to start. Re-run this cell any time to "stream" in more data.
for _ in range(15):
    path, n = write_batch(n_rows=2000,minutes_back=60*24*30)
    print(f"wrote {n} rows -> {path}")

# COMMAND ----------

# Sanity check: read the files back
df = spark.read.json(LANDING)
print("total rows:", df.count())
df.printSchema()
display(df.limit(10))