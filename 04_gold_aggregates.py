# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Phase 4: Gold layer (business-ready tables)
# MAGIC Silver = clean rows. Gold = small summary tables that answer business questions.
# MAGIC Gold is rebuilt fully from Silver each run (it is small, so full refresh is the simplest safe choice).
# MAGIC These tables are what the AI agent will query in Phase 5.

# COMMAND ----------

CATALOG = "workspace"
SCHEMA = "payments"
P = f"{CATALOG}.{SCHEMA}"
SILVER = f"{P}.silver_upi_txns"

# COMMAND ----------

# GOLD 1: one row per day. "How are payments doing each day?"
spark.sql(f"""
CREATE OR REPLACE TABLE {P}.gold_daily_summary AS
SELECT
  event_date,
  COUNT(*)                                             AS total_txns,
  COUNT_IF(status = 'SUCCESS')                         AS success_txns,
  COUNT_IF(status = 'FAILED')                          AS failed_txns,
  COUNT_IF(status = 'PENDING')                         AS pending_txns,
  ROUND(COUNT_IF(status = 'SUCCESS') / COUNT(*), 4)    AS success_rate,
  CAST(SUM(CASE WHEN status = 'SUCCESS' THEN amount ELSE 0 END) AS DECIMAL(18,2)) AS success_amount,
  CAST(AVG(CASE WHEN status = 'SUCCESS' THEN amount END) AS DECIMAL(12,2))        AS avg_success_amount
FROM {SILVER}
GROUP BY event_date
""")

# COMMAND ----------

# GOLD 2: one row per day per merchant category. "What are people paying for?"
spark.sql(f"""
CREATE OR REPLACE TABLE {P}.gold_category_summary AS
SELECT
  event_date,
  merchant_category,
  COUNT(*)                     AS total_txns,
  COUNT_IF(status = 'SUCCESS') AS success_txns,
  CAST(SUM(CASE WHEN status = 'SUCCESS' THEN amount ELSE 0 END) AS DECIMAL(18,2)) AS success_amount
FROM {SILVER}
GROUP BY event_date, merchant_category
""")

# COMMAND ----------

# GOLD 3: one row per bank. "Which bank has the most failures?"
spark.sql(f"""
CREATE OR REPLACE TABLE {P}.gold_bank_performance AS
SELECT
  bank,
  COUNT(*)                                          AS total_txns,
  COUNT_IF(status = 'FAILED')                       AS failed_txns,
  ROUND(COUNT_IF(status = 'FAILED') / COUNT(*), 4)  AS failure_rate,
  CAST(SUM(CASE WHEN status = 'SUCCESS' THEN amount ELSE 0 END) AS DECIMAL(18,2)) AS success_amount
FROM {SILVER}
GROUP BY bank
""")

# COMMAND ----------

# GOLD 4: failures by bank and reason. "Why are payments failing?"
spark.sql(f"""
CREATE OR REPLACE TABLE {P}.gold_failure_reasons AS
SELECT
  bank,
  failure_reason,
  COUNT(*) AS failed_txns
FROM {SILVER}
WHERE status = 'FAILED'
GROUP BY bank, failure_reason
""")

# COMMAND ----------

# Descriptions on the tables. Not decoration: the AI agent in Phase 5 reads these
# to understand what each table means.
comments = {
    "gold_daily_summary": "Daily UPI payment totals: transaction counts by status, success rate and amounts. One row per day (UTC).",
    "gold_category_summary": "Daily UPI payments per merchant category (grocery, food, fuel...). Amounts are in INR and only count SUCCESS txns.",
    "gold_bank_performance": "Per-bank totals, failure counts and failure rate across all days.",
    "gold_failure_reasons": "Count of FAILED payments by bank and failure reason (insufficient_funds, bank_timeout, wrong_pin, limit_exceeded).",
}
for table, text in comments.items():
    spark.sql(f"COMMENT ON TABLE {P}.{table} IS '{text}'")

# COMMAND ----------

# CHECK 1: Gold must add up to Silver. If not, something is wrong.
silver_rows = spark.table(SILVER).count()
gold_rows = spark.sql(f"SELECT SUM(total_txns) AS n FROM {P}.gold_daily_summary").first()["n"]
silver_amt = spark.sql(f"SELECT SUM(amount) AS a FROM {SILVER} WHERE status = 'SUCCESS'").first()["a"]
gold_amt = spark.sql(f"SELECT SUM(success_amount) AS a FROM {P}.gold_daily_summary").first()["a"]

print("silver rows           :", silver_rows)
print("gold daily total_txns :", gold_rows)
print("silver success amount :", silver_amt)
print("gold success amount   :", gold_amt)
print("rows match?           :", silver_rows == gold_rows)
print("amount match?         :", silver_amt == gold_amt)

# COMMAND ----------

assert silver_rows == gold_rows, "Gold rows do not match Silver"
assert silver_amt == gold_amt, "Gold amount does not match Silver"

# COMMAND ----------

# CHECK 2: look at the Gold tables
display(spark.sql(f"SELECT * FROM {P}.gold_daily_summary ORDER BY event_date"))
display(spark.sql(f"SELECT * FROM {P}.gold_bank_performance ORDER BY failure_rate DESC"))
display(spark.sql(f"SELECT * FROM {P}.gold_failure_reasons ORDER BY failed_txns DESC LIMIT 10"))

# COMMAND ----------

display(spark.sql("""
  SELECT MIN(total_txns) AS min_day, MAX(total_txns) AS max_day, COUNT(*) AS days
  FROM workspace.payments.gold_daily_summary
"""))