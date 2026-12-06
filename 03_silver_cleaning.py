# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Phase 3: Silver layer (clean + validate + dedupe)
# MAGIC Bronze = raw copy. Silver = trusted data.
# MAGIC Good rows go to `silver_upi_txns`. Bad rows go to `quarantine_upi_txns` with a reason.
# MAGIC Nothing is silently thrown away.

# COMMAND ----------

from pyspark.sql import functions as F, Window

CATALOG = "workspace"
SCHEMA = "payments"
BRONZE = f"{CATALOG}.{SCHEMA}.bronze_upi_txns"
SILVER = f"{CATALOG}.{SCHEMA}.silver_upi_txns"
QUARANTINE = f"{CATALOG}.{SCHEMA}.quarantine_upi_txns"

bronze = spark.table(BRONZE)
print("bronze rows:", bronze.count())

# COMMAND ----------

# STEP 1: tidy up values (fix case/spaces, turn the timestamp text into a real timestamp)
# try_to_timestamp gives NULL instead of crashing when the text is garbage.
step1 = (
    bronze
    .withColumn("status_clean", F.upper(F.trim("status")))
    .withColumn("event_ts_parsed", F.expr("try_to_timestamp(event_ts, 'yyyy-MM-dd HH:mm:ss')"))
)

# COMMAND ----------

# STEP 2: write the rules. Each broken rule adds a reason label to the row.
# concat_ws skips NULLs, so a clean row ends up with an empty string.
VALID_STATUS = ["SUCCESS", "FAILED", "PENDING"]

reject_reason = F.concat_ws(
    ",",
    F.when(F.col("amount").isNull(), F.lit("amount_missing")),
    F.when(F.col("amount") <= 0, F.lit("amount_not_positive")),
    F.when(F.col("payer_vpa").isNull(), F.lit("payer_missing")),
    F.when(F.col("event_ts_parsed").isNull(), F.lit("bad_timestamp")),
    F.when(F.col("status_clean").isNull() | ~F.col("status_clean").isin(VALID_STATUS), F.lit("bad_status")),
)

step2 = step1.withColumn("reject_reason", reject_reason)

good = step2.filter(F.col("reject_reason") == "")
bad = step2.filter(F.col("reject_reason") != "")

# COMMAND ----------

# STEP 3: remove duplicates. Same txn_id twice -> keep the most recently loaded copy.
w = Window.partitionBy("txn_id").orderBy(F.col("_ingest_ts").desc())

good_dedup = (
    good
    .withColumn("rn", F.row_number().over(w))
    .filter("rn = 1")
    .drop("rn")
)

# COMMAND ----------

# STEP 4: shape the final Silver columns with proper types
silver_df = good_dedup.select(
    "txn_id",
    F.col("event_ts_parsed").alias("event_ts"),
    F.to_date("event_ts_parsed").alias("event_date"),
    "payer_vpa",
    "payee_vpa",
    "merchant_category",
    F.col("amount").cast("decimal(12,2)").alias("amount"),
    F.col("status_clean").alias("status"),
    "failure_reason",
    "bank",
    "city",
    "device_type",
    "_ingest_ts",
    "_source_file",
)

# COMMAND ----------

# STEP 5: save Silver using MERGE (upsert).
# MERGE means: if txn_id already exists -> update it, else -> insert it.
# So re-running this notebook never creates duplicates (this is called "idempotent").
if not spark.catalog.tableExists(SILVER):
    silver_df.limit(0).write.format("delta").saveAsTable(SILVER)

silver_df.createOrReplaceTempView("silver_updates")

spark.sql(f"""
    MERGE INTO {SILVER} AS t
    USING silver_updates AS s
    ON t.txn_id = s.txn_id
    WHEN MATCHED THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
""")

# COMMAND ----------

# STEP 6: save the rejected rows to quarantine, with the reason.
# We rebuild this from all of Bronze each run, so overwrite is correct here.
(
    bad.select(*bronze.columns, "reject_reason")
    .write.mode("overwrite")
    .option("overwriteSchema", "true")
    .format("delta")
    .saveAsTable(QUARANTINE)
)

# COMMAND ----------

# CHECK 1: reconciliation. Every Bronze row must be accounted for.
n_bronze = bronze.count()
n_bad = bad.count()
n_good = good.count()
n_dupes_removed = n_good - good_dedup.count()
n_silver = spark.table(SILVER).count()

print(f"bronze rows            : {n_bronze}")
print(f"  rejected (quarantine): {n_bad}")
print(f"  good rows            : {n_good}")
print(f"  duplicates removed   : {n_dupes_removed}")
print(f"silver rows            : {n_silver}")
print("reconciles?            :", n_bronze == n_bad + n_good, "and", n_silver == n_good - n_dupes_removed)

# COMMAND ----------

assert n_bronze == n_bad + n_good, "Silver reconciliation failed: bronze != rejected + good"
assert n_silver == n_good - n_dupes_removed, "Silver reconciliation failed: silver count mismatch"

# COMMAND ----------

# CHECK 2: why were rows rejected?
display(spark.sql(f"""
    SELECT reject_reason, COUNT(*) AS rows
    FROM {QUARANTINE}
    GROUP BY reject_reason
    ORDER BY rows DESC
"""))

# COMMAND ----------

# CHECK 3: peek at Silver and prove there are no duplicate txn_ids
display(spark.sql(f"SELECT * FROM {SILVER} LIMIT 10"))
display(spark.sql(f"SELECT COUNT(*) - COUNT(DISTINCT txn_id) AS duplicate_txn_ids FROM {SILVER}"))