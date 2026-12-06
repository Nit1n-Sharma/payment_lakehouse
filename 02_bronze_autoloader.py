# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Phase 2: Bronze layer with Auto Loader
# MAGIC Reads the raw JSON files from the Volume and saves them, untouched, into a Delta table.
# MAGIC Bronze rule: keep the data exactly as it arrived. Only add audit columns.

# COMMAND ----------

from pyspark.sql import functions as F

CATALOG = "workspace"
SCHEMA = "payments"
LANDING = f"/Volumes/{CATALOG}/{SCHEMA}/raw/upi_txns"          # where raw files live
CHECKPOINT = f"/Volumes/{CATALOG}/{SCHEMA}/raw/_chk/bronze"    # Auto Loader's memory of what it already read
SCHEMA_LOC = f"/Volumes/{CATALOG}/{SCHEMA}/raw/_schema/bronze" # where it stores the inferred schema
BRONZE_TABLE = f"{CATALOG}.{SCHEMA}.bronze_upi_txns"

# COMMAND ----------

# Read: Auto Loader (format "cloudFiles") only picks up NEW files each time it runs.
raw_stream = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", SCHEMA_LOC)
    .option("cloudFiles.inferColumnTypes", "true")
    .load(LANDING)
)

# Add audit columns: when we loaded it, and which file it came from.
bronze_stream = (
    raw_stream
    .withColumn("_ingest_ts", F.current_timestamp())
    .withColumn("_source_file", F.col("_metadata.file_path"))
)

# COMMAND ----------

# Write: availableNow = "process everything new, then stop". Works on serverless.
query = (
    bronze_stream.writeStream
    .format("delta")
    .option("checkpointLocation", CHECKPOINT)
    .trigger(availableNow=True)
    .toTable(BRONZE_TABLE)
)
query.awaitTermination()
print("Bronze load finished")

# COMMAND ----------

# Check 1: how many rows landed?
spark.sql(f"SELECT COUNT(*) AS bronze_rows FROM {BRONZE_TABLE}").show()

# COMMAND ----------

# Check 2: look at the table, including audit columns
display(spark.sql(f"SELECT * FROM {BRONZE_TABLE} LIMIT 10"))

# COMMAND ----------

# Check 3: how many rows came from each file? (proves we tracked the source)
display(spark.sql(f"""
    SELECT _source_file, COUNT(*) AS rows_in_file
    FROM {BRONZE_TABLE}
    GROUP BY _source_file
    ORDER BY _source_file
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Incremental test (do this after the first run works)
# MAGIC 1. Go back to the Phase 1 notebook and run the "write 5 batch files" cell once more.
# MAGIC 2. Come back here and re-run ONLY the write cell (the `availableNow` one).
# MAGIC 3. Re-run Check 1. The count should grow by the new files only. No file is read twice.