# Databricks notebook source
# MAGIC %md
# MAGIC
# MAGIC # 01_silver_pms_incremental
# MAGIC
# MAGIC ## Purpose
# MAGIC Incrementally load PMS reservation data from Bronze to Silver using Delta Lake MERGE.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Source
# MAGIC
# MAGIC | Layer | Path | Format |
# MAGIC |---------|------|---------|
# MAGIC | Bronze | `bronze/pms/YYYY-MM-DD/*.json` | Multi-line JSON |
# MAGIC | Silver | `silver_pms` | Delta Table |
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Incremental Strategy
# MAGIC
# MAGIC - **Incremental Column:** `Updated_time_utc`
# MAGIC - **Merge Key:** `reservation_no`
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Notebook Flow
# MAGIC
# MAGIC 1. Read Bronze JSON
# MAGIC 2. Create Raw View (`vw_bronze_pms_raw`)
# MAGIC 3. Create Stage View (`vw_pms_silver_stage`)
# MAGIC 4. Perform Data Quality Checks
# MAGIC 5. Incrementally MERGE into Delta Table
# MAGIC 6. Capture Audit Metrics
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Architecture
# MAGIC
# MAGIC ```text
# MAGIC ADF
# MAGIC  ↓
# MAGIC Landing
# MAGIC  ↓
# MAGIC Bronze JSON
# MAGIC  ↓
# MAGIC Databricks Notebook
# MAGIC  ↓
# MAGIC vw_bronze_pms_raw
# MAGIC  ↓
# MAGIC vw_pms_silver_stage
# MAGIC  ↓
# MAGIC Delta MERGE
# MAGIC  ↓
# MAGIC silver_pms
# MAGIC ```
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Data Quality Checks
# MAGIC
# MAGIC - Row count validation
# MAGIC - Duplicate reservation detection
# MAGIC - Null reservation number check
# MAGIC - Null Updated_time_utc check
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Audit Metrics
# MAGIC
# MAGIC - Total row count
# MAGIC - Latest Updated_time_utc
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Security
# MAGIC
# MAGIC - Unity Catalog
# MAGIC - Managed Identity
# MAGIC - Storage Credential
# MAGIC - External Location
# MAGIC
# MAGIC No secrets are hardcoded.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Target Table
# MAGIC
# MAGIC `dbw_strawberry_bi_dev.default.silver_pms`
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC

# COMMAND ----------


dbutils.widgets.text("process_date", "2026-06-13")

process_date = dbutils.widgets.get("process_date")

print(f"Process date = {process_date}")

# COMMAND ----------


base_path = "/Volumes/dbw_strawberry_bi_dev/default/strawberry_volume"

bronze_pms_path = f"{base_path}/bronze/pms/{process_date}/"

df_bronze = (
    spark.read
    .option("multiLine", "true")
    .json(bronze_pms_path)
)

df_bronze.createOrReplaceTempView("vw_bronze_pms_raw")

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMP VIEW vw_pms_silver_stage AS
# MAGIC SELECT
# MAGIC   ID AS reservation_id,
# MAGIC   Reservation_no AS reservation_no,
# MAGIC   Hotel_id AS hotel_id,
# MAGIC   Member_id AS member_id,
# MAGIC   CAST(Reservation_date AS DATE) AS reservation_date,
# MAGIC   CAST(Booking_start_date AS DATE) AS booking_start_date,
# MAGIC   CAST(Booking_end_date AS DATE) AS booking_end_date,
# MAGIC   Status AS status,
# MAGIC   Room_Rate AS room_rate,
# MAGIC   Total_amount AS total_amount,
# MAGIC   CAST(Updated_time_utc AS TIMESTAMP) AS updated_time_utc,
# MAGIC   current_timestamp() AS load_timestamp,
# MAGIC   '${process_date}' ingestion_date
# MAGIC FROM vw_bronze_pms_raw;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC --SELECT * FROM vw_pms_silver_stage;

# COMMAND ----------


dq = spark.sql("""
SELECT
  COUNT(*) total_rows,
  COUNT(DISTINCT reservation_no) distinct_reservations,
  SUM(CASE WHEN reservation_no IS NULL THEN 1 ELSE 0 END) null_reservation_no
FROM vw_pms_silver_stage
""").collect()[0]

if dq["null_reservation_no"] > 0:
    raise Exception("Data quality failed: reservation_no has null values")

if dq["total_rows"] != dq["distinct_reservations"]:
    raise Exception("Data quality failed: duplicate reservation_no found")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Silver target table if required

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS dbw_strawberry_bi_dev.default.silver_pms
# MAGIC (
# MAGIC     reservation_id BIGINT,
# MAGIC     reservation_no STRING,
# MAGIC     hotel_id STRING,
# MAGIC     member_id BIGINT,
# MAGIC     reservation_date DATE,
# MAGIC     booking_start_date DATE,
# MAGIC     booking_end_date DATE,
# MAGIC     status STRING,
# MAGIC     room_rate DOUBLE,
# MAGIC     total_amount DOUBLE,
# MAGIC     updated_time_utc TIMESTAMP,
# MAGIC     load_timestamp TIMESTAMP,
# MAGIC     ingestion_date STRING
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC MERGE INTO dbw_strawberry_bi_dev.default.silver_pms target
# MAGIC USING vw_pms_silver_stage source
# MAGIC ON target.reservation_no = source.reservation_no
# MAGIC
# MAGIC WHEN MATCHED
# MAGIC AND source.updated_time_utc > target.updated_time_utc
# MAGIC THEN UPDATE SET *
# MAGIC
# MAGIC WHEN NOT MATCHED
# MAGIC THEN INSERT *;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC COUNT(*) row_count,
# MAGIC MAX(updated_time_utc) max_updated_time
# MAGIC FROM dbw_strawberry_bi_dev.default.silver_pms;

# COMMAND ----------

try:

    # notebook code

    dbutils.notebook.exit("SUCCESS")

except Exception as e:

    dbutils.notebook.exit(f"FAILED : {str(e)}")