# Databricks notebook source
# MAGIC %md
# MAGIC # 02_silver_membership_snapshot
# MAGIC
# MAGIC ## Purpose
# MAGIC Load daily Membership CSV snapshot from Bronze to Silver using SCD Type 2.
# MAGIC
# MAGIC ## Source
# MAGIC bronze/membership/{process_date}/
# MAGIC
# MAGIC ## Target
# MAGIC default.silver_membership
# MAGIC
# MAGIC ## Load Type
# MAGIC Daily full snapshot
# MAGIC
# MAGIC ## Business Requirement
# MAGIC Track member loyalty Status changes over time for point-in-time analysis.

# COMMAND ----------

dbutils.widgets.text("process_date", "2026-06-13")

process_date = dbutils.widgets.get("process_date")

print(f"Process date = {process_date}")

# COMMAND ----------


base_path = "/Volumes/dbw_strawberry_bi_dev/default/strawberry_volume"

bronze_membership_path = f"{base_path}/bronze/membership/{process_date}/"

df_bronze = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv(bronze_membership_path)
)

df_bronze.createOrReplaceTempView("vw_bronze_membership_raw")

display(df_bronze)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE OR REPLACE TEMP VIEW vw_membership_silver_stage AS
# MAGIC SELECT
# MAGIC     CAST(ID AS BIGINT) AS member_id,
# MAGIC     TRIM(First_name) AS first_name,
# MAGIC     TRIM(Last_name) AS last_name,
# MAGIC     TRIM(Status) AS loyalty_status,
# MAGIC     CAST(IS_ACTIVE AS BOOLEAN) AS is_active,
# MAGIC     TO_DATE('${process_date}') AS snapshot_date,
# MAGIC     CURRENT_TIMESTAMP() AS load_time_utc
# MAGIC FROM vw_bronze_membership_raw;

# COMMAND ----------

dq = spark.sql("""
SELECT
  COUNT(*) total_rows,
  COUNT(DISTINCT member_id) distinct_members,
  SUM(CASE WHEN member_id IS NULL THEN 1 ELSE 0 END) null_member_id
FROM vw_membership_silver_stage
""").collect()[0]

if dq["null_member_id"] > 0:
    raise Exception("Data quality failed: member_id has null values")

if dq["total_rows"] != dq["distinct_members"]:
    raise Exception("Data quality failed: duplicate member_id found")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Silver target table if required

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS dbw_strawberry_bi_dev.default.silver_membership
# MAGIC (
# MAGIC     member_id BIGINT,
# MAGIC     first_name STRING,
# MAGIC     last_name STRING,
# MAGIC     loyalty_status STRING,
# MAGIC     is_active BOOLEAN,
# MAGIC     valid_from DATE,
# MAGIC     valid_to DATE,
# MAGIC     is_current BOOLEAN,
# MAGIC     load_time_utc TIMESTAMP
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC MERGE INTO dbw_strawberry_bi_dev.default.silver_membership AS target
# MAGIC USING vw_membership_silver_stage AS source
# MAGIC ON target.member_id = source.member_id
# MAGIC AND target.is_current = true
# MAGIC
# MAGIC WHEN MATCHED AND (
# MAGIC        target.first_name <> source.first_name
# MAGIC     OR target.last_name <> source.last_name
# MAGIC     OR target.loyalty_status <> source.loyalty_status
# MAGIC     OR target.is_active <> source.is_active
# MAGIC )
# MAGIC THEN UPDATE SET
# MAGIC     target.valid_to = DATE_SUB(source.snapshot_date, 1),
# MAGIC     target.is_current = false;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC INSERT INTO dbw_strawberry_bi_dev.default.silver_membership
# MAGIC SELECT
# MAGIC     source.member_id,
# MAGIC     source.first_name,
# MAGIC     source.last_name,
# MAGIC     source.loyalty_status,
# MAGIC     source.is_active,
# MAGIC     source.snapshot_date AS valid_from,
# MAGIC     DATE('9999-12-31') AS valid_to,
# MAGIC     true AS is_current,
# MAGIC     source.load_time_utc
# MAGIC FROM vw_membership_silver_stage source
# MAGIC LEFT JOIN dbw_strawberry_bi_dev.default.silver_membership target
# MAGIC     ON source.member_id = target.member_id
# MAGIC    AND target.is_current = true
# MAGIC WHERE target.member_id IS NULL;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC FROM dbw_strawberry_bi_dev.default.silver_membership
# MAGIC ORDER BY member_id, valid_from;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     member_id,
# MAGIC     COUNT(*) AS current_record_count
# MAGIC FROM dbw_strawberry_bi_dev.default.silver_membership
# MAGIC WHERE is_current = true
# MAGIC GROUP BY member_id
# MAGIC HAVING COUNT(*) > 1;