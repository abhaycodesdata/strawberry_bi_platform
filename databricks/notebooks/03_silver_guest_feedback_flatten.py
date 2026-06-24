# Databricks notebook source
# MAGIC %md
# MAGIC # 03_silver_guest_feedback_flatten
# MAGIC
# MAGIC ## Purpose
# MAGIC Flatten dynamic guest survey JSON data from Bronze into a Silver table.
# MAGIC
# MAGIC The survey source has fixed metadata columns and dynamic question/answer columns like:
# MAGIC
# MAGIC - Question_1, Answer_1
# MAGIC - Question_2, Answer_2
# MAGIC - Question_n, Answer_n
# MAGIC
# MAGIC This notebook converts the wide dynamic structure into a long analyzable structure.

# COMMAND ----------


dbutils.widgets.text("process_date", "2026-06-18")

process_date = dbutils.widgets.get("process_date")

print(f"Process date = {process_date}")

# COMMAND ----------


base_path = "/Volumes/dbw_strawberry_bi_dev/default/strawberry_volume"

bronze_survey_path = f"{base_path}/bronze/guest_feedback/{process_date}/"

df_bronze = (
    spark.read
    .option("multiLine", "true")
    .json(bronze_survey_path)
)

df_bronze.createOrReplaceTempView("vw_bronze_guest_feedback_raw")

display(df_bronze)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE OR REPLACE TEMP VIEW vw_guest_feedback_silver_stage AS
# MAGIC WITH raw_map AS (
# MAGIC     SELECT
# MAGIC         CAST(`ID` AS STRING) AS feedback_id,
# MAGIC         CAST(`Member_id` AS STRING) AS member_id,
# MAGIC         CAST(`Is_anonymous` AS BOOLEAN) AS is_anonymous,
# MAGIC         CAST(`Submitted_on` AS TIMESTAMP) AS submitted_on,
# MAGIC         CAST(`Reservation_no` AS STRING) AS reservation_no,
# MAGIC
# MAGIC         -- Convert full row into key-value map so Question_n columns can be detected dynamically
# MAGIC         FROM_JSON(TO_JSON(STRUCT(*)), 'MAP<STRING,STRING>') AS kv
# MAGIC     FROM vw_bronze_guest_feedback_raw
# MAGIC ),
# MAGIC
# MAGIC flattened_questions AS (
# MAGIC     SELECT
# MAGIC         feedback_id,
# MAGIC         member_id,
# MAGIC         is_anonymous,
# MAGIC         submitted_on,
# MAGIC         reservation_no,
# MAGIC
# MAGIC         CAST(REGEXP_EXTRACT(field_name, '^Question_([0-9]+)$', 1) AS INT) AS question_no,
# MAGIC         TRIM(field_value) AS question,
# MAGIC
# MAGIC         TRIM(
# MAGIC             kv[CONCAT('Answer_', REGEXP_EXTRACT(field_name, '^Question_([0-9]+)$', 1))]
# MAGIC         ) AS answer
# MAGIC
# MAGIC     FROM raw_map
# MAGIC     LATERAL VIEW EXPLODE(kv) exploded_table AS field_name, field_value
# MAGIC     WHERE field_name RLIKE '^Question_[0-9]+$'
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     feedback_id,
# MAGIC     member_id,
# MAGIC     is_anonymous,
# MAGIC     submitted_on,
# MAGIC     reservation_no,
# MAGIC     question_no,
# MAGIC     question,
# MAGIC     answer,
# MAGIC
# MAGIC     -- Useful for low-score / detractor logic later
# MAGIC     TRY_CAST(answer AS DOUBLE) AS answer_score,
# MAGIC
# MAGIC     CAST('${process_date}' AS DATE) AS process_date,
# MAGIC     current_timestamp() AS load_time_utc
# MAGIC FROM flattened_questions
# MAGIC WHERE question IS NOT NULL
# MAGIC   AND question <> '';

# COMMAND ----------


dq = spark.sql("""
SELECT
  COUNT(*) AS total_rows,
  COUNT(DISTINCT feedback_id) AS distinct_feedbacks,
  COUNT(DISTINCT CONCAT(feedback_id, '-', question_no)) AS distinct_feedback_questions,
  SUM(CASE WHEN feedback_id IS NULL THEN 1 ELSE 0 END) AS null_feedback_id,
  SUM(CASE WHEN question IS NULL THEN 1 ELSE 0 END) AS null_question
FROM vw_guest_feedback_silver_stage
""").collect()[0]

if dq["null_feedback_id"] > 0:
    raise Exception("Data quality failed: feedback_id has null values")

if dq["null_question"] > 0:
    raise Exception("Data quality failed: question has null values")

if dq["total_rows"] != dq["distinct_feedback_questions"]:
    raise Exception("Data quality failed: duplicate feedback_id + question_no found")

print("Data quality checks passed")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Silver target table if required

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS dbw_strawberry_bi_dev.default.silver_guest_feedback_flatten
# MAGIC (
# MAGIC     feedback_id STRING,
# MAGIC     member_id STRING,
# MAGIC     is_anonymous BOOLEAN,
# MAGIC     submitted_on TIMESTAMP,
# MAGIC     reservation_no STRING,
# MAGIC     question_no INT,
# MAGIC     question STRING,
# MAGIC     answer STRING,
# MAGIC     process_date DATE,
# MAGIC     load_time_utc TIMESTAMP
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC DELETE FROM dbw_strawberry_bi_dev.default.silver_guest_feedback_flatten
# MAGIC WHERE process_date = '${process_date}';

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC INSERT INTO dbw_strawberry_bi_dev.default.silver_guest_feedback_flatten
# MAGIC SELECT
# MAGIC     feedback_id,
# MAGIC     member_id,
# MAGIC     is_anonymous,
# MAGIC     submitted_on,
# MAGIC     reservation_no,
# MAGIC     question_no,
# MAGIC     question,
# MAGIC     answer,
# MAGIC     process_date,
# MAGIC     load_time_utc
# MAGIC FROM vw_guest_feedback_silver_stage;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC FROM dbw_strawberry_bi_dev.default.silver_guest_feedback_flatten
# MAGIC WHERE process_date = '${process_date}'
# MAGIC ORDER BY feedback_id, question_no;