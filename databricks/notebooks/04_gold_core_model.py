# Databricks notebook source
# MAGIC %md
# MAGIC
# MAGIC # 04_gold_core_model
# MAGIC
# MAGIC ## Purpose
# MAGIC
# MAGIC Create the simplified Gold core data model from Silver tables.
# MAGIC
# MAGIC This notebook creates:
# MAGIC
# MAGIC 1. `gold_dim_member`
# MAGIC 2. `gold_dim_hotel`
# MAGIC 3. `gold_dim_survey_question`
# MAGIC 4. `gold_fact_reservation`
# MAGIC 5. `gold_fact_guest_feedback_answer`
# MAGIC
# MAGIC Silver already handles the complex source-specific logic:
# MAGIC
# MAGIC - PMS incremental merge
# MAGIC - Membership SCD2 history
# MAGIC - Guest feedback flattening
# MAGIC
# MAGIC The Gold layer is business-ready and will be used by:
# MAGIC
# MAGIC `05_gold_business_marts_delivery`

# COMMAND ----------


dbutils.widgets.text("process_date", "2026-06-18")

process_date = dbutils.widgets.get("process_date")

print(f"Process date = {process_date}")
print("Gold core tables will be rebuilt from full Silver tables.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Gold Dimension - Member
# MAGIC
# MAGIC Source: `silver_membership`
# MAGIC
# MAGIC Purpose: Preserve member status history for point-in-time analysis.

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE OR REPLACE TABLE dbw_strawberry_bi_dev.default.gold_dim_member AS
# MAGIC
# MAGIC SELECT
# MAGIC     sha2(
# MAGIC         concat_ws('|', CAST(member_id AS STRING), CAST(valid_from AS STRING)),
# MAGIC         256
# MAGIC     ) AS member_sk,
# MAGIC
# MAGIC     CAST(member_id AS STRING) AS member_id,
# MAGIC     first_name,
# MAGIC     last_name,
# MAGIC     loyalty_status,
# MAGIC     CAST(is_active AS BOOLEAN) AS is_active,
# MAGIC     CAST(valid_from AS DATE) AS valid_from,
# MAGIC     CAST(valid_to AS DATE) AS valid_to,
# MAGIC     CAST(is_current AS BOOLEAN) AS is_current,
# MAGIC     current_timestamp() AS load_time_utc
# MAGIC
# MAGIC FROM dbw_strawberry_bi_dev.default.silver_membership;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Gold Dimension - Hotel
# MAGIC
# MAGIC Source: `silver_pms`
# MAGIC
# MAGIC Purpose: Create a simple hotel dimension from available PMS hotel IDs.

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE OR REPLACE TABLE dbw_strawberry_bi_dev.default.gold_dim_hotel AS
# MAGIC
# MAGIC SELECT DISTINCT
# MAGIC     sha2(CAST(hotel_id AS STRING), 256) AS hotel_sk,
# MAGIC     CAST(hotel_id AS STRING) AS hotel_id,
# MAGIC     CAST(NULL AS STRING) AS hotel_name,
# MAGIC     current_timestamp() AS load_time_utc
# MAGIC
# MAGIC FROM dbw_strawberry_bi_dev.default.silver_pms
# MAGIC
# MAGIC WHERE hotel_id IS NOT NULL;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Gold Dimension - Survey Question
# MAGIC
# MAGIC Source: `silver_guest_feedback_flatten`
# MAGIC
# MAGIC Purpose: Normalize dynamic survey questions into a reusable question dimension.
# MAGIC
# MAGIC This avoids creating fixed columns like `Question_1`, `Question_2`, etc.

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE OR REPLACE TABLE dbw_strawberry_bi_dev.default.gold_dim_survey_question AS
# MAGIC
# MAGIC SELECT DISTINCT
# MAGIC     sha2(lower(trim(question)), 256) AS question_sk,
# MAGIC     question AS question_text,
# MAGIC     lower(trim(question)) AS normalized_question,
# MAGIC
# MAGIC     CASE
# MAGIC         WHEN lower(question) LIKE '%recommend%' THEN 'NPS'
# MAGIC         WHEN lower(question) LIKE '%clean%' THEN 'Cleanliness'
# MAGIC         WHEN lower(question) LIKE '%room%' THEN 'Room'
# MAGIC         WHEN lower(question) LIKE '%staff%'
# MAGIC           OR lower(question) LIKE '%service%' THEN 'Service'
# MAGIC         ELSE 'Other'
# MAGIC     END AS question_category,
# MAGIC
# MAGIC     CASE
# MAGIC         WHEN lower(question) LIKE '%recommend%' THEN 'recommendation_score'
# MAGIC         WHEN lower(question) LIKE '%clean%' THEN 'cleanliness_score'
# MAGIC         WHEN lower(question) LIKE '%room%' THEN 'room_score'
# MAGIC         WHEN lower(question) LIKE '%staff%'
# MAGIC           OR lower(question) LIKE '%service%' THEN 'service_score'
# MAGIC         ELSE 'other_feedback_score'
# MAGIC     END AS metric_name,
# MAGIC
# MAGIC     current_timestamp() AS load_time_utc
# MAGIC
# MAGIC FROM dbw_strawberry_bi_dev.default.silver_guest_feedback_flatten
# MAGIC
# MAGIC WHERE question IS NOT NULL;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Gold Fact - Reservation
# MAGIC
# MAGIC Source: `silver_pms`
# MAGIC
# MAGIC Grain: One row per reservation.
# MAGIC
# MAGIC Purpose: Business-ready reservation and revenue fact.
# MAGIC
# MAGIC The member join is point-in-time using `reservation_date` between `valid_from` and `valid_to`.

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE OR REPLACE TABLE dbw_strawberry_bi_dev.default.gold_fact_reservation AS
# MAGIC
# MAGIC SELECT
# MAGIC     sha2(CAST(p.reservation_no AS STRING), 256) AS reservation_sk,
# MAGIC     CAST(p.reservation_no AS STRING) AS reservation_no,
# MAGIC
# MAGIC     m.member_sk,
# MAGIC     CAST(p.member_id AS STRING) AS member_id,
# MAGIC
# MAGIC     h.hotel_sk,
# MAGIC     CAST(p.hotel_id AS STRING) AS hotel_id,
# MAGIC
# MAGIC     CAST(p.reservation_date AS DATE) AS reservation_date,
# MAGIC     CAST(p.booking_start_date AS DATE) AS booking_start_date,
# MAGIC     CAST(p.booking_end_date AS DATE) AS booking_end_date,
# MAGIC
# MAGIC     p.status,
# MAGIC     CAST(p.room_rate AS DECIMAL(10,2)) AS room_rate,
# MAGIC     CAST(p.total_amount AS DECIMAL(10,2)) AS total_amount,
# MAGIC
# MAGIC     CAST(p.updated_time_utc AS TIMESTAMP) AS updated_time_utc,
# MAGIC     CAST(p.ingestion_date AS DATE) AS ingestion_date,
# MAGIC     current_timestamp() AS load_time_utc
# MAGIC
# MAGIC FROM dbw_strawberry_bi_dev.default.silver_pms p
# MAGIC
# MAGIC LEFT JOIN dbw_strawberry_bi_dev.default.gold_dim_member m
# MAGIC     ON CAST(p.member_id AS STRING) = m.member_id
# MAGIC    AND CAST(p.reservation_date AS DATE) BETWEEN m.valid_from AND m.valid_to
# MAGIC
# MAGIC LEFT JOIN dbw_strawberry_bi_dev.default.gold_dim_hotel h
# MAGIC     ON CAST(p.hotel_id AS STRING) = h.hotel_id;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Gold Fact - Guest Feedback Answer
# MAGIC
# MAGIC Source: `silver_guest_feedback_flatten`
# MAGIC
# MAGIC Grain: One row per feedback answer per question.
# MAGIC
# MAGIC Purpose: Flexible survey analytics for dynamic questions.
# MAGIC
# MAGIC The member join is point-in-time using `submitted_on` between `valid_from` and `valid_to`.

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE OR REPLACE TABLE dbw_strawberry_bi_dev.default.gold_fact_guest_feedback_answer AS
# MAGIC
# MAGIC SELECT
# MAGIC     sha2(
# MAGIC         concat_ws('|', CAST(f.feedback_id AS STRING), CAST(f.question_no AS STRING)),
# MAGIC         256
# MAGIC     ) AS feedback_answer_sk,
# MAGIC
# MAGIC     CAST(f.feedback_id AS STRING) AS feedback_id,
# MAGIC     CAST(f.question_no AS INT) AS question_no,
# MAGIC
# MAGIC     m.member_sk,
# MAGIC     CAST(f.member_id AS STRING) AS member_id,
# MAGIC
# MAGIC     r.reservation_sk,
# MAGIC     CAST(f.reservation_no AS STRING) AS reservation_no,
# MAGIC
# MAGIC     q.question_sk,
# MAGIC     f.question,
# MAGIC
# MAGIC     CAST(f.answer AS STRING) AS answer_text,
# MAGIC     TRY_CAST(f.answer AS DECIMAL(10,2)) AS answer_score,
# MAGIC
# MAGIC     CAST(f.submitted_on AS DATE) AS submitted_date,
# MAGIC     CAST(f.submitted_on AS TIMESTAMP) AS submitted_on,
# MAGIC     CAST(f.is_anonymous AS BOOLEAN) AS is_anonymous,
# MAGIC
# MAGIC     CAST(f.submitted_on AS DATE) AS ingestion_date,
# MAGIC     current_timestamp() AS load_time_utc
# MAGIC
# MAGIC FROM dbw_strawberry_bi_dev.default.silver_guest_feedback_flatten f
# MAGIC
# MAGIC LEFT JOIN dbw_strawberry_bi_dev.default.gold_dim_member m
# MAGIC     ON CAST(f.member_id AS STRING) = m.member_id
# MAGIC    AND CAST(f.submitted_on AS DATE) BETWEEN m.valid_from AND m.valid_to
# MAGIC
# MAGIC LEFT JOIN dbw_strawberry_bi_dev.default.gold_fact_reservation r
# MAGIC     ON CAST(f.reservation_no AS STRING) = r.reservation_no
# MAGIC
# MAGIC LEFT JOIN dbw_strawberry_bi_dev.default.gold_dim_survey_question q
# MAGIC     ON sha2(lower(trim(f.question)), 256) = q.question_sk;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Validation - Gold Tables

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SHOW TABLES IN dbw_strawberry_bi_dev.default LIKE 'gold*';

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Validation - Reservation Fact Summary

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     COUNT(*) AS reservation_rows,
# MAGIC     COUNT(DISTINCT reservation_no) AS distinct_reservations,
# MAGIC     SUM(total_amount) AS total_revenue,
# MAGIC     MAX(load_time_utc) AS max_load_time_utc
# MAGIC FROM dbw_strawberry_bi_dev.default.gold_fact_reservation;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Validation - Feedback Fact Summary

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     COUNT(*) AS feedback_answer_rows,
# MAGIC     COUNT(DISTINCT feedback_id) AS feedback_count,
# MAGIC     COUNT(DISTINCT question_sk) AS question_count,
# MAGIC     MAX(load_time_utc) AS max_load_time_utc
# MAGIC FROM dbw_strawberry_bi_dev.default.gold_fact_guest_feedback_answer;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. Validation - Member Point-in-Time Join

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     r.reservation_no,
# MAGIC     r.member_id,
# MAGIC     m.first_name,
# MAGIC     m.last_name,
# MAGIC     m.loyalty_status,
# MAGIC     r.reservation_date,
# MAGIC     m.valid_from,
# MAGIC     m.valid_to,
# MAGIC     r.status,
# MAGIC     r.total_amount
# MAGIC FROM dbw_strawberry_bi_dev.default.gold_fact_reservation r
# MAGIC LEFT JOIN dbw_strawberry_bi_dev.default.gold_dim_member m
# MAGIC     ON r.member_sk = m.member_sk
# MAGIC ORDER BY r.reservation_date, r.reservation_no;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 10. Validation - Feedback with Question Category

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     f.feedback_id,
# MAGIC     f.member_id,
# MAGIC     m.loyalty_status,
# MAGIC     f.reservation_no,
# MAGIC     q.question_category,
# MAGIC     q.metric_name,
# MAGIC     f.question,
# MAGIC     f.answer_text,
# MAGIC     f.answer_score,
# MAGIC     f.submitted_on
# MAGIC FROM dbw_strawberry_bi_dev.default.gold_fact_guest_feedback_answer f
# MAGIC LEFT JOIN dbw_strawberry_bi_dev.default.gold_dim_member m
# MAGIC     ON f.member_sk = m.member_sk
# MAGIC LEFT JOIN dbw_strawberry_bi_dev.default.gold_dim_survey_question q
# MAGIC     ON f.question_sk = q.question_sk
# MAGIC ORDER BY f.submitted_on, f.feedback_id, f.question_no;

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ## Notebook Output
# MAGIC
# MAGIC Created simplified Gold core model tables:
# MAGIC
# MAGIC - `gold_dim_member`
# MAGIC - `gold_dim_hotel`
# MAGIC - `gold_dim_survey_question`
# MAGIC - `gold_fact_reservation`
# MAGIC - `gold_fact_guest_feedback_answer`
# MAGIC
# MAGIC These tables are now ready for:
# MAGIC
# MAGIC `05_gold_business_marts_delivery`
# MAGIC
# MAGIC Interview note:
# MAGIC
# MAGIC For the demo, Gold tables are rebuilt from trusted Silver tables using `CREATE OR REPLACE TABLE AS SELECT`.
# MAGIC In production, these Gold tables can be converted to incremental `MERGE` with audit logging.