# Databricks notebook source
# MAGIC %md
# MAGIC # 05 - Gold Business Marts and Delivery
# MAGIC
# MAGIC Creates department-specific Gold marts required by the case study:
# MAGIC
# MAGIC - Marketing: Platinum Member Detractor Alert
# MAGIC - Finance: Daily Revenue Reconciliation Report
# MAGIC - Sales: Key Account Booking Summary
# MAGIC - Operations: Member Status Change Audit Log
# MAGIC
# MAGIC The Marketing alert table is maintained incrementally so already-sent alerts do not get reset to `PENDING` when the mart notebook is rerun.

# COMMAND ----------

dbutils.widgets.text("process_date", "2026-06-18")
dbutils.widgets.text("audit_month_start", "2026-06-01")
dbutils.widgets.text("detractor_score_threshold", "6")

process_date = dbutils.widgets.get("process_date")
audit_month_start = dbutils.widgets.get("audit_month_start")
detractor_score_threshold = dbutils.widgets.get("detractor_score_threshold")

print(f"Process date = {process_date}")
print(f"Audit month start = {audit_month_start}")
print(f"Detractor threshold = {detractor_score_threshold}")

# COMMAND ----------
# MAGIC %md
# MAGIC ## 1. Marketing Mart - Platinum Detractor Alert

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS dbw_strawberry_bi_dev.default.gold_mart_marketing_platinum_detractor_alert
# MAGIC (
# MAGIC     alert_id STRING,
# MAGIC     feedback_id STRING,
# MAGIC     question_no INT,
# MAGIC     member_id STRING,
# MAGIC     first_name STRING,
# MAGIC     last_name STRING,
# MAGIC     loyalty_status STRING,
# MAGIC     reservation_no STRING,
# MAGIC     submitted_on TIMESTAMP,
# MAGIC     question STRING,
# MAGIC     answer_score DECIMAL(10,2),
# MAGIC     alert_reason STRING,
# MAGIC     event_payload STRING,
# MAGIC     alert_created_time_utc TIMESTAMP,
# MAGIC     delivery_status STRING
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMP VIEW vw_marketing_platinum_detractor_alert_stage AS
# MAGIC SELECT
# MAGIC     sha2(concat_ws('|', f.feedback_id, f.question_no), 256) AS alert_id,
# MAGIC     f.feedback_id,
# MAGIC     f.question_no,
# MAGIC     f.member_id,
# MAGIC     m.first_name,
# MAGIC     m.last_name,
# MAGIC     m.loyalty_status,
# MAGIC     f.reservation_no,
# MAGIC     f.submitted_on,
# MAGIC     f.question,
# MAGIC     CAST(f.answer_score AS DECIMAL(10,2)) AS answer_score,
# MAGIC     'Platinum member submitted low NPS score' AS alert_reason,
# MAGIC     to_json(
# MAGIC         named_struct(
# MAGIC             'alert_type', 'PLATINUM_DETRACTOR',
# MAGIC             'feedback_id', f.feedback_id,
# MAGIC             'member_id', f.member_id,
# MAGIC             'reservation_no', f.reservation_no,
# MAGIC             'answer_score', f.answer_score,
# MAGIC             'submitted_on', CAST(f.submitted_on AS STRING)
# MAGIC         )
# MAGIC     ) AS event_payload,
# MAGIC     current_timestamp() AS alert_created_time_utc,
# MAGIC     'PENDING' AS delivery_status
# MAGIC FROM dbw_strawberry_bi_dev.default.gold_fact_guest_feedback_answer f
# MAGIC JOIN dbw_strawberry_bi_dev.default.gold_dim_member m
# MAGIC     ON f.member_sk = m.member_sk
# MAGIC JOIN dbw_strawberry_bi_dev.default.gold_dim_survey_question q
# MAGIC     ON f.question_sk = q.question_sk
# MAGIC WHERE m.loyalty_status = 'Platinum'
# MAGIC   AND q.question_category = 'NPS'
# MAGIC   AND f.answer_score <= CAST('${detractor_score_threshold}' AS DECIMAL(10,2))
# MAGIC   AND CAST(f.submitted_on AS DATE) = '${process_date}';

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO dbw_strawberry_bi_dev.default.gold_mart_marketing_platinum_detractor_alert AS target
# MAGIC USING vw_marketing_platinum_detractor_alert_stage AS source
# MAGIC ON target.alert_id = source.alert_id
# MAGIC WHEN NOT MATCHED THEN INSERT *;

# COMMAND ----------
# MAGIC %md
# MAGIC ## 2. Finance Mart - Daily Revenue Reconciliation

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE dbw_strawberry_bi_dev.default.gold_mart_finance_daily_revenue_reconciliation AS
# MAGIC SELECT
# MAGIC     CAST('${process_date}' AS DATE) AS report_date,
# MAGIC     hotel_id,
# MAGIC     reservation_date,
# MAGIC     status,
# MAGIC     COUNT(DISTINCT reservation_no) AS reservation_count,
# MAGIC     CAST(SUM(total_amount) AS DECIMAL(18,2)) AS total_revenue,
# MAGIC     current_timestamp() AS report_created_time_utc
# MAGIC FROM dbw_strawberry_bi_dev.default.gold_fact_reservation
# MAGIC WHERE ingestion_date = '${process_date}'
# MAGIC GROUP BY
# MAGIC     hotel_id,
# MAGIC     reservation_date,
# MAGIC     status;

# COMMAND ----------
# MAGIC %md
# MAGIC ## 3. Sales Mart - Key Account Booking Summary

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE dbw_strawberry_bi_dev.default.gold_ref_key_account_member AS
# MAGIC SELECT *
# MAGIC FROM VALUES
# MAGIC     ('501', 'KA-001', 'Nordic Tech AB', true),
# MAGIC     ('503', 'KA-002', 'Global Consulting Group', true)
# MAGIC AS t(member_id, account_id, account_name, is_key_account);

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE dbw_strawberry_bi_dev.default.gold_mart_sales_key_account_booking_summary AS
# MAGIC WITH week_param AS (
# MAGIC     SELECT
# MAGIC         CAST(date_trunc('week', CAST('${process_date}' AS DATE)) AS DATE) AS week_start_date,
# MAGIC         date_add(CAST(date_trunc('week', CAST('${process_date}' AS DATE)) AS DATE), 6) AS week_end_date
# MAGIC )
# MAGIC SELECT
# MAGIC     k.account_id,
# MAGIC     k.account_name,
# MAGIC     w.week_start_date AS booking_week_start_date,
# MAGIC     w.week_end_date AS booking_week_end_date,
# MAGIC     COUNT(DISTINCT r.reservation_no) AS booking_count,
# MAGIC     CAST(SUM(r.total_amount) AS DECIMAL(18,2)) AS total_revenue,
# MAGIC     current_timestamp() AS report_created_time_utc
# MAGIC FROM dbw_strawberry_bi_dev.default.gold_fact_reservation r
# MAGIC JOIN dbw_strawberry_bi_dev.default.gold_ref_key_account_member k
# MAGIC     ON r.member_id = k.member_id
# MAGIC CROSS JOIN week_param w
# MAGIC WHERE k.is_key_account = true
# MAGIC   AND r.reservation_date BETWEEN w.week_start_date AND w.week_end_date
# MAGIC GROUP BY
# MAGIC     k.account_id,
# MAGIC     k.account_name,
# MAGIC     w.week_start_date,
# MAGIC     w.week_end_date;

# COMMAND ----------
# MAGIC %md
# MAGIC ## 4. Operations Mart - Monthly Member Status Change Audit

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE dbw_strawberry_bi_dev.default.gold_mart_operations_member_status_change_audit AS
# MAGIC WITH member_history AS (
# MAGIC     SELECT
# MAGIC         member_id,
# MAGIC         first_name,
# MAGIC         last_name,
# MAGIC         loyalty_status AS new_status,
# MAGIC         valid_from AS status_change_date,
# MAGIC         LAG(loyalty_status) OVER (
# MAGIC             PARTITION BY member_id
# MAGIC             ORDER BY valid_from
# MAGIC         ) AS previous_status
# MAGIC     FROM dbw_strawberry_bi_dev.default.gold_dim_member
# MAGIC )
# MAGIC SELECT
# MAGIC     CAST('${audit_month_start}' AS DATE) AS audit_month_start,
# MAGIC     member_id,
# MAGIC     first_name,
# MAGIC     last_name,
# MAGIC     previous_status,
# MAGIC     new_status,
# MAGIC     status_change_date,
# MAGIC     current_timestamp() AS audit_created_time_utc
# MAGIC FROM member_history
# MAGIC WHERE previous_status IS NOT NULL
# MAGIC   AND previous_status <> new_status
# MAGIC   AND status_change_date >= CAST('${audit_month_start}' AS DATE)
# MAGIC   AND status_change_date < add_months(CAST('${audit_month_start}' AS DATE), 1);

# COMMAND ----------
# MAGIC %md
# MAGIC ## 5. Structured Data Exports
# MAGIC
# MAGIC Exports are written as single CSV files under the project volume. In production, these paths can be monitored by downstream delivery tools, Logic Apps, or ADF copy/export activities.

# COMMAND ----------

base_export_path = "/Volumes/dbw_strawberry_bi_dev/default/strawberry_volume/exports"

exports = {
    "finance": {
        "path": f"{base_export_path}/finance/revenue_reconciliation/report_date={process_date}",
        "sql": f"""
            SELECT *
            FROM dbw_strawberry_bi_dev.default.gold_mart_finance_daily_revenue_reconciliation
            ORDER BY hotel_id, reservation_date, status
        """
    },
    "sales": {
        "path": f"{base_export_path}/sales/key_account_booking_summary/process_date={process_date}",
        "sql": f"""
            SELECT *
            FROM dbw_strawberry_bi_dev.default.gold_mart_sales_key_account_booking_summary
            ORDER BY account_id
        """
    },
    "operations": {
        "path": f"{base_export_path}/operations/member_status_change_audit/audit_month_start={audit_month_start}",
        "sql": f"""
            SELECT *
            FROM dbw_strawberry_bi_dev.default.gold_mart_operations_member_status_change_audit
            ORDER BY status_change_date, member_id
        """
    }
}

for name, export in exports.items():
    spark.sql(export["sql"]) \
        .coalesce(1) \
        .write \
        .mode("overwrite") \
        .option("header", "true") \
        .csv(export["path"])

    print(f"{name} export created at: {export['path']}")

# COMMAND ----------
# MAGIC %md
# MAGIC ## 6. Validation

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN dbw_strawberry_bi_dev.default LIKE 'gold_mart*';

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM dbw_strawberry_bi_dev.default.gold_mart_marketing_platinum_detractor_alert ORDER BY submitted_on, feedback_id;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM dbw_strawberry_bi_dev.default.gold_mart_finance_daily_revenue_reconciliation ORDER BY hotel_id, reservation_date, status;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM dbw_strawberry_bi_dev.default.gold_mart_sales_key_account_booking_summary ORDER BY account_id;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM dbw_strawberry_bi_dev.default.gold_mart_operations_member_status_change_audit ORDER BY status_change_date, member_id;
