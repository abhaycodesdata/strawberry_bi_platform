# Databricks notebook source
# MAGIC %md
# MAGIC # 06 - AI Detractor Response Agent
# MAGIC
# MAGIC Reads pending Platinum detractor alerts, dynamically collects all survey questions, generates a manager-ready recovery response, writes an audit record, and marks successful alerts as `SENT`.
# MAGIC
# MAGIC For interview/demo runs, the notebook can generate a deterministic mock response when no Azure OpenAI key is supplied. For production, set `use_mock_ai_when_no_key=false` and load the key from Databricks Secrets / Key Vault.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Optional library install
# MAGIC Run this once on clusters where the OpenAI SDK is not installed.

# COMMAND ----------

# MAGIC %pip install --upgrade --force-reinstall --no-cache-dir "typing_extensions>=4.12.2" "openai"
# MAGIC dbutils.library.restartPython()

# COMMAND ----------

from datetime import datetime
import json
import re
import uuid

from delta.tables import DeltaTable
from openai import AzureOpenAI
from pyspark.sql import functions as F

# COMMAND ----------
# MAGIC %md
# MAGIC ## 1. Parameters

# COMMAND ----------

dbutils.widgets.text("process_date", "2026-06-18")
dbutils.widgets.text("delivery_channel", "POC_CONSOLE")
dbutils.widgets.text("azure_openai_endpoint", "")
dbutils.widgets.text("azure_openai_deployment", "o4-mini")
dbutils.widgets.text("azure_openai_api_version", "2024-12-01-preview")
dbutils.widgets.text("azure_openai_key", "")
dbutils.widgets.dropdown("use_mock_ai_when_no_key", "true", ["true", "false"])

process_date = dbutils.widgets.get("process_date")
delivery_channel = dbutils.widgets.get("delivery_channel")
azure_openai_endpoint = dbutils.widgets.get("azure_openai_endpoint").strip()
azure_openai_deployment = dbutils.widgets.get("azure_openai_deployment").strip()
azure_openai_api_version = dbutils.widgets.get("azure_openai_api_version").strip()
azure_openai_key = dbutils.widgets.get("azure_openai_key").strip()
use_mock_ai_when_no_key = dbutils.widgets.get("use_mock_ai_when_no_key").lower() == "true"

DB = "dbw_strawberry_bi_dev.default"
ALERT_TABLE = f"{DB}.gold_mart_marketing_platinum_detractor_alert"
ANSWER_TABLE = f"{DB}.gold_fact_guest_feedback_answer"
RESPONSE_TABLE = f"{DB}.ai_detractor_response"
AUDIT_TABLE = f"{DB}.ai_detractor_delivery_audit"

# Production option. Prefer this over widget-based secrets:
# azure_openai_key = dbutils.secrets.get(scope="strawberry-scope", key="azure-openai-key")
# azure_openai_endpoint = dbutils.secrets.get(scope="strawberry-scope", key="azure-openai-endpoint")

print(f"Process date = {process_date}")
print(f"Delivery channel = {delivery_channel}")
print(f"Mock AI fallback enabled = {use_mock_ai_when_no_key}")

# COMMAND ----------
# MAGIC %md
# MAGIC ## 2. Create output tables

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {RESPONSE_TABLE}
(
    alert_id STRING,
    feedback_id STRING,
    member_id STRING,
    reservation_no STRING,
    submitted_on TIMESTAMP,
    member_name STRING,
    member_status STRING,
    hotel_name STRING,
    survey_details STRING,
    ai_summary STRING,
    severity STRING,
    recommended_action STRING,
    outreach_message STRING,
    raw_ai_response STRING,
    created_time_utc TIMESTAMP
)
USING DELTA
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {AUDIT_TABLE}
(
    audit_id STRING,
    alert_id STRING,
    feedback_id STRING,
    member_id STRING,
    delivery_channel STRING,
    delivery_status STRING,
    error_message STRING,
    processed_time_utc TIMESTAMP
)
USING DELTA
""")

# COMMAND ----------
# MAGIC %md
# MAGIC ## 3. Read pending alerts and collect dynamic survey details

# COMMAND ----------

alerts_df = (
    spark.table(ALERT_TABLE)
    .filter(
        (F.col("delivery_status") == "PENDING") &
        (F.to_date("submitted_on") == F.lit(process_date))
    )
)

if alerts_df.limit(1).count() == 0:
    dbutils.notebook.exit(f"No pending alerts for {process_date}")

survey_df = (
    spark.table(ANSWER_TABLE)
    .join(alerts_df.select("feedback_id").distinct(), "feedback_id", "inner")
    .withColumn("q_no", F.coalesce(F.col("question_no").cast("int"), F.lit(999)))
    .withColumn(
        "answer",
        F.coalesce(
            F.col("answer_text").cast("string"),
            F.col("answer_score").cast("string"),
            F.lit("No answer")
        )
    )
    .withColumn(
        "line",
        F.concat(
            F.lit("Q"),
            F.col("q_no"),
            F.lit(": "),
            F.col("question"),
            F.lit(" | Answer: "),
            F.col("answer")
        )
    )
    .groupBy("feedback_id")
    .agg(
        F.concat_ws(
            "\n",
            F.transform(
                F.sort_array(F.collect_list(F.struct("q_no", "line"))),
                lambda x: x["line"]
            )
        ).alias("survey_details"),
        F.min("answer_score").alias("lowest_score")
    )
)

ai_input_df = (
    alerts_df.alias("a")
    .join(survey_df.alias("s"), "feedback_id", "left")
    .withColumn("member_name", F.trim(F.concat_ws(" ", F.col("first_name"), F.col("last_name"))))
    .withColumn("hotel_code", F.regexp_extract(F.upper(F.col("reservation_no")), "(GOT|OSL|STO)", 1))
    .withColumn(
        "hotel_name",
        F.when(F.col("hotel_code") == "GOT", F.lit("Strawberry Gothenburg"))
         .when(F.col("hotel_code") == "OSL", F.lit("Strawberry Oslo"))
         .when(F.col("hotel_code") == "STO", F.lit("Strawberry Stockholm"))
         .otherwise(F.lit("Unknown hotel"))
    )
    .select(
        F.col("alert_id"),
        F.col("feedback_id"),
        F.col("member_id"),
        F.col("reservation_no"),
        F.col("submitted_on"),
        F.col("member_name"),
        F.col("loyalty_status").alias("member_status"),
        F.col("hotel_name"),
        F.col("alert_reason"),
        F.col("survey_details"),
        F.col("lowest_score")
    )
)

display(ai_input_df)

# COMMAND ----------
# MAGIC %md
# MAGIC ## 4. AI response helpers

# COMMAND ----------

def parse_json(raw_response: str) -> dict:
    """Parse model output as JSON; recover from fenced/extra text if needed."""
    raw_response = raw_response or ""
    try:
        return json.loads(raw_response)
    except Exception:
        match = re.search(r"\{.*\}", raw_response, re.DOTALL)
        if match:
            try:
                return json.loads(match.group(0))
            except Exception:
                pass

    return {
        "ai_summary": raw_response[:500] if raw_response else "Low-score Platinum feedback requires manager review.",
        "severity": "Medium",
        "recommended_action": "Review the feedback details, contact the guest, and agree an appropriate service recovery action.",
        "outreach_message": "Thank you for sharing your feedback. We are sorry your stay did not meet expectations and our team will follow up with you shortly."
    }


def normalize_ai_payload(payload: dict) -> dict:
    allowed_severity = {"Low", "Medium", "High", "Critical"}
    severity = str(payload.get("severity", "Medium")).strip().title()
    if severity not in allowed_severity:
        severity = "Medium"

    return {
        "ai_summary": str(payload.get("ai_summary", "Low-score Platinum feedback requires follow-up.")).strip(),
        "severity": severity,
        "recommended_action": str(payload.get("recommended_action", "Manager to review and contact the guest.")).strip(),
        "outreach_message": str(payload.get("outreach_message", "Thank you for your feedback. We will follow up shortly.")).strip(),
        "raw_ai_response": str(payload.get("raw_ai_response", ""))
    }


def mock_ai_response(row: dict) -> dict:
    survey_details = (row.get("survey_details") or "").lower()
    lowest_score = row.get("lowest_score")

    try:
        lowest_score_float = float(lowest_score) if lowest_score is not None else 6.0
    except Exception:
        lowest_score_float = 6.0

    if lowest_score_float <= 3:
        severity = "High"
    elif lowest_score_float <= 5:
        severity = "Medium"
    else:
        severity = "Low"

    issue = "low recommendation score"
    action_detail = "review the full feedback, contact the guest, and offer a goodwill recovery gesture"

    if "noise" in survey_details:
        issue = "corridor or room noise disturbance"
        action_detail = "inspect the noise source, reinforce quiet-hour controls, and offer loyalty points or a complimentary service"
    elif "clean" in survey_details:
        issue = "room cleanliness concern"
        action_detail = "assign housekeeping leadership to inspect the room standard and contact the guest with a recovery offer"
    elif "breakfast" in survey_details:
        issue = "breakfast satisfaction concern"
        action_detail = "review breakfast service quality for the stay date and offer a suitable service recovery gesture"
    elif "staff" in survey_details or "service" in survey_details:
        issue = "service experience concern"
        action_detail = "review staff/service touchpoints and have the property manager contact the guest personally"

    payload = {
        "ai_summary": f"Platinum member reported {issue} during the stay.",
        "severity": severity,
        "recommended_action": f"Property manager should {action_detail}.",
        "outreach_message": (
            f"Dear {row.get('member_name') or 'guest'}, thank you for your honest feedback. "
            "We are sorry that your recent stay did not meet the standard expected from Strawberry. "
            "Our property team will review this immediately and follow up with you with an appropriate recovery action."
        )
    }
    payload["raw_ai_response"] = json.dumps(payload, ensure_ascii=False)
    return payload


client = None
if azure_openai_key and azure_openai_endpoint:
    client = AzureOpenAI(
        api_key=azure_openai_key,
        azure_endpoint=azure_openai_endpoint,
        api_version=azure_openai_api_version
    )
elif not use_mock_ai_when_no_key:
    raise ValueError("Azure OpenAI endpoint/key are required when use_mock_ai_when_no_key=false.")


def ask_ai(row: dict) -> dict:
    if client is None:
        return mock_ai_response(row)

    prompt = f"""
A Platinum Strawberry Hotels member gave low feedback.

Member: {row.get('member_name')} ({row.get('member_id')})
Hotel: {row.get('hotel_name')}
Reservation: {row.get('reservation_no')}
Submitted: {row.get('submitted_on')}
Reason: {row.get('alert_reason')}
Lowest score: {row.get('lowest_score')}

Survey details:
{row.get('survey_details') or 'No survey details found'}

Return only valid JSON:
{{
  "ai_summary": "short issue summary",
  "severity": "Low, Medium, High, or Critical",
  "recommended_action": "specific manager action",
  "outreach_message": "polite customer response"
}}
"""

    raw = client.chat.completions.create(
        model=azure_openai_deployment,
        messages=[
            {"role": "system", "content": "You are a hotel customer recovery assistant. Return valid JSON only."},
            {"role": "user", "content": prompt}
        ],
        max_completion_tokens=2000
    ).choices[0].message.content

    ai_payload = parse_json(raw)
    ai_payload["raw_ai_response"] = raw
    return normalize_ai_payload(ai_payload)

# COMMAND ----------
# MAGIC %md
# MAGIC ## 5. Process alerts and save response/audit rows

# COMMAND ----------

response_schema = """
alert_id STRING,
feedback_id STRING,
member_id STRING,
reservation_no STRING,
submitted_on TIMESTAMP,
member_name STRING,
member_status STRING,
hotel_name STRING,
survey_details STRING,
ai_summary STRING,
severity STRING,
recommended_action STRING,
outreach_message STRING,
raw_ai_response STRING,
created_time_utc TIMESTAMP
"""

audit_schema = """
audit_id STRING,
alert_id STRING,
feedback_id STRING,
member_id STRING,
delivery_channel STRING,
delivery_status STRING,
error_message STRING,
processed_time_utc TIMESTAMP
"""

response_rows = []
audit_rows = []

for spark_row in ai_input_df.collect():
    row = spark_row.asDict(recursive=True)
    now_utc = datetime.utcnow()

    try:
        ai = normalize_ai_payload(ask_ai(row))

        response_rows.append({
            "alert_id": row.get("alert_id"),
            "feedback_id": row.get("feedback_id"),
            "member_id": str(row.get("member_id")) if row.get("member_id") is not None else None,
            "reservation_no": row.get("reservation_no"),
            "submitted_on": row.get("submitted_on"),
            "member_name": row.get("member_name"),
            "member_status": row.get("member_status"),
            "hotel_name": row.get("hotel_name"),
            "survey_details": row.get("survey_details"),
            "ai_summary": ai["ai_summary"],
            "severity": ai["severity"],
            "recommended_action": ai["recommended_action"],
            "outreach_message": ai["outreach_message"],
            "raw_ai_response": ai["raw_ai_response"],
            "created_time_utc": now_utc
        })

        audit_rows.append({
            "audit_id": uuid.uuid4().hex,
            "alert_id": row.get("alert_id"),
            "feedback_id": row.get("feedback_id"),
            "member_id": str(row.get("member_id")) if row.get("member_id") is not None else None,
            "delivery_channel": delivery_channel,
            "delivery_status": "SUCCESS",
            "error_message": None,
            "processed_time_utc": now_utc
        })

    except Exception as exc:
        audit_rows.append({
            "audit_id": uuid.uuid4().hex,
            "alert_id": row.get("alert_id"),
            "feedback_id": row.get("feedback_id"),
            "member_id": str(row.get("member_id")) if row.get("member_id") is not None else None,
            "delivery_channel": delivery_channel,
            "delivery_status": "FAILED",
            "error_message": str(exc)[:1000],
            "processed_time_utc": now_utc
        })

if response_rows:
    response_df = spark.createDataFrame(response_rows, response_schema)
    response_df.write.format("delta").mode("append").saveAsTable(RESPONSE_TABLE)
else:
    response_df = spark.createDataFrame([], response_schema)

audit_df = spark.createDataFrame(audit_rows, audit_schema)
audit_df.write.format("delta").mode("append").saveAsTable(AUDIT_TABLE)

display(response_df)
display(audit_df)

# COMMAND ----------
# MAGIC %md
# MAGIC ## 6. Mark successful alerts as SENT

# COMMAND ----------

success_df = audit_df.filter(F.col("delivery_status") == "SUCCESS").select("alert_id").distinct()

if success_df.limit(1).count() > 0:
    DeltaTable.forName(spark, ALERT_TABLE).alias("target") \
        .merge(success_df.alias("source"), "target.alert_id = source.alert_id") \
        .whenMatchedUpdate(set={"delivery_status": F.lit("SENT")}) \
        .execute()

# COMMAND ----------
# MAGIC %md
# MAGIC ## 7. Validate

# COMMAND ----------

display(spark.table(RESPONSE_TABLE).orderBy(F.desc("created_time_utc")))
display(spark.table(AUDIT_TABLE).orderBy(F.desc("processed_time_utc")))
display(spark.table(ALERT_TABLE).orderBy(F.desc("alert_created_time_utc")))
