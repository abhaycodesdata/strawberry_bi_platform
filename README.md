# Strawberry Business Intelligence Platform

This repository contains the completed Strawberry BI case-study implementation. It covers the end-to-end flow from source ingestion to Landing/Bronze/Silver/Gold, department-specific marts, structured exports, and an AI-powered Platinum detractor response agent.

## What this project demonstrates

- ADF-style orchestration from source files to Landing and Bronze.
- PMS incremental loading using Delta Lake `MERGE`.
- Membership SCD Type 2 history for loyalty-status changes.
- Dynamic guest-feedback flattening for `Question_n` / `Answer_n` survey structures.
- Gold core dimensional model and facts.
- Business marts for Marketing, Finance, Sales, and Operations.
- Structured CSV exports for recurring business delivery.
- AI detractor response generation with audit logging and alert status updates.

## Repository structure

```text
strawberry_bi_platform/
├── adf/
│   ├── pl_ingest_source_to_landing/
│   │   ├── pipeline/
│   │   ├── dataset/
│   │   └── linkedService/
│   └── pl_landing_to_bronze/
│       ├── pipeline/
│       ├── dataset/
│       └── linkedService/
├── databricks/
│   └── notebooks/
│       ├── 01_silver_pms_incremental.py
│       ├── 02_silver_membership_scd2.py
│       ├── 03_silver_guest_feedback_flatten.py
│       ├── 04_gold_core_model.py
│       ├── 05_gold_business_marts_delivery.py
│       └── 06_AI_detractor_response_agent.py
├── docs/
│   ├── architecture.md
│   ├── runbook.md
│   └── review_checklist.md
└── scripts/
    └── git_push_commands.sh
```

## Target platform assumptions

The notebooks use:

- Azure Data Factory for file movement/orchestration.
- Azure Data Lake Storage / Unity Catalog Volume.
- Databricks SQL + PySpark.
- Delta Lake managed tables in `dbw_strawberry_bi_dev.default`.
- Azure OpenAI for the AI response agent, with a mock fallback for demo runs.

Main volume path used in notebooks:

```text
/Volumes/dbw_strawberry_bi_dev/default/strawberry_volume
```

Main database/schema used in notebooks:

```text
dbw_strawberry_bi_dev.default
```

## Recommended run order

Use the same `process_date` across the daily pipeline unless testing multiple days.

1. Run ADF pipeline: `pl_ingest_source_to_landing`
2. Run ADF pipeline: `pl_landing_to_bronze`
3. Run Databricks notebook: `01_silver_pms_incremental.py`
4. Run Databricks notebook: `02_silver_membership_scd2.py`
5. Run Databricks notebook: `03_silver_guest_feedback_flatten.py`
6. Run Databricks notebook: `04_gold_core_model.py`
7. Run Databricks notebook: `05_gold_business_marts_delivery.py`
8. Run Databricks notebook: `06_AI_detractor_response_agent.py`

Suggested demo widgets:

```text
process_date = 2026-06-18
audit_month_start = 2026-06-01
detractor_score_threshold = 6
delivery_channel = POC_CONSOLE
use_mock_ai_when_no_key = true
```

## AI response agent setup

For a safe demo, keep:

```text
use_mock_ai_when_no_key = true
```

For production-style execution, configure Databricks Secrets / Key Vault and set:

```text
azure_openai_endpoint = https://<your-resource>.openai.azure.com/
azure_openai_deployment = <your-deployment-name>
azure_openai_api_version = 2024-12-01-preview
use_mock_ai_when_no_key = false
```

Do not commit real keys or secrets to Git.

## Business deliverables mapping

| Department | Requirement | Implemented in |
|---|---|---|
| Marketing | Platinum Member Detractor Alert | `05_gold_business_marts_delivery.py`, `06_AI_detractor_response_agent.py` |
| Finance | Daily Revenue Reconciliation Report | `05_gold_business_marts_delivery.py` |
| Sales | Key Account Booking Summary | `05_gold_business_marts_delivery.py` |
| Operations | Member Status Change Audit Log | `02_silver_membership_scd2.py`, `04_gold_core_model.py`, `05_gold_business_marts_delivery.py` |

## Git push commands

From inside this repository folder:

```bash
git init
git add .
git commit -m "Complete Strawberry BI platform case study"
git branch -M main
git remote add origin https://github.com/<your-user>/<your-repo>.git
git push -u origin main
```

Or run:

```bash
./scripts/git_push_commands.sh https://github.com/<your-user>/<your-repo>.git
```

## Reviewer notes

- The Silver layer handles source-specific complexity.
- The Gold layer is intentionally simple and business-readable.
- The Marketing alert mart uses incremental `MERGE` so `SENT` alerts are preserved across reruns.
- The AI notebook writes both response output and delivery audit rows.
- The AI notebook can run without real Azure OpenAI credentials in demo mode, but production should use secrets.
