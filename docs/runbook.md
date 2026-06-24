# Runbook

## Daily run

Set `process_date` to the business date being processed.

Recommended demo value:

```text
2026-06-18, 2026-06-19, 2026-06-20
```

Run sequence:

1. Trigger ADF `pl_ingest_source_to_landing`.
2. Trigger ADF `pl_landing_to_bronze`.
3. Run `01_silver_pms_incremental.py`.
4. Run `02_silver_membership_scd2.py`.
5. Run `03_silver_guest_feedback_flatten.py`.
6. Run `04_gold_core_model.py`.
7. Run `05_gold_business_marts_delivery.py`.
8. Run `06_AI_detractor_response_agent.py`.

## Monthly operations audit

Set:

```text
audit_month_start = first day of required month
```

Example:

```text
audit_month_start = 2026-06-01
```

Then run `05_gold_business_marts_delivery.py` after Gold core tables are ready.

## AI notebook modes

### Demo mode

```text
use_mock_ai_when_no_key = true
```

This creates deterministic manager-ready responses without requiring live Azure OpenAI connectivity.

### Production mode

```text
use_mock_ai_when_no_key = false
azure_openai_endpoint = https://<your-resource>.openai.azure.com/
azure_openai_deployment = <deployment-name>
azure_openai_api_version = 2024-12-01-preview
```

Load `azure_openai_key` from a secret scope rather than a widget.

## Common validation queries

```sql
SELECT COUNT(*) FROM dbw_strawberry_bi_dev.default.silver_pms;
SELECT COUNT(*) FROM dbw_strawberry_bi_dev.default.silver_membership;
SELECT COUNT(*) FROM dbw_strawberry_bi_dev.default.silver_guest_feedback_flatten;
SELECT COUNT(*) FROM dbw_strawberry_bi_dev.default.gold_fact_reservation;
SELECT COUNT(*) FROM dbw_strawberry_bi_dev.default.gold_fact_guest_feedback_answer;
SELECT * FROM dbw_strawberry_bi_dev.default.gold_mart_marketing_platinum_detractor_alert;
SELECT * FROM dbw_strawberry_bi_dev.default.ai_detractor_response;
SELECT * FROM dbw_strawberry_bi_dev.default.ai_detractor_delivery_audit;
```

## Failure handling

- If ADF copy fails, rerun only the failed source copy after checking file paths and linked service access.
- If Silver DQ fails, inspect null keys or duplicates in the Bronze input for the same `process_date`.
- If Gold mart output is empty, validate Gold core facts for the same `process_date`.
- If AI delivery fails, check `ai_detractor_delivery_audit.error_message`.
