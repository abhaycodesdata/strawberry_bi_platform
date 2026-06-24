# Architecture

```text
Source systems
  ├─ PMS reservations JSON
  ├─ Membership CSV snapshot
  └─ Guest feedback JSON
        ↓
ADF: pl_ingest_source_to_landing
        ↓
Landing zone
        ↓
ADF: pl_landing_to_bronze
        ↓
Bronze zone
        ↓
Databricks Silver notebooks
  ├─ 01 PMS incremental MERGE
  ├─ 02 Membership SCD2
  └─ 03 Guest feedback dynamic flatten
        ↓
Databricks Gold core model
  ├─ gold_dim_member
  ├─ gold_dim_hotel
  ├─ gold_dim_survey_question
  ├─ gold_fact_reservation
  └─ gold_fact_guest_feedback_answer
        ↓
Gold business marts
  ├─ Marketing Platinum detractor alert
  ├─ Finance revenue reconciliation
  ├─ Sales key account booking summary
  └─ Operations member status change audit
        ↓
Delivery
  ├─ CSV structured exports
  ├─ API/event payloads
  └─ AI detractor response + audit
```

## Layer responsibilities

### Landing
Raw files copied from source locations. This layer is useful for traceability and replay.

### Bronze
Raw files organized by source and process date. Minimal transformation is applied.

### Silver
Cleans and standardizes source-specific data:

- PMS: incremental upsert by `reservation_no` and `updated_time_utc`.
- Membership: SCD Type 2 history by `member_id`.
- Feedback: dynamic survey columns converted from wide format to long format.

### Gold core
Business-ready dimensional model:

- Member dimension preserves status history.
- Hotel dimension is derived from PMS.
- Survey question dimension classifies question categories such as NPS.
- Reservation and feedback facts support reporting and alerting.

### Gold marts
Department-specific outputs are built from Gold core tables. This keeps delivery logic separated from reusable business modelling.

## Operational design

Recommended workflow dependencies:

1. ADF source-to-landing must complete first.
2. ADF landing-to-bronze depends on successful landing copy.
3. Silver notebooks depend on their respective Bronze source folders.
4. Gold core depends on all Silver tables.
5. Gold marts depend on Gold core.
6. AI detractor response depends on the Marketing alert mart.

For production, add pipeline-level logging, retry policy, and alerting through ADF/Databricks job notifications, Azure Monitor, or Logic Apps.
