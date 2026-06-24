# Manager Review Checklist

## Functional coverage

- [x] Source-to-Landing ADF export included.
- [x] Landing-to-Bronze ADF export included.
- [x] PMS Silver incremental merge implemented.
- [x] Membership Silver SCD Type 2 implemented.
- [x] Guest feedback dynamic flatten implemented.
- [x] Gold core dimensions and facts implemented.
- [x] Marketing Platinum detractor alert mart implemented.
- [x] Finance daily revenue reconciliation mart implemented.
- [x] Sales key account booking summary mart implemented.
- [x] Operations member status change audit mart implemented.
- [x] Structured CSV exports implemented.
- [x] AI detractor response and audit implemented.

## Technical review points

- PMS uses `reservation_no` as merge key and `updated_time_utc` for latest record selection.
- Membership maintains historical records using `valid_from`, `valid_to`, and `is_current`.
- Feedback handles any number of `Question_n` / `Answer_n` pairs by converting the row to a key-value map and exploding dynamic question fields.
- Gold facts use surrogate keys and point-in-time member joins.
- Marketing alert mart preserves alert delivery status across reruns using `MERGE`.
- AI notebook records both successful and failed processing attempts in an audit table.

## Demo talking points

1. The design separates ingestion, cleansing, modelling, and business delivery.
2. Silver owns source-system complexity; Gold is simple and business-facing.
3. The feedback model is future-proof because it does not depend on a fixed number of survey questions.
4. SCD2 membership enables monthly status-change auditing and point-in-time reporting.
5. The AI response flow is auditable and does not hardcode secrets.
