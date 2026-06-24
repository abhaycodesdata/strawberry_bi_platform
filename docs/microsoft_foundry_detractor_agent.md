# Microsoft Foundry Implementation - AI Detractor Response Agent

## Purpose

Below document explains how Microsoft Foundry / Azure OpenAI is used in the Strawberry BI platform to automate the response process for Platinum-member detractor feedback.

The goal is to reduce manual triage time by converting low-score survey feedback into a structured, manager-ready recovery recommendation.

---

## Business Problem

Strawberry receives guest feedback from surveys after hotel stays. 
Some feedback is low-score feedback from high-value loyalty members, especially Platinum members. 
These cases are important because they can impact guest retention, brand trust, and future revenue.

Without automation, the process is mostly manual:

1. Someone reviews survey answers after the daily load.
2. They identify whether the guest is a Platinum member.
3. They inspect the survey details and reservation context.
4. They decide how serious the issue is.
5. They write a response or recommendation for the property manager.
6. They manually track whether the alert was handled.

This is slow, inconsistent, and difficult to audit.

---

## What We Are Automating

The AI Detractor Response Agent automates the first response workflow for Platinum detractor cases.

It automatically:

1. Reads pending Platinum detractor alerts from the Marketing Gold mart.
2. Collects all dynamic survey questions and answers for the feedback record.
3. Enriches the alert with member, reservation, hotel, and survey context.
4. Sends the enriched context to a Microsoft Foundry / Azure OpenAI model.
5. Receives a structured JSON response containing:
   - issue summary
   - severity
   - recommended manager action
   - customer outreach message
6. Stores the AI response in a Delta table.
7. Writes an audit record for success or failure.
8. Marks successfully processed alerts as `SENT` to avoid duplicate processing.

---

## Where This Fits in the Strawberry BI Platform

The AI agent is executed after the Gold marts are created.

The Marketing mart identifies low-score Platinum NPS records, and the AI agent converts those records into an actionable recovery response.

### Relevant Tables

| Layer | Object | Purpose |
|---|---|---|
| Gold | `gold_mart_marketing_platinum_detractor_alert` | Holds pending Platinum low-score NPS alerts. |
| Gold | `gold_fact_guest_feedback_answer` | Holds one row per survey answer/question. |
| AI Output | `ai_detractor_response` | Stores AI-generated summary, severity, action, and outreach message. |
| AI Audit | `ai_detractor_delivery_audit` | Stores processing status for each alert. |

---

## Simple Flow Diagram

```mermaid
flowchart TD
    A[Guest submits survey] --> B[Bronze guest feedback]
    B --> C[Silver feedback flatten]
    C --> D[Gold feedback fact]
    D --> E[Marketing Platinum detractor mart]
    E --> F{Pending Platinum low NPS alert?}
    F -- No --> G[No AI action]
    F -- Yes --> H[Build AI prompt with member, hotel, reservation, survey answers]
    H --> I[Microsoft Foundry / Azure OpenAI model]
    I --> J[Structured JSON response]
    J --> K[Save to ai_detractor_response]
    J --> L[Save audit to ai_detractor_delivery_audit]
    L --> M[Update alert delivery_status to SENT]
    K --> N[Manager-ready recovery action]
```

---

## Microsoft Foundry / Azure OpenAI Setup

### Platform

The implementation uses Microsoft Foundry / Azure OpenAI to call a deployed generative AI model from a Databricks notebook.

Microsoft Foundry is used for:

- model discovery and deployment
- endpoint management
- model access control
- monitoring and governance
- integration with application code through API/SDK endpoints

### Model

For the case-study implementation, the configured deployment name is:

```text
o4-mini
```

Recommended model configuration:

| Setting | Value |
|---|---|
| Provider | Azure OpenAI in Microsoft Foundry Models |
| Model / deployment name | `o4-mini` |
| Use case | Guest feedback summarization and response recommendation |
| API pattern | Chat Completions |
| API version used in notebook | `2024-12-01-preview` |
| Output format | JSON |
| Authentication | Databricks Secrets / Azure Key Vault, not hardcoded keys |

For a real production environment, the exact deployment name may be different depending on the model name selected in the Foundry portal. The notebook therefore uses a widget called `azure_openai_deployment` so the deployment name can be changed without editing the notebook code.

---

## Runtime Parameters in Databricks

The AI notebook is parameterized using Databricks widgets.

| Widget | Example Value | Purpose |
|---|---:|---|
| `process_date` | `2026-06-18` | Processes pending alerts for a specific survey date. |
| `delivery_channel` | `POC_CONSOLE` | Identifies how the alert is being delivered or tested. |
| `azure_openai_endpoint` | `https://<resource-name>.openai.azure.com/` | Azure OpenAI endpoint from Foundry/Azure portal. |
| `azure_openai_deployment` | `o4-mini` | Model deployment name. |
| `azure_openai_api_version` | `2024-12-01-preview` | API version used by the OpenAI SDK. |
| `azure_openai_key` | Secret value | API key, preferably loaded from Databricks Secrets. |
| `use_mock_ai_when_no_key` | `true` | Allows demo execution without a real key. |

### Production Secret Handling

Do not commit API keys to GitHub.

Recommended production approach:

```python
azure_openai_key = dbutils.secrets.get(
    scope="strawberry-scope",
    key="azure-openai-key"
)

azure_openai_endpoint = dbutils.secrets.get(
    scope="strawberry-scope",
    key="azure-openai-endpoint"
)
```

---

## AI Client Implementation

The Databricks notebook uses the Azure OpenAI client from the OpenAI Python SDK.

```python
from openai import AzureOpenAI

client = AzureOpenAI(
    api_key=azure_openai_key,
    azure_endpoint=azure_openai_endpoint,
    api_version=azure_openai_api_version
)
```

The model call is made using the deployment name from the widget:

```python
raw = client.chat.completions.create(
    model=azure_openai_deployment,
    messages=[
        {
            "role": "system",
            "content": "You are a hotel customer recovery assistant. Return valid JSON only."
        },
        {
            "role": "user",
            "content": prompt
        }
    ],
    max_completion_tokens=2000
).choices[0].message.content
```

---

## Prompt Design

The prompt gives the model only the context needed for service recovery.

### Prompt Inputs

- member name
- member id
- member status
- hotel name
- reservation number
- submitted timestamp
- alert reason
- lowest survey score
- all survey questions and answers

### Expected JSON Output

```json
{
  "ai_summary": "short issue summary",
  "severity": "Low, Medium, High, or Critical",
  "recommended_action": "specific manager action",
  "outreach_message": "polite customer response"
}
```

The notebook also stores `raw_ai_response` for traceability.

---

## Sample Input

Example Platinum detractor alert:

| Field | Example |
|---|---|
| Member | Sofia Hansen |
| Status | Platinum |
| Hotel | Strawberry Oslo |
| Reservation | `RES-OSL-002` |
| NPS score | `3` |
| Other feedback | Breakfast score `5`; improvement comment: `Noise from corridor` |

Constructed survey detail text:

```text
Q1: How likely are you to recommend Strawberry to a friend or colleague? | Answer: 3
Q2: How satisfied were you with breakfast? | Answer: 5
Q3: What could we improve? | Answer: Noise from corridor
```

---

## Sample AI Result

```json
{
  "ai_summary": "Platinum member reported disturbance from corridor noise during stay.",
  "severity": "Medium",
  "recommended_action": "Property manager should inspect corridor noise sources, reinforce quiet hours, and provide the guest with a goodwill gesture such as loyalty points or a complimentary service.",
  "outreach_message": "Dear Sofia Hansen, thank you for your honest feedback. We are sorry that corridor noise affected your recent stay at Strawberry Oslo. Our property team will review this immediately and follow up with an appropriate recovery action."
}
```

This result is stored in `ai_detractor_response` and can be used by a property manager, CRM process, webhook, event stream, or future email workflow.

---

## Output Table: `ai_detractor_response`

| Column | Description |
|---|---|
| `alert_id` | Unique alert id from Marketing mart. |
| `feedback_id` | Survey feedback id. |
| `member_id` | Member id. |
| `reservation_no` | Reservation number. |
| `submitted_on` | Survey submission timestamp. |
| `member_name` | Full member name. |
| `member_status` | Loyalty status, expected `Platinum` for this use case. |
| `hotel_name` | Derived readable hotel name. |
| `survey_details` | Combined dynamic survey question/answer text. |
| `ai_summary` | Short AI-generated issue summary. |
| `severity` | `Low`, `Medium`, `High`, or `Critical`. |
| `recommended_action` | Recommended manager action. |
| `outreach_message` | Draft guest-facing response. |
| `raw_ai_response` | Original raw model response for traceability. |
| `created_time_utc` | AI response creation timestamp. |

---

## Audit Table: `ai_detractor_delivery_audit`

| Column | Description |
|---|---|
| `audit_id` | Unique audit row id. |
| `alert_id` | Alert being processed. |
| `feedback_id` | Feedback being processed. |
| `member_id` | Member id. |
| `delivery_channel` | Demo or target delivery channel. |
| `delivery_status` | `SUCCESS` or `FAILED`. |
| `error_message` | Error detail if processing failed. |
| `processed_time_utc` | Processing timestamp. |

---

## Error Handling and Safety

The implementation includes basic safeguards:

1. If no pending alerts exist for the date, the notebook exits cleanly.
2. If no real Azure OpenAI key is available, demo mode can use deterministic mock output.
3. The model is instructed to return JSON only.
4. The notebook attempts to parse JSON even if the model returns extra text.
5. Invalid or missing severity values are normalized to `Medium`.
6. Success and failure rows are written to the audit table.
7. Only successful alerts are marked as `SENT`.
8. Secrets are expected to be stored in Databricks Secrets / Azure Key Vault, not Git.

---

## Why This Is Useful for Strawberry

The AI Detractor Response Agent gives Strawberry a repeatable service-recovery process for high-value members.

Benefits:

- faster response to important guest dissatisfaction cases
- consistent issue summaries and severity classification
- manager-ready recommended action
- reusable guest outreach message
- audit trail for every processed alert
- reduced duplicate processing through `delivery_status`
- extensible design for future webhook, event stream, CRM, or email integration

---

## Future Production Enhancements

For a real production deployment, the following can be added:

1. Replace `POC_CONSOLE` with actual delivery channels such as Logic Apps, Event Grid, Service Bus, or CRM API.
2. Add human approval before sending guest-facing messages.
3. Store prompt version and model version with every AI response.
4. Add model monitoring for malformed JSON, high error rates, and repeated issue types.
5. Add PII redaction or masking if messages are sent outside the secure analytics environment.
6. Add retry logic for transient API failures.
7. Add role-based access controls around AI output tables.
