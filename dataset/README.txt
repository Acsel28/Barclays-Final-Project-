BARCLAYS FX OPTION — BALANCED 500 RECORD SYNTHETIC TEST PACK (2026-11-22)

Files: trades-500.jsonl, dataset-index.csv, demo-pipeline.py, README.txt.

COUNTS (unchanged overall):
  valid: 320; delayed: 10; exception-target: 135; duplicate: 20; malformed/DLQ: 15; TOTAL: 500.

EXCEPTION-TARGET CATEGORIES (balanced):
  missing_economic_data: 13
  missing_static_data: 13
  template_issue: 13
  business_rule_failure: 12
  technical_processing_failure: 12
  counterparty_matching_dispute: 12
  invalid_trade_data: 12
  processing_delay: 12
  currency_amount_discrepancy: 12
  documentation_issue: 12
  compliance_review: 12

IMPORTANT ACCURACY NOTE:
These are synthetic INPUT SCENARIOS, NOT VERIFIED BACKEND CLASSIFICATIONS.
The Java backend's actual validators/classifier and reference_data were not provided.
Some scenario payloads may be rejected to DLQ, classified under a different exception,
or accepted, depending on deployed rules. In particular:
- technical_processing_failure: schema/timestamp anomalies test technical ingestion
  validation, not a real enrichment outage. Actual timeout needs fault injection.
- processing_delay: stale timestamps/dates simulate lateness; actual processing
  latency needs a delayed consumer or dependency, not just a JSON change.
- counterparty_matching_dispute and currency_amount_discrepancy: single-trade
  anomalies are proxies, not actual two-sided counterparty matching.
- business_rule_failure and compliance_review require backend rules/reference data.
- unsupported product may be rejected before business classification.
Do not report the labels as measured exception counts without observing APIs/DLQ.

The existing dataset-driven producer is retained with only smoke-test scenario names
and date/timestamp preservation updated. No backend code, Kafka offsets, topics,
CouchDB data, or Docker configuration are changed.

SETUP (project root):
  Put trades-500.jsonl in dataset/trades-500.jsonl
  Put demo-pipeline.py in scripts/demo-pipeline.py
  python scripts/demo-pipeline.py --smoke
  python scripts/demo-pipeline.py --all --verify

No DLQ replay is automated. For true coverage of all exception categories,
compare observed results against index CSV and adjust backend-supported
triggers only after inspecting the actual validation/classification logic.
