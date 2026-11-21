BARCLAYS FX OPTION — 500 RECORD SYNTHETIC TEST PACK

Files:
  trades-500.jsonl  : 500 records; each line has record_no, scenario, expected,
                      delay_seconds, trade_id, message_id, kafka_key, payload.
                      payload is a JSON string (deliberately malformed for malformed scenario).
  dataset-index.csv : 500-row human-readable manifest.
  demo-pipeline.py  : dataset-driven Kafka publishing script.

Counts:
  valid              320  -> expected CONFIRMED
  delayed             10  -> expected CONFIRMED (3-second delay before publishing)
  missing_field       45  -> expected EXCEPTION (notionalCurrency removed)
  invalid_reference   45  -> expected EXCEPTION (unknown counterparty ID)
  missing_template    45  -> expected EXCEPTION (templateHint NO_TEMPLATE)
  duplicate           20  -> expected DEDUPLICATED (exact replay of prior valid messageId/payload)
  malformed           15  -> expected DLQ (truncated JSON)
  TOTAL              500

SETUP (from project root on Windows PowerShell):
  mkdir dataset -Force
  Copy trades-500.jsonl to project_root/dataset/trades-500.jsonl
  Copy demo-pipeline.py to project_root/scripts/demo-pipeline.py

RUN:
  python scripts/demo-pipeline.py --smoke
  python scripts/demo-pipeline.py --all --verify

IMPORTANT:
- This dataset is a test fixture based on the previously shared event contract and
  demo script, not a verified export of the complete current Java application.
- Existing producer CLI must support JSONL envelope with key, headers, payload, scenario.
- Missing-field and invalid-reference classification depends on actual backend validation
  and reference_data; a missing required field could be sent to DLQ rather than EXCEPTION.
- Malformed JSON is injected directly into Kafka with kafka-console-producer because the
  Java producer may refuse malformed input before publishing. This tests raw ingestion.
- Duplicate records should be deduplicated by messageId, not counted as new trades.
- The script does not reset offsets, delete DB records, replay DLQ, or clear Kafka topics.
- The script submits messages; optional --verify samples API results. It does not
  establish all expected outcomes or automatically verify DLQ/work-item/dashboard.
- For technical-failure and replay demonstration, inspect your app's supported
  failure/replay mechanism and use the Review & DLQ page manually after fixing the cause.
- Existing CouchDB reference data must contain PTY-BANK-001 and PTY-CP-101.
- Some Java producer validations might reject invalid records before Kafka. If a batch
  fails, inspect the producer logs and adjust only the relevant scenario or route.
- Each execution generates fresh message/trade IDs to avoid previous-run collisions.
- Never run 'docker compose down -v' for demo cleanup.
