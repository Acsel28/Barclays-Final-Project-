# dlq-harness

**This is a test harness, not production code.**

It consumes `trade.raw` with its own group ID (`dlq-harness-group`) and exercises
the retry/DLQ pipeline built in `capstone-events-common`. Its purpose is to
demonstrate Phase 4 (retry + DLQ) before M3's real ingestion consumer exists.

M3: copy the `@KafkaListener` pattern and the `ErrorHandlerConfig` bean into
`services/trade-processing-service`. This harness can then be deleted or kept
as shadow traffic.

The listener references its stage factory via `containerFactory = "ingestionListenerContainerFactory"`.
Do **not** use `@KafkaListener(errorHandler = "...")` for a `DefaultErrorHandler`;
that attribute expects a `KafkaListenerErrorHandler` and fails at startup.

Harness-only extras:
- `simulateTimeout=true` header → throws `TransientProcessingException` once, then passes on retry.
- `harnessExhaust=true` header → throws `TransientProcessingException` on every attempt, so you can observe 3 retries (1s/2s/4s) then DLQ with `retryCount=3`.
