# Large-volume stability acceptance (V0.4.6)

## Writer controls
JDBC only: default sink.batch-size as before, sink.batch-max-bytes=8388608 (8 MiB), sink.event-max-bytes=33554432 (32 MiB). The UI exposes both MiB budgets. Both UPDATE images and event metadata are accounted for. A valid oversized batch event is written alone; an event over the single-event ceiling fails the writer, never drops data or advances a successful checkpoint. The maximum configurable event size is 64 MiB, batch rows are capped at 100000. Estimates describe serialized payload and overhead, not a hard JVM heap bound; decoding, JDBC driver copies, network buffers, capture queues and concurrent writers need additional headroom. Start with 1000 rows / 2–8 MiB per writer, tune against measured DB throughput and p99. Other sinks retain their native limits. An ambiguous JDBC commit now fails immediately instead of blindly retrying inside the writer; recovery from the last checkpoint may replay data, not end-to-end exactly-once.

Flink sink metric subgroup datasyncpilotJdbc: bufferedBytes, peakBufferedBytes, bufferedEvents, committedEvents, committedBatches, retries, flushFailures, lastFlushMillis. Counters are per writer lifetime; lastFlushMillis is a sample, not p99. Local checkpoint scanning is streaming with a bounded entry count and no automatic deletion.

## Real JDBC CI stress
Dedicated MySQL 8.4 and PostgreSQL 16 services. Each database runs four independent writer instances under a 512 MiB JVM heap, 1000000 initial rows, 20% mixed update/delete, 10000 final-state replay events, 128 rows with large Unicode and 256 KiB binary payloads, server-side connection termination/reconnect, plus at least 60 seconds of repeated updates over 2000 keys. Exact final key, revision, text and binary content verified via bounded keyset pagination. No performance SLA is inferred from shared CI. JSON report includes throughput, elapsed time, estimated per-writer buffer peak, committed counts, sampled heap/GC and reconnect results. CI fails if any test fails/skips; report is uploaded as artifact. A JDBC writer fixture is NOT a full CDC source/Flink cluster throughput test.

Manual GitHub Actions workflow_dispatch supports stress_rows 1000–10000000, stress_writers 1–16, soak_seconds 15–3600; defaults for manual run are 1M rows, 4 writers and 300s. Start 1M, then 5M/10M after sizing storage; 10M may exceed timeout or runner capacity. Use dedicated databases; never point stress tests at production. Local example (after configuring all CDC_IT_* variables and installing drivers):
```bash
export CDC_IT_ALLOW_DDL=YES
export CDC_STRESS_ROWS=1000000
export CDC_STRESS_WRITERS=4
export CDC_STRESS_SOAK_SECONDS=600
mvn -B -ntp -Pjdbc-stress verify
```
Environment CDC_IT_DIALECT=mysql/postgres, CDC_IT_URL, CDC_IT_USER, CDC_IT_PASSWORD, CDC_IT_NAMESPACE. Report target/stress-report.json. No credentials or row payloads are deliberately written in report.

## Licensed domestic CDC full pipeline stress
Existing cdc-e2e profile: real DM8 or Kingbase -> packaged Flink CDC process -> StarRocks/MySQL/Postgres, actual checkpoint and forced JVM termination, offline changes and restore. Extend seed with CDC_E2E_BULK_ROWS (0 default, max 10M), CDC_E2E_PHASE_MINUTES (3 default, max 90); uses 1000-row source transactions, mixed incremental update/delete/insert before restart and offline bursts, SHA-256 ordered content comparison with fixed 2048-key windows instead of loading a full table into memory. Existing CDC_E2E_* endpoint variables/explicit DDL consent apply. Requires separately provisioned vendor drivers, CDC privileges, redo/WAL retention, isolated target and replication slot cleanup. Keep test logs private, monitor disk space. No verified DM8/Kingbase/StarRocks throughput result until actual deployment runs. No automatic production workload, SLA or 24h guarantee.

## Scale-up gate
1. 1M CI per database (each commit): no mismatch; record retries and measurements. For fast local development, set CDC_STRESS_ROWS=100000.
2. 1M/5M/10M manual: compare source/target counts and full digest, record event throughput, peak heap, GC, target transaction times and resource utilization.
3. 2–24h dedicated environment: mixed CDC workload, slow target, network interruption, restart, checkpoint disk growth, source log retention, parallel tasks and multi-worker totals. Observe per-process RSS, JVM/GC, backpressure and checkpoint age; stop before resource exhaustion. For StarRocks track Stream Load size, retries/labels, FE/BE compaction and load queue. Set thresholds from measured baseline rather than claiming a universal TPS.

CI #46 baseline: MySQL 8.4 passed all 4 stress cases, 1,210,000 committed events in 120.947 s (10,004 events/s), 900,000 exact final rows, 512 MiB max heap, 126.05 MiB sampled heap peak in 60-second soak, one deliberate reconnect. PostgreSQL passed the concurrent/large-payload/soak scenarios but failed the deliberate backend termination case due to pgjdbc 42.7.5 BatchResultHandler.isAutoCommit AssertionError. The fix only converts the exact driver assertion with a confirmed closed PostgreSQL connection in executeBatch (before COMMIT) to a reconnectable SQL exception; unrelated assertions fail closed, ambiguous commits still never retry. Transaction setup must succeed before connection publication; empty flush calls no longer overwrite timing, and maxFlushMillis measures the maximum nonempty flush over writer lifetime. Partial JSON is printed even if a stress case fails; the CI pass gate is unchanged. Re-test required.
