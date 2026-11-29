# Kingbase real CDC stress

The dedicated workflow runs one million and ten million initial rows on isolated GitHub-hosted Linux runners, using the same pinned Kingbase V8R6 and StarRocks fixtures and packaged Flink CDC as the acceptance gate. No production database is touched.

- Bounded server-side seed transactions; full ordered SHA-256 over every row and all fixture columns after snapshot, committed CRUD/rollback, sustained updates, offline changes and restore.
- Five minutes of continuous committed UPDATE batches, transaction markers, producer and end-to-end marker visibility rates; full digest validation after drain. These rates are fixture-specific, not a general production SLA.
- Poll Linux RSS and Java 17 G1 heap usage via jcmd for both Flink and isolated capture worker, and replication-slot retained/unconfirmed WAL bytes. Values are sampled peaks, not exact maxima.
- Kill Flink and descendants after a fresh checkpoint, apply offline inserts/updates/deletes and rollback, resume retained checkpoint, verify complete parity and a new checkpoint.
- Require observed heap samples from both process generations and final active slot unconfirmed WAL <=64 MiB (test threshold, not a universal production limit). Retained WAL is reported separately because physical recycling can lag.
- Publish phases.csv, samples.jsonl, summary.json and Failsafe XML even on failure. Inspect runner resources before interpreting throughput; 10M may hit hosted runner disk/time capacity.
