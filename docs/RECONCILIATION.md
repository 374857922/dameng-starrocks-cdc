# DataSyncPilot V0.3 reconciliation

## Contract

The read-only check uses two ordered JDBC cursors, merges canonical keys and hashes each field independently (typed null/text/binary/scalar framing and SHA-256), then aggregates 10,000 distinct keys per segment. Counts cover the whole scan; at most the first 500 differences and 10,000 segment records are returned, also bounded by aggregate key-text budgets (32,768 and 262,144 UTF-16 code units respectively). The console exports a read-only JSON report without repair proofs; it may contain sensitive business keys. It streams CLOB/VARCHAR and BLOB/bytes through 8 KiB buffers where the driver supports streaming; a driver can still buffer data internally. This is a complete scan, not an indexed incremental/hash pushdown engine. DB query timeout 120 seconds per statement; use a maintenance window for large tables.

- 1–4 key columns: exact decimal/integer and ordinary strings. Single numeric tokens remain decimal strings; string/composite tokens are JSON arrays of strings (including numeric components). Both sides must have exactly the mapped physical PK. MySQL uses CAST AS BINARY and PostgreSQL convert_to UTF8 for text order. Other dialects use native order; non-monotonic or duplicate keys fail closed. Case/space-insensitive point lookups that resolve a different canonical key fail.
- Null differs from empty, text differs from binary, decimal scale is normalized, CLOB equals identical VARCHAR, BLOB equals identical VARBINARY. Timestamp precision, time zones, padding/collation and floating-point mappings need domain-specific verification. No JSON/complex-type equivalence guarantee.
- Explicit single-table routing and column mapping only. No multi-source aggregation/filter/projection.
- Read-only comparison while CDC runs may show lag; source/target snapshots are not a synchronized distributed snapshot.

## Repair safety

Check first. The returned difference entries include a content/configuration proof for source-present rows. A repair request must include `keys`, `expected` (key to proof), and `confirmQuiesced: true` along with exactly the same scope. Admin only; all external writers and relevant jobs must be stopped by the operator. The server preflights all entries then rechecks each immediately before write. Proofs are content guards, not signed approval tokens. Target-only entries are never removed. JDBC target writes run in one transaction and each row is read back before commit; StarRocks writes one row at a time and may partially commit on error. On any failure, rerun a full comparison. There is no automatic rollback for external writers, no distributed lock and no cross-database atomic commit.

Repair materializes one row at a time (4 MiB binary or 4M UTF-16 code units per field, 16 MiB aggregate text/binary budget). Oversize repair fails rather than truncates. The result includes inserted/updated/verified counts. For critical deployments, perform independent backup and verification before resuming sync.

## Remaining gates

Test DM8/Kingbase/StarRocks collation, LOB drivers, physical PK metadata and write conversion in licensed environments. Add durable report history, expiring signed/owned preview plans, approval roles, scheduled incremental comparison, metrics/alerts, external writer coordination and timestamp/SCN-aligned consistency boundaries. No automatic target-only deletion.

V0.3.1 API update: direct `/heal` is disabled. Use the server-issued manual preview ID and approved repair plan described in [QUALITY_CENTER.md](QUALITY_CENTER.md); internal ParityService still performs the content checks and read-back verification.
