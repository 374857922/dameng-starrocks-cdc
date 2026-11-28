# DataSyncPilot roadmap

V0.2 stabilization — initial work: bootstrap credentials, loopback listener, checkpoint preservation, cross-job selection, capture heap/queue limits, repeatable CI. Not a production certification.

## Remaining acceptance gates
- LOB: retain strict default; verify event SCN semantics and historical flashback before implementing SCN lookup; include literal placeholder values, concurrent updates/deletes, large multibyte values and BLOB.
- JDBC: keyless tables are not replay-safe; test duplicate/reorder recovery; add safe default and explicit opt-in policy after config migration review.
- Dead letters: persist stable event identity/source ordering and config/schema version; require target/source freshness comparison or repair from latest source, block stale writes. Do not replay against active competing writers.
- Checkpoints: validate actual metadata and referenced state on restore; test previous valid checkpoint fallback; implement explicit versioned lifecycle and disk retention without moving absolute state handles.
- Kingbase: investigate multi-batch durable acknowledgements without advancing replication slot ahead of completed checkpoints.
- Security: bounded in-flight login attempts, request size/time limits, log/DLQ redaction, trusted proxy deployment, key rotation and dependency/SBOM review.
- Integration: reproducible licensed DM8 and Kingbase environments, MySQL/Postgres/StarRocks, all types and DDL; failure injection; 72-hour soak.
- V0.3: incremental reconciliation/repair engine, consistent source/target comparison cuts, dry-run, audit and verification.
- V0.4: durable job registry, remote Flink job reconciliation, worker resource/lease management and metrics.
- V1.0: offline Linux/Windows/ARM64 packaging, dependency license validation, upgrade/rollback runbook.

Never report a connector as verified based only on a factory-loading test.
