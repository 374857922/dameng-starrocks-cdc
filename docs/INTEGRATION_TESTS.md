# DataSyncPilot database acceptance suite

The `jdbc-integration` Maven profile runs real JDBC target tests (not mocks). When manually triggered via **Actions → DataSyncPilot CI → Run workflow**, GitHub Actions starts isolated MySQL 8.4 and PostgreSQL 16 service containers, runs each independently and requires at least six tests with zero skips. Default `mvn clean verify` remains database-free.

## Local licensed database acceptance

Use a dedicated disposable database/account/schema, never production. The suite creates uniquely named `dsp_it_*` tables and indexes, performs test DML, then drops only its own tables. The account needs create/drop table, create index, DML and metadata privileges inside that namespace; do not use SYSDBA on a shared database. A killed test may leave its uniquely named fixture for operator cleanup.

Linux/macOS example (adjust to your authorized test instance):

```bash
export CDC_IT_ALLOW_DDL=YES
export CDC_IT_DIALECT=dameng
export CDC_IT_URL='jdbc:dm://127.0.0.1:5236'
export CDC_IT_NAMESPACE=DSP_IT
export CDC_IT_USER=DSP_IT
read -rs -p 'Test password: ' CDC_IT_PASSWORD; echo
export CDC_IT_PASSWORD
mvn -B -ntp -Pjdbc-integration verify
unset CDC_IT_PASSWORD CDC_IT_ALLOW_DDL
```

For Kingbase use dialect `kingbase` and your `jdbc:kingbase8://host:port/db` URL/schema. SQL Server uses `sqlserver`; MySQL `mysql`; PostgreSQL `postgres`. The suite fails rather than skips when the explicitly selected database is inaccessible, a driver rejects its metadata, or the expected error classification is absent. Credentials come only from environment, never commit or upload local reports without inspection. CI uploads only disposable service database reports.

For DM8/Kingbase/SQL Server parity cases also set `CDC_IT_HOST`, `CDC_IT_PORT`, and `CDC_IT_DATABASE` to the same dedicated endpoint as the JDBC URL. String-key tests deliberately fail if the native ordering is incompatible.

## Assertions

| Case | Expected |
| --- | --- |
| Same-order replay across two real writer instances | exactly two final rows, correct composite key migration, deleted row absent, null and decimal preserved |
| Large Unicode (>1 MiB UTF-8) + deterministic 1 MiB binary | exact equality and no truncation |
| Declared composite key missing physically | DDL metadata handler rejects before DML |
| SQLSTATE 22 data rejection | earlier row committed, failing incident isolated, later row absent, close cannot retry; corrected event sequence produces exactly three rows |

Two additional real DB cases cover reconciliation with composite numeric and string keys, large text/binary values, stale preview rejection, verified repair and preservation of target-only rows. These are **target sink and reconciliation integration tests**. They do not start Flink, read source redo/binlog, prove checkpoint restoration, certify domestic databases or exercise StarRocks Stream Load. The corrected event test supplies a corrected event explicitly, not an automatic source replay.

## Next end-to-end gate

Use authorized DM8/Kingbase source instances and StarRocks/JDBC targets with independently verified test data. Required scenarios: initial snapshot and changes during snapshot, source commit/rollback, inserts/updates/deletes including PK changes, large CLOB/BLOB and literal placeholders, actual kill/restart from retained checkpoint, target interruption, source interruption, DDL, and exact final source/target parity after quiescing writes. Record engine version, driver and vendor JAR hashes, event/offset observations, checkpoint ID, counts, canonical row hashes, lag and error results. No real source capture certification until those tests run successfully.

## Domestic source end-to-end recovery test

A separate opt-in `cdc-e2e` profile starts the packaged application as a real child JVM. It supports DM8 or Kingbase source and StarRocks, MySQL or PostgreSQL target. It needs the already authorized/pinned vendor connector JAR in the normal deployment location and a correctly configured source logging/replication environment. The suite does not install vendor binaries or alter server-wide configuration.

Set the following environment variables for **isolated, dedicated test databases only**. No production connection is acceptable.

| Variable | Example / meaning |
|---|---|
| CDC_E2E_ALLOW_DDL | YES (explicit fixture DDL permission) |
| CDC_E2E_SOURCE_TYPE | dameng or kingbase |
| CDC_E2E_SOURCE_HOST / PORT | 127.0.0.1 / 5236 |
| CDC_E2E_SOURCE_DATABASE | DAMENG or the Kingbase database |
| CDC_E2E_SOURCE_NAMESPACE | dedicated existing source schema |
| CDC_E2E_SOURCE_USER / PASSWORD | test credentials |
| CDC_E2E_TARGET_TYPE | starrocks, mysql or postgres |
| CDC_E2E_TARGET_HOST / PORT | target JDBC endpoint |
| CDC_E2E_TARGET_DATABASE | existing test database |
| CDC_E2E_TARGET_NAMESPACE | existing target database/schema |
| CDC_E2E_TARGET_USER / PASSWORD | test credentials |
| CDC_E2E_TARGET_LOAD_URL | StarRocks only, e.g. 127.0.0.1:8040 |

Run `mvn -B -ntp -Pcdc-e2e verify` from the repository root (one integration profile at a time).
The test creates unique tables on both sides, seeds snapshot rows (including Unicode and CLOB/TEXT), runs real CDC, compares every field, tests committed/rolled-back transactions, waits for a completed checkpoint, kills the JVM and its descendants, writes during downtime, restarts with the same YAML/checkpoint directory, and requires exact parity including a deletion during downtime and a new completed checkpoint. A final post-recovery change must also arrive. It refuses to proceed when the process exits or an expected phase times out.

Only the tables actually created by this test are dropped in cleanup. Kingbase can leave a uniquely named replication slot `dbz_kb_<task-id>`; after all workers stop, inspect and remove that test-only slot using the DBA-approved command. Do not remove slots belonging to other jobs. If a test is interrupted, check for leftover child processes, fixture tables and that slot. The temporary working directory is private; YAML is deleted in finally, successful runs remove temporary checkpoints/logs, failed runs retain them for investigation and may contain sensitive data. Do not upload them publicly. The test uses a 256 KiB-class text fixture below StarRocks' 1 MiB limit. Strict LOB policy may intentionally fail if the vendor capture cannot provide complete data; this is a failed acceptance gate, not a reason to fall back silently.

This profile is not run automatically on GitHub-hosted runners (licensed source and vendor JAR are not present). It has been authored but not certified against real DM8/Kingbase here. It does not prove event-by-event exactly-once or cover 72-hour stress/DDL evolution/network partition yet.
