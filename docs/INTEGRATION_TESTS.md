# DataSyncPilot database acceptance suite

The `jdbc-integration` Maven profile runs real JDBC target tests (not mocks). GitHub Actions starts isolated MySQL 8.4 and PostgreSQL 16 service containers, runs each independently and requires at least four tests with zero skips. Default `mvn clean verify` remains database-free.

## Local licensed database acceptance

Use a dedicated disposable database/account/schema, never production. The suite creates uniquely named `dsp_it_*` tables, performs test DML, then drops only its own tables. The account needs create/drop table, DML and metadata privileges inside that namespace; do not use SYSDBA on a shared database. A killed test may leave its uniquely named fixture for operator cleanup.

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

## Assertions

| Case | Expected |
| --- | --- |
| Same-order replay across two real writer instances | exactly two final rows, correct composite key migration, deleted row absent, null and decimal preserved |
| Large Unicode (>1 MiB UTF-8) + deterministic 1 MiB binary | exact equality and no truncation |
| Declared composite key missing physically | DDL metadata handler rejects before DML |
| SQLSTATE 22 data rejection | earlier row committed, failing incident isolated, later row absent, close cannot retry; corrected event sequence produces exactly three rows |

These are **target sink integration tests**. They do not start Flink, read source redo/binlog, prove checkpoint restoration, certify domestic databases or exercise StarRocks Stream Load. The corrected event test supplies a corrected event explicitly, not an automatic source replay.

## Next end-to-end gate

Use authorized DM8/Kingbase source instances and StarRocks/JDBC targets with independently verified test data. Required scenarios: initial snapshot and changes during snapshot, source commit/rollback, inserts/updates/deletes including PK changes, large CLOB/BLOB and literal placeholders, actual kill/restart from retained checkpoint, target interruption, source interruption, DDL, and exact final source/target parity after quiescing writes. Record engine version, driver and vendor JAR hashes, event/offset observations, checkpoint ID, counts, canonical row hashes, lag and error results. No real source capture certification until those tests run successfully.
