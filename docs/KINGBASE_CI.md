# KingbaseES V8R6 real-container CDC CI

The two original RestCloud Debezium 1.9.7 JARs are copied byte-for-byte from the owner's private restcloud-etl-v4.3 repository (commit 291bd6da85b5c3251f3bc2600e0c16a01c797691). Root vendor/ is private-source only; Maven stages the two files into target/vendor/ without filtering and without adding them to the application classpath. Keep the repository private and comply with vendor license terms. Never publish the JARs or license in public artifacts.

Default CI uses the community mirror huas/kingbase:v008r006c009b0014_single_x86_v1 pinned by manifest digest sha256:c9e9fdb309b6b18f022e16a8cc4ea91108bf1e609e3ac134e0050a82a01ed5d9, linux/amd64, same version family as the local V8R6C9B14 test. Source: https://hub.docker.com/r/huas/kingbase/tags . This is a third-party image, not independently authenticated vendor distribution; run only on disposable GitHub-hosted runners with synthetic credentials. No privileged mode, host mounts, host network or Docker socket; direct database initialization under the kingbase user. A valid license is still required; no license modification or bypass. For an authorized official archive, optionally set secret KINGBASE_CI_IMAGE_URL and vars KINGBASE_CI_IMAGE_SHA256 and KINGBASE_CI_IMAGE_TAG. No connector download secret is required.

Two jobs run 1k and 100k fixture rows with actual syslogical_output slot preflight, PostgreSQL mode, real StarRocks 4.1.4, strict load duplicate-label check, full snapshot, CRUD, rollback, offline changes, forced JVM termination and checkpoint restore with final digest. Test failure is not skipped. Community image startup, licensing and compatibility are not yet verified. See workflow logs. Official archive startup may also require adjustments; no bypass of license checks.

## Oracle 兼容模式验收

在隔离的金仓实例中启用逻辑复制，通过现有 `cdc-e2e` 测试配置指定源和目标。启用以下环境变量后，测试会先核验服务端版本与兼容模式，再创建临时表。

```bash
export CDC_E2E_KINGBASE_ORACLE_TYPES=YES
export CDC_E2E_KINGBASE_EXPECT_VERSION=V008R006C007B0012PSC001
mvn -B -Pcdc-e2e verify
```

验收覆盖 `GENERATED ALWAYS AS IDENTITY` 的历史 ID 导入和自动生成 ID、`NUMBER(18,4)`、`CLOB`、事务回滚、强制退出后的检查点恢复，以及恢复后的源目标内容校验。版本门槛使用服务器实际返回值。同模式下其他构建的测试结果单独记录。
