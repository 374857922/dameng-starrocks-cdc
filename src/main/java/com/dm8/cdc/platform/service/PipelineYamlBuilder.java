package com.dm8.cdc.platform.service;

import com.dm8.cdc.flinksource.TiDbSelection;
import com.dm8.cdc.platform.model.PlatformModels;
import com.dm8.cdc.sink.starrocks.SqlServerStarRocksSinkFactory;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;
import java.util.regex.Pattern;

/**
 * 标准 Apache Flink CDC 3.7.0 Pipeline YAML 动态生成器。
 *
 * <p>【关键参数运维说明】
 * <ul>
 *   <li><b>源端适配：</b>MySQL 自动分配随机 {@code server-id} 区间避免主从冲突；PostgreSQL / 人大金仓自动规范化小写 {@code slot.name}。
 *   <li><b>StarRocks 目标端：</b>
 *       {@code sink.buffer-flush.max-bytes} 必须 >= {@code 67108864} (64MB，StarRocks 连接器强制下限)；
 *       当跨主机直连 BE 8040 时需将 {@code sink.at-least-once.use-transaction-stream-load} 设为 {@code false}，
 *       采用单次原子 Stream Load 避免 BE 上调用 FE 专有接口 {@code get_load_state} 报 404。
 *   <li><b>关系型目标端：</b>自动切换为通用 {@code sink.type: jdbc} 并填充对应 {@code dialect} 与 JDBC URL。
 *   <li><b>可复用导出：</b>生成的 YAML 与官方 {@code flink-cdc-3.7.0/bin/flink-cdc.sh} 100% 兼容，可直接导出到生产 Flink 集群运行。
 * </ul>
 */
public final class PipelineYamlBuilder {
    private static boolean supportsStarRocksTextLimit(String sourceConnector, String sinkType) {
        return "starrocks".equalsIgnoreCase(sinkType)
                && Set.of("dameng-debezium", "kingbase-debezium").contains(sourceConnector);
    }

    static boolean truncateStarRocksText(PlatformModels.SyncTaskConfig task, String sourceConnector, String sinkType) {
        return supportsStarRocksTextLimit(sourceConnector, sinkType)
                && !Boolean.FALSE.equals(task.truncateOversizedStarRocksText);
    }

    private PipelineYamlBuilder() {}

    static boolean usesJdbcSink(String sinkType) {
        return Set.of("dameng", "mysql", "postgres", "sqlserver", "kingbase", "tidb", "mariadb")
                .contains(sinkType);
    }

    static String starRocksSinkJdbcUrl(PlatformModels.DataSourceConfig sink) {
        return JdbcConnectionOptions.merge(sink, "jdbc:mysql://" + sink.host + ":" + sink.port);
    }

    /** 生成脱敏版标准 YAML（用于 Web 预览、导出和持久化存储，不泄露明文密码）。 */
    public static String buildYaml(
            PlatformModels.DataSourceConfig src,
            PlatformModels.DataSourceConfig sink,
            PlatformModels.SyncTaskConfig task) {
        return buildYaml(src, sink, task, true);
    }

    /**
     * 生成标准 Flink CDC 3.7.0 Pipeline YAML。
     *
     * @param maskSecrets true 表示将源/目标密码脱敏为占位符（对外展示/落盘）；false 仅用于内部提交 Flink 作业。
     */
    public static String buildYaml(
            PlatformModels.DataSourceConfig src,
            PlatformModels.DataSourceConfig sink,
            PlatformModels.SyncTaskConfig task,
            boolean maskSecrets) {

        return buildYaml(src, sink, task, maskSecrets, null);
    }

    public static String buildYaml(
            PlatformModels.DataSourceConfig src,
            PlatformModels.DataSourceConfig sink,
            PlatformModels.SyncTaskConfig task,
            boolean maskSecrets,
            PlatformModels.DataSourceConfig handoffKafka) {
        String srcType = normalizedType(src.type, "dameng");
        String sinkType = normalizedType(sink.type, "starrocks");
        if (task.postgresFencing
                && (!"postgres".equals(sinkType)
                        || task.autoCreateTable
                        || task.schemaChangeEnabled
                        || task.allowKeyless
                        || task.parallelism != 1
                        || TaskRunnerService.remoteCluster(task) != null))
            throw new IllegalArgumentException(
                    "PostgreSQL fencing requires embedded execution, parallelism 1, precreated keyed tables and disabled schema evolution");
        String sourceConnector = SourceConnectorManager.pipelineType(src, srcType);
        if (!Set.of(
                                "dameng",
                                "mysql",
                                "postgres",
                                "sqlserver",
                                "kingbase",
                                "oracle",
                                "mariadb",
                                "mongodb",
                                "oceanbase",
                                "tidb",
                                "db2",
                                "vitess")
                        .contains(srcType)
                || !Set.of(
                                "dameng",
                                "mysql",
                                "postgres",
                                "sqlserver",
                                "kingbase",
                                "starrocks",
                                "kafka",
                                "oceanbase",
                                "tidb",
                                "mariadb",
                                "doris",
                                "elasticsearch",
                                "fluss",
                                "hudi",
                                "iceberg",
                                "maxcompute",
                                "paimon")
                        .contains(sinkType)) {
            throw new IllegalArgumentException("不支持的数据源或目标库类型");
        }
        String srcPass = maskSecrets ? "${SOURCE_PASSWORD}" : src.password;
        String sinkPass = maskSecrets ? "${SINK_PASSWORD}" : sink.password;
        String pipelineName =
                (task.name == null || task.name.isBlank()) ? (srcType + " to " + sinkType + " Sync") : task.name;
        List<String> sourceTables = task.tables == null ? List.of() : task.tables;
        String startupMode = (task.startupMode == null || task.startupMode.isBlank()) ? "initial" : task.startupMode;

        StringBuilder sb = new StringBuilder();
        sb.append("# Generated by Flink CDC 3.7.0 Multi-Database Sync Platform\n");
        sb.append("# Source: ")
                .append(srcType)
                .append(" -> Sink: ")
                .append(sinkType)
                .append("\n\n");

        // -------- SOURCE --------
        sb.append("source:\n");
        sb.append("  type: ").append(sourceConnector).append("\n");
        sb.append("  name: ")
                .append(yamlScalar(src.name != null ? src.name : srcType + " Source"))
                .append("\n");
        if (ConnectorTypes.isTiDbCdc(src)) {
            appendTiDbCdcSource(sb, src, sourceTables, startupMode);
            if ("tidb".equals(sinkType)) TiDbMappingService.validateTargets(src, sink, task);
        } else if ("tidb".equals(srcType)) {
            appendTiDbSource(sb, task, sinkType, handoffKafka);
        } else if ("db2".equals(srcType)) {
            appendDb2Source(sb, src, srcPass, sourceTables, startupMode);
        } else if ("vitess".equals(srcType)) {
            appendVitessSource(sb, src, srcPass, task, sourceTables, startupMode);
        } else if ("mongodb".equals(srcType)) {
            DiagnosticService.validateDataSourceConfig(src);
            if (!Set.of("initial", "latest-offset").contains(startupMode)) {
                throw new IllegalArgumentException("MongoDB 支持 initial 和 latest-offset 启动模式");
            }
            if (task.parallelism > 1) {
                throw new IllegalArgumentException("MongoDB 联调任务的并行度须为 1");
            }
            String databasePrefix = src.databaseName.trim() + ".";
            if (sourceTables.isEmpty()
                    || sourceTables.stream()
                            .anyMatch(table -> !table.startsWith(databasePrefix)
                                    || !table.substring(databasePrefix.length()).matches("[A-Za-z0-9_-]+"))) {
                throw new IllegalArgumentException("请选择该 MongoDB 数据库下的集合");
            }
            sb.append("  hosts: ")
                    .append(yamlScalar(src.host.trim() + ":" + src.port))
                    .append("\n");
            if (!isBlank(src.username)) {
                sb.append("  username: ").append(yamlScalar(src.username)).append("\n");
                sb.append("  password: ").append(yamlScalar(srcPass)).append("\n");
                sb.append("  connection.options: ")
                        .append(yamlScalar("authSource=admin"))
                        .append("\n");
            }
            sb.append("  tables: ")
                    .append(yamlScalar(String.join(",", sourceTables)))
                    .append("\n");
            sb.append("  scan.startup.mode: ").append(yamlScalar(startupMode)).append("\n");
        } else {
            String sourceHost = src.host;
            int sourcePort = src.port;
            if ("oceanbase".equals(srcType)) {
                if (!Set.of("initial", "latest-offset").contains(startupMode)) {
                    throw new IllegalArgumentException("OceanBase 支持 initial 和 latest-offset 启动模式");
                }
                var endpoint = DiagnosticService.oceanBaseReplicationEndpoint(src.loadUrl);
                sourceHost = endpoint.host();
                sourcePort = endpoint.port();
                if (sourceTables.isEmpty()
                        || task.tablePrimaryKeys == null
                        || sourceTables.stream().anyMatch(table -> task.tablePrimaryKeys
                                .getOrDefault(table, List.of())
                                .isEmpty())) {
                    throw new IllegalArgumentException("OceanBase 首版仅支持通过选表器加入的有主键表");
                }
            }
            sb.append("  hostname: ").append(yamlScalar(sourceHost)).append("\n");
            sb.append("  port: ").append(sourcePort).append("\n");
            sb.append("  username: ").append(yamlScalar(src.username)).append("\n");
            sb.append("  password: ").append(yamlScalar(srcPass)).append("\n");
            sb.append("  tables: ")
                    .append(yamlScalar(String.join(",", sourceTables)))
                    .append("\n");
            sb.append("  scan.startup.mode: ").append(yamlScalar(startupMode)).append("\n");
            sb.append("  schema-change.enabled: ")
                    .append(task.schemaChangeEnabled)
                    .append("\n");
            sb.append("  server-time-zone: ")
                    .append(DiagnosticService.serverTimeZone(src))
                    .append("\n");
        }

        switch (srcType) {
            case "dameng":
                sb.append("  database-name: ")
                        .append(yamlScalar(isBlank(src.databaseName) ? "DAMENG" : src.databaseName))
                        .append("\n");
                if ("specific-offset".equalsIgnoreCase(startupMode) && task.specificScn >= 0) {
                    sb.append("  scan.startup.specific-offset.scn: ")
                            .append(task.specificScn)
                            .append("\n");
                }
                sb.append("  snapshot.chunk.size: ")
                        .append(task.snapshotChunkSize >= 0 ? task.snapshotChunkSize : 100000)
                        .append("\n");
                if (task.snapshotChunkSleepMs > 0) {
                    sb.append("  snapshot.chunk-sleep-ms: ")
                            .append(task.snapshotChunkSleepMs)
                            .append("\n");
                }
                break;
            case "oceanbase":
            case "mariadb":
            case "mysql":
                int sidStart = task.groupServerId >= TaskGroups.FIRST_SERVER_ID
                        ? task.groupServerId
                        : 5400 + ThreadLocalRandom.current().nextInt(1, 4000);
                int range = task.groupServerId >= TaskGroups.FIRST_SERVER_ID ? TaskGroups.SERVER_IDS_PER_GROUP : 5;
                sb.append("  server-id: ")
                        .append(yamlScalar(sidStart + "-" + (sidStart + range - 1)))
                        .append("\n");
                var mysqlOptions = JdbcConnectionOptions.normalized(src);
                appendSourceJdbcProperties(sb, mysqlOptions);
                String sslMode = mysqlOptions.get("sslMode");
                if (sslMode != null) {
                    String mode = sslMode.toUpperCase(Locale.ROOT);
                    if (!Set.of("DISABLED", "PREFERRED", "REQUIRED", "VERIFY_CA", "VERIFY_IDENTITY")
                            .contains(mode)) {
                        throw new IllegalArgumentException(
                                "MySQL CDC 的 sslMode 支持 DISABLED、PREFERRED、REQUIRED、VERIFY_CA、VERIFY_IDENTITY");
                    }
                    sb.append("  debezium.database.ssl.mode: ")
                            .append(yamlScalar(mode.toLowerCase(Locale.ROOT)))
                            .append("\n");
                }
                break;
            case "postgres":
                String pgSlot = replicationSlotName("postgres", task.id);
                sb.append("  slot.name: ").append(yamlScalar(pgSlot)).append("\n");
                if (task.groupParentId != null) {
                    sb.append("  debezium.publication.name: ")
                            .append(yamlScalar(TaskGroups.publication(pgSlot)))
                            .append("\n");
                    sb.append("  debezium.publication.autocreate.mode: filtered\n");
                }
                sb.append("  decoding.plugin.name: \"pgoutput\"\n");
                sb.append("  table-id.include-database: true\n");
                break;
            case "kingbase":
                if (!"initial".equals(startupMode) || task.parallelism > 1 || !isBlank(task.remoteFlinkCluster)) {
                    throw new IllegalArgumentException("Kingbase Debezium 仅支持内置 Flink、并行度 1 和 initial 启动");
                }
                String kbSlot = replicationSlotName("kingbase", task.id);
                sb.append("  database-name: ")
                        .append(yamlScalar(isBlank(src.databaseName) ? "test" : src.databaseName))
                        .append("\n");
                sb.append("  slot.name: ").append(yamlScalar(kbSlot)).append("\n");
                if (task.groupParentId != null)
                    sb.append("  publication.name: ")
                            .append(yamlScalar(TaskGroups.publication(kbSlot)))
                            .append("\n");
                sb.append("  decoding.plugin.name: \"syslogical_output\"\n");
                sb.append("  poll-interval-ms: ")
                        .append(task.pollIntervalMs > 0 ? task.pollIntervalMs : 1000)
                        .append("\n");
                break;
            case "oracle":
                if (!Set.of("initial", "latest-offset", "snapshot").contains(startupMode)) {
                    throw new IllegalArgumentException("Oracle 启动模式支持 initial、latest-offset 和 snapshot");
                }
                sb.append("  database: ").append(yamlScalar(src.databaseName)).append("\n");
                sb.append("  jdbc.url: ")
                        .append(yamlScalar(DiagnosticService.buildJdbcUrl(src)))
                        .append("\n");
                break;
            case "sqlserver":
                appendSourceJdbcProperties(sb, JdbcConnectionOptions.normalized(src));
                break;
            default:
                break;
        }
        if (task.snapshotBatchDelayMs < 0 || task.snapshotBatchDelayMs > 5000)
            throw new IllegalArgumentException("快照批次间隔须为 0–5000 毫秒");
        if (task.snapshotBatchDelayMs > 0
                && Set.of("kingbase-debezium", "dameng-debezium").contains(sourceConnector))
            sb.append("  snapshot.batch-delay-ms: ")
                    .append(task.snapshotBatchDelayMs)
                    .append("\n");
        if (supportsStarRocksTextLimit(sourceConnector, sinkType)) {
            // StarRocks auto-created STRING columns are VARCHAR(1048576) bytes; fail with table/column/key instead.
            sb.append("  debezium.string-max-bytes: ")
                    .append(com.dm8.cdc.util.Utf8TextLimit.STARROCKS_MAX_BYTES)
                    .append("\n");
            if (truncateStarRocksText(task, sourceConnector, sinkType)) {
                sb.append("  debezium.truncate-oversized-strings: true\n");
            }
        }

        // -------- SINK --------
        sb.append("\nsink:\n");
        if ("doris".equals(sinkType)) {
            if (task.dlqEnabled) {
                throw new IllegalArgumentException("死信文件功能适用于 JDBC 目标库");
            }
            DiagnosticService.validateDataSourceConfig(sink);
            sb.append("  type: doris\n");
            sb.append("  name: ")
                    .append(yamlScalar(sink.name != null ? sink.name : "Doris Sink"))
                    .append("\n");
            sb.append("  fenodes: ").append(yamlScalar(sink.loadUrl.trim())).append("\n");
            sb.append("  jdbc-url: ")
                    .append(yamlScalar(DiagnosticService.buildJdbcUrl(sink)))
                    .append("\n");
            sb.append("  username: ").append(yamlScalar(sink.username)).append("\n");
            sb.append("  password: ").append(yamlScalar(sinkPass)).append("\n");
            sb.append("  table.create.properties.replication_num: ")
                    .append(Math.max(1, task.replicationNum))
                    .append("\n");
        } else if (ConnectorTypes.NON_JDBC_SINKS.contains(sinkType) || "oceanbase".equals(sinkType)) {
            if (task.dlqEnabled) {
                throw new IllegalArgumentException("死信文件功能适用于 JDBC 目标库");
            }
            DiagnosticService.validateDataSourceConfig(sink);
            appendOfficialSink(sb, sink, sinkType, sinkPass);
        } else if ("starrocks".equals(sinkType)) {
            if (task.dlqEnabled) {
                throw new IllegalArgumentException("死信文件功能适用于 JDBC 目标库");
            }
            String loadUrl = isBlank(sink.loadUrl) ? (sink.host + ":8040") : sink.loadUrl.trim();
            String starRocksConnector =
                    "sqlserver".equals(srcType) ? SqlServerStarRocksSinkFactory.IDENTIFIER : "starrocks";
            sb.append("  type: ").append(starRocksConnector).append("\n");
            sb.append("  name: ")
                    .append(yamlScalar(sink.name != null ? sink.name : "StarRocks Sink"))
                    .append("\n");
            sb.append("  jdbc-url: ")
                    .append(yamlScalar(starRocksSinkJdbcUrl(sink)))
                    .append("\n");
            sb.append("  load-url: ").append(yamlScalar(loadUrl)).append("\n");
            sb.append("  username: ").append(yamlScalar(sink.username)).append("\n");
            sb.append("  password: ").append(yamlScalar(sinkPass)).append("\n");
            sb.append("  sink.buffer-flush.interval-ms: ")
                    .append(task.flushIntervalMs > 0 ? task.flushIntervalMs : 2000)
                    .append("\n");
            sb.append("  sink.buffer-flush.max-bytes: 67108864\n");
            String labelPrefix = starRocksLabelPrefix(task.id);
            if (!maskSecrets)
                labelPrefix += "_"
                        + java.util
                                .UUID
                                .randomUUID()
                                .toString()
                                .replace("-", "")
                                .substring(0, 16);
            sb.append("  sink.label-prefix: ").append(yamlScalar(labelPrefix)).append("\n");
            sb.append("  sink.properties.strict_mode: true\n");
            sb.append("  sink.properties.max_filter_ratio: 0\n");
            sb.append("  sink.at-least-once.use-transaction-stream-load: false\n");
            sb.append("  table.create.properties.replication_num: ")
                    .append(Math.max(1, task.replicationNum))
                    .append("\n");
            if (task.starRocksBuckets < 1 || task.starRocksBuckets > 128)
                throw new IllegalArgumentException("StarRocks buckets must be 1–128");
            sb.append("  table.create.num-buckets: ")
                    .append(task.starRocksBuckets)
                    .append("\n");
        } else {
            // Universal multi-dialect JDBC Pipeline Sink (mysql / postgres / sqlserver /
            // dameng / kingbase)
            sb.append("  type: jdbc\n");
            sb.append("  name: ")
                    .append(yamlScalar(sink.name != null ? sink.name : sinkType + " JDBC Sink"))
                    .append("\n");
            sb.append("  dialect: ").append(yamlScalar(sinkType)).append("\n");
            sb.append("  url: ")
                    .append(yamlScalar(DiagnosticService.buildJdbcUrl(sink)))
                    .append("\n");
            sb.append("  username: ").append(yamlScalar(sink.username)).append("\n");
            sb.append("  password: ").append(yamlScalar(sinkPass)).append("\n");
            sb.append("  sink.batch-size: ")
                    .append(task.sinkBatchSize > 0 ? task.sinkBatchSize : 1000)
                    .append("\n");
            sb.append("  sink.flush-interval-ms: ")
                    .append(task.flushIntervalMs > 0 ? task.flushIntervalMs : 2000)
                    .append("\n");
            if (task.sinkBatchSize > 100000
                    || task.sinkBatchMaxMiB < 1
                    || task.sinkEventMaxMiB < task.sinkBatchMaxMiB
                    || task.sinkEventMaxMiB > 64)
                throw new IllegalArgumentException("JDBC 批量上限 100000 行，字节限制必须满足 1 MiB <= 批量 <= 单事件 <= 64 MiB");
            sb.append("  sink.batch-max-bytes: ")
                    .append(task.sinkBatchMaxMiB * 1048576L)
                    .append("\n");
            sb.append("  sink.event-max-bytes: ")
                    .append(task.sinkEventMaxMiB * 1048576L)
                    .append("\n");
            sb.append("  auto-create-table: ")
                    .append(!ConnectorTypes.isTiDbHandoffSource(src) && task.autoCreateTable)
                    .append("\n");
            if (task.dlqEnabled) {
                sb.append("  sink.dlq-enabled: true\n");
            }
            if (task.allowKeyless) sb.append("  sink.allow-keyless: true\n");
            if (task.postgresFencing) sb.append("  sink.postgres-fence: MANAGED_LEASE_REQUIRED\n");
            sb.append("  ignore-drop-column: ").append(task.ignoreDropColumn).append("\n");
        }

        // -------- TRANSFORM (地市标识注入 / 字段改写 / 联合主键 / 行过滤) --------
        appendTransformSection(sb, sourceTables, task, ConnectorTypes.isTiDbCdc(src));

        // -------- ROUTE --------
        if (!"kafka".equals(sinkType) && !sourceTables.isEmpty()) {
            sb.append("\nroute:\n");
        }
        for (String srcTable : "kafka".equals(sinkType) ? List.<String>of() : sourceTables) {
            String trimmed = srcTable.trim();
            if (trimmed.isEmpty()) {
                continue;
            }
            String sinkTable = resolveTargetTable(task, sinkType, trimmed);
            // For postgres/sqlserver 3-part source tables (db.schema.table), match TableId
            // reliably
            String routeSource = trimmed;
            sb.append("  - source-table: ").append(yamlScalar(routeSource)).append("\n");
            sb.append("    sink-table: ").append(yamlScalar(sinkTable)).append("\n");
            if (sinkTable.contains("<>")) {
                sb.append("    replace-symbol: \"<>\"\n");
            }
        }

        // -------- PIPELINE --------
        sb.append("\npipeline:\n");
        sb.append("  name: ").append(yamlScalar(pipelineName)).append("\n");
        sb.append("  parallelism: ").append(Math.max(1, task.parallelism)).append("\n");
        sb.append("  schema.change.behavior: ")
                .append(task.schemaChangeEnabled ? "evolve" : "ignore")
                .append("\n");
        sb.append("  local-time-zone: Asia/Shanghai\n");

        return sb.toString();
    }

    private static void appendTiDbSource(
            StringBuilder sb,
            PlatformModels.SyncTaskConfig task,
            String sinkType,
            PlatformModels.DataSourceConfig kafka) {
        var handoff = task.tiDbHandoff;
        if (handoff == null
                || handoff.confirmedAt() <= 0
                || handoff.schemas().isEmpty()
                || kafka == null
                || !"kafka".equalsIgnoreCase(kafka.type)
                || !handoff.kafkaDataSourceId().equals(kafka.id)) {
            throw new IllegalArgumentException("TiDB 任务需要已确认且包含表结构的全量交接");
        }
        if (!Set.of("starrocks", "mysql").contains(sinkType) || task.parallelism != 1) {
            throw new IllegalArgumentException("TiDB 联调仅支持 StarRocks 或 MySQL 目标，并行度须为 1");
        }
        DiagnosticService.validateDataSourceConfig(kafka);
        if (!handoff.topic().equals(kafka.databaseName.trim())) {
            throw new IllegalArgumentException("Kafka Topic 配置已变更，请重新交接");
        }
        sb.append("  kafka.bootstrap.servers: ")
                .append(yamlScalar(kafka.host.trim() + ":" + kafka.port))
                .append("\n");
        sb.append("  kafka.topic: ").append(yamlScalar(handoff.topic())).append("\n");
        sb.append("  handoff.id: ")
                .append(yamlScalar(handoff.clusterId() + "/" + handoff.topicId() + "/" + handoff.tso() + "/"
                        + handoff.preparedAt()))
                .append("\n");
        sb.append("  handoff.tso: ").append(yamlScalar(handoff.tso())).append("\n");
        sb.append("  handoff.offset: ").append(handoff.firstOffset()).append("\n");
        try {
            String json = new com.fasterxml.jackson.databind.ObjectMapper().writeValueAsString(handoff.schemas());
            sb.append("  handoff.schemas: ").append(yamlScalar(json)).append("\n");
        } catch (com.fasterxml.jackson.core.JsonProcessingException e) {
            throw new IllegalStateException("无法生成 TiDB 表结构配置", e);
        }
    }

    private static void appendTiDbCdcSource(
            StringBuilder sb, PlatformModels.DataSourceConfig src, List<String> tables, String startupMode) {
        DiagnosticService.validateDataSourceConfig(src);
        requireStartupMode(startupMode, Set.of("initial", "latest-offset"), "TiDB CDC");
        String database = TiDbSelection.database(tables);
        sb.append("  pd-addresses: ")
                .append(yamlScalar(DiagnosticService.tiDbPdAddresses(src.loadUrl)))
                .append("\n");
        sb.append("  database-name: ").append(yamlScalar(database)).append("\n");
        sb.append("  tables: ").append(yamlScalar(String.join(",", tables))).append("\n");
        sb.append("  scan.startup.mode: ").append(yamlScalar(startupMode)).append("\n");
    }

    private static void appendSourceJdbcProperties(StringBuilder sb, Map<String, String> options) {
        options.forEach((key, value) -> sb.append("  jdbc.properties.")
                .append(key)
                .append(": ")
                .append(yamlScalar(value))
                .append("\n"));
    }

    private static void appendDb2Source(
            StringBuilder sb,
            PlatformModels.DataSourceConfig src,
            String password,
            List<String> tables,
            String startupMode) {
        DiagnosticService.validateDataSourceConfig(src);
        requireStartupMode(startupMode, Set.of("initial", "latest-offset"), "Db2");
        requireQualifiedTables(tables, null, "Db2 源表须为 SCHEMA.TABLE");
        sb.append("  hostname: ").append(yamlScalar(src.host.trim())).append("\n");
        sb.append("  port: ").append(src.port).append("\n");
        sb.append("  username: ").append(yamlScalar(src.username)).append("\n");
        sb.append("  password: ").append(yamlScalar(password)).append("\n");
        sb.append("  database-name: ")
                .append(yamlScalar(src.databaseName.trim()))
                .append("\n");
        sb.append("  tables: ").append(yamlScalar(String.join(",", tables))).append("\n");
        sb.append("  scan.startup.mode: ").append(yamlScalar(startupMode)).append("\n");
        sb.append("  server-time-zone: ")
                .append(DiagnosticService.serverTimeZone(src))
                .append("\n");
    }

    private static void appendVitessSource(
            StringBuilder sb,
            PlatformModels.DataSourceConfig src,
            String password,
            PlatformModels.SyncTaskConfig task,
            List<String> tables,
            String startupMode) {
        DiagnosticService.validateDataSourceConfig(src);
        requireStartupMode(startupMode, Set.of("latest-offset"), "Vitess");
        if (task.parallelism > 1) {
            throw new IllegalArgumentException("Vitess 任务的并行度须为 1");
        }
        String keyspace = src.databaseName.trim();
        requireQualifiedTables(tables, keyspace, "请选择该 Vitess Keyspace 下的表");
        var grpc = DiagnosticService.hostPortEndpoint(src.loadUrl, "Vitess VTGate gRPC 地址须为 host:port");
        sb.append("  hostname: ").append(yamlScalar(grpc.host())).append("\n");
        sb.append("  port: ").append(grpc.port()).append("\n");
        sb.append("  keyspace: ").append(yamlScalar(keyspace)).append("\n");
        sb.append("  tables: ").append(yamlScalar(String.join(",", tables))).append("\n");
        if (!isBlank(src.username)) {
            sb.append("  username: ").append(yamlScalar(src.username)).append("\n");
            sb.append("  password: ").append(yamlScalar(password)).append("\n");
        }
        sb.append("  scan.startup.mode: ").append(yamlScalar(startupMode)).append("\n");
    }

    private static void appendOfficialSink(
            StringBuilder sb, PlatformModels.DataSourceConfig sink, String sinkType, String password) {
        sb.append("  type: ").append(sinkType).append("\n");
        sb.append("  name: ")
                .append(yamlScalar(isBlank(sink.name) ? sinkType + " Sink" : sink.name))
                .append("\n");
        boolean hiveMetastore = !isBlank(sink.host);
        switch (sinkType) {
            case "kafka":
                sb.append("  properties.bootstrap.servers: ")
                        .append(yamlScalar(sink.host.trim() + ":" + sink.port))
                        .append("\n");
                sb.append("  topic: ")
                        .append(yamlScalar(sink.databaseName.trim()))
                        .append("\n");
                sb.append("  value.format: debezium-json\n");
                sb.append("  sink.add-tableId-to-header-enabled: true\n");
                break;
            case "elasticsearch":
                sb.append("  hosts: ")
                        .append(yamlScalar("http://" + sink.host.trim() + ":" + sink.port))
                        .append("\n");
                sb.append("  version: ")
                        .append(isBlank(sink.databaseName) ? "7" : sink.databaseName.trim())
                        .append("\n");
                appendOptionalCredentials(sb, sink, password, "username", "password");
                break;
            case "fluss":
                sb.append("  bootstrap.servers: ")
                        .append(yamlScalar(sink.host.trim() + ":" + sink.port))
                        .append("\n");
                if (!isBlank(sink.username)) {
                    sb.append("  properties.client.security.protocol: sasl\n");
                    sb.append("  properties.client.security.sasl.mechanism: PLAIN\n");
                    appendOptionalCredentials(
                            sb,
                            sink,
                            password,
                            "properties.client.security.sasl.username",
                            "properties.client.security.sasl.password");
                }
                break;
            case "hudi":
                sb.append("  path: ").append(yamlScalar(sink.uri.trim())).append("\n");
                sb.append("  hoodie.table.type: MERGE_ON_READ\n");
                break;
            case "iceberg":
                sb.append("  catalog.properties.type: ")
                        .append(hiveMetastore ? "hive" : "hadoop")
                        .append("\n");
                sb.append("  catalog.properties.warehouse: ")
                        .append(yamlScalar(sink.uri.trim()))
                        .append("\n");
                if (hiveMetastore) {
                    sb.append("  catalog.properties.uri: ")
                            .append(yamlScalar(metastoreUri(sink)))
                            .append("\n");
                }
                break;
            case "paimon":
                sb.append("  catalog.properties.metastore: ")
                        .append(hiveMetastore ? "hive" : "filesystem")
                        .append("\n");
                sb.append("  catalog.properties.warehouse: ")
                        .append(yamlScalar(sink.uri.trim()))
                        .append("\n");
                if (hiveMetastore) {
                    sb.append("  catalog.properties.uri: ")
                            .append(yamlScalar(metastoreUri(sink)))
                            .append("\n");
                }
                break;
            case "maxcompute":
                sb.append("  access-id: ").append(yamlScalar(sink.username)).append("\n");
                sb.append("  access-key: ").append(yamlScalar(password)).append("\n");
                sb.append("  endpoint: ").append(yamlScalar(sink.uri.trim())).append("\n");
                sb.append("  project: ")
                        .append(yamlScalar(sink.databaseName.trim()))
                        .append("\n");
                break;
            case "oceanbase":
                sb.append("  url: ")
                        .append(yamlScalar(DiagnosticService.buildJdbcUrl(sink)))
                        .append("\n");
                sb.append("  username: ").append(yamlScalar(sink.username)).append("\n");
                sb.append("  password: ").append(yamlScalar(password)).append("\n");
                break;
            default:
                throw new IllegalArgumentException("不支持的目标连接器: " + sinkType);
        }
    }

    private static void appendOptionalCredentials(
            StringBuilder sb, PlatformModels.DataSourceConfig ds, String password, String userKey, String passwordKey) {
        if (!isBlank(ds.username)) {
            sb.append("  ")
                    .append(userKey)
                    .append(": ")
                    .append(yamlScalar(ds.username))
                    .append("\n");
            sb.append("  ")
                    .append(passwordKey)
                    .append(": ")
                    .append(yamlScalar(password))
                    .append("\n");
        }
    }

    private static String metastoreUri(PlatformModels.DataSourceConfig ds) {
        return "thrift://" + ds.host.trim() + ":" + ds.port;
    }

    private static void requireStartupMode(String mode, Set<String> allowed, String label) {
        if (!allowed.contains(mode)) {
            throw new IllegalArgumentException(label + " 支持的启动模式: " + String.join("、", allowed));
        }
    }

    /** Requires exact two-part names, optionally inside one schema or keyspace. */
    private static void requireQualifiedTables(List<String> tables, String namespace, String message) {
        if (tables.isEmpty()
                || tables.stream().anyMatch(table -> {
                    int dot = table.indexOf('.');
                    return dot < 1
                            || dot == table.length() - 1
                            || table.indexOf('.', dot + 1) >= 0
                            || (namespace != null && !table.substring(0, dot).equals(namespace))
                            || !table.matches("[A-Za-z0-9_$#.]+");
                })) {
            throw new IllegalArgumentException(message);
        }
    }

    public static String resolveTargetTable(PlatformModels.SyncTaskConfig task, String sinkType, String table) {
        String namespace = isBlank(task.targetDatabase)
                ? defaultTargetNs(normalizedType(sinkType, "starrocks"))
                : task.targetDatabase.trim();
        String custom = task.customMappings == null ? null : task.customMappings.get(table);
        if (!isBlank(custom)) {
            custom = custom.trim();
            return custom.contains(".") ? custom : namespace + "." + custom;
        }
        String prefix = task.tablePrefix == null ? "" : task.tablePrefix.trim();
        String leaf = extractTableLeaf(table);
        if (leaf.contains("*") || leaf.contains("[") || leaf.contains("\\")) {
            return namespace + "." + prefix + "<>";
        }
        return namespace + "." + prefix + (task.lowerCaseTableName ? leaf.toLowerCase(Locale.ROOT) : leaf);
    }

    private static final Pattern SAFE_COLUMN_IDENT = Pattern.compile("^[A-Za-z_][A-Za-z0-9_]{0,63}$");

    /**
     * 生成标准 Apache Flink CDC 3.7.0 {@code transform} 规则段：
     * 支持地市编码/地市名称常量列注入或同名列改写、自动将地市编码并入每张表的联合主键（防 13 地市主键冲突）、
     * 自定义 SQL 投影表达式及行级过滤条件（{@code filter}）。
     */
    private static void appendTransformSection(
            StringBuilder sb, List<String> sourceTables, PlatformModels.SyncTaskConfig task, boolean tiKv) {
        boolean hasCityCol = !isBlank(task.cityTagColumn);
        boolean hasCityNameCol = !isBlank(task.cityNameColumn);
        boolean hasCustomProj = !isBlank(task.customProjection);
        boolean hasFilter = !isBlank(task.rowFilter);
        boolean hasTableColumns = task.tableColumns != null && !task.tableColumns.isEmpty();
        if (hasTableColumns && !sourceTables.containsAll(task.tableColumns.keySet())) {
            throw new IllegalArgumentException("字段映射必须属于所选源表");
        }
        if (!hasCityCol && !hasCityNameCol && !hasCustomProj && !hasFilter && !hasTableColumns) {
            return;
        }

        String cityCol = hasCityCol ? validateColumnIdent(task.cityTagColumn.trim(), "地市编码列名") : null;
        String cityNameCol = hasCityNameCol ? validateColumnIdent(task.cityNameColumn.trim(), "地市名称列名") : null;

        List<String> projItems = new ArrayList<>();
        if (hasCustomProj) {
            projItems.add(task.customProjection.trim());
        } else {
            projItems.add("*");
        }
        if (cityCol != null) {
            String val = task.cityTagValue == null ? "" : task.cityTagValue.trim();
            projItems.add("'" + escapeSqlStringLiteral(val) + "' AS " + cityCol);
        }
        if (cityNameCol != null) {
            String val = task.cityNameValue == null ? "" : task.cityNameValue.trim();
            projItems.add("'" + escapeSqlStringLiteral(val) + "' AS " + cityNameCol);
        }

        sb.append("\ntransform:\n");
        for (String srcTable : sourceTables) {
            String trimmed = srcTable == null ? "" : srcTable.trim();
            if (trimmed.isEmpty()) {
                continue;
            }
            Map<String, String> columns = hasTableColumns ? task.tableColumns.get(trimmed) : null;
            List<String> projection = new ArrayList<>(projItems);
            List<String> keys =
                    task.tablePrimaryKeys == null ? List.of() : task.tablePrimaryKeys.getOrDefault(trimmed, List.of());
            boolean mapped = columns != null && !columns.isEmpty();
            if (mapped) {
                if (keys.isEmpty() || keys.stream().anyMatch(k -> !columns.containsKey(k))) {
                    throw new IllegalArgumentException("字段映射须保留全部源主键列: " + trimmed);
                }
                var names = new java.util.HashSet<String>();
                if (cityCol != null) names.add(cityCol.toLowerCase(Locale.ROOT));
                if (cityNameCol != null) names.add(cityNameCol.toLowerCase(Locale.ROOT));
                var entries = new ArrayList<String>();
                columns.forEach((source, target) -> {
                    validateColumnIdent(source, "源字段");
                    validateColumnIdent(target, "目标字段");
                    if (!names.add(target.toLowerCase(Locale.ROOT))) {
                        throw new IllegalArgumentException("目标字段重复: " + target);
                    }
                    // TiColumnInfo uses CIStr.getL(), whereas information_schema preserves spelling.
                    String input = tiKv ? source.toLowerCase(Locale.ROOT) : source;
                    entries.add("`" + input + "` AS `" + target + "`");
                });
                projection.remove(0);
                projection.addAll(0, entries);
            } else if (!hasCityCol && !hasCityNameCol && !hasCustomProj && !hasFilter) {
                continue;
            }
            sb.append("  - source-table: ").append(yamlScalar(trimmed)).append("\n");
            sb.append("    projection: ")
                    .append(yamlScalar(String.join(", ", projection)))
                    .append("\n");
            if (hasFilter) {
                sb.append("    filter: ")
                        .append(yamlScalar(task.rowFilter.trim()))
                        .append("\n");
            }
            boolean appendCity = cityCol != null && task.appendCityTagToPrimaryKey;
            if (!keys.isEmpty() && (mapped || appendCity)) {
                Set<String> outputKeys = new LinkedHashSet<>();
                if (appendCity) outputKeys.add(cityCol);
                for (String key : keys) {
                    if (!isBlank(key) && (!appendCity || !key.trim().equalsIgnoreCase(cityCol))) {
                        outputKeys.add(mapped ? columns.get(key) : key.trim());
                    }
                }
                sb.append("    primary-keys: ")
                        .append(yamlScalar(String.join(",", outputKeys)))
                        .append("\n");
            }
            if (cityCol != null) {
                sb.append("    description: ")
                        .append(yamlScalar("Inject city tag " + cityCol + "="
                                + (task.cityTagValue == null ? "" : task.cityTagValue.trim())))
                        .append("\n");
            }
        }
    }

    private static String validateColumnIdent(String col, String fieldLabel) {
        if (!SAFE_COLUMN_IDENT.matcher(col).matches()) {
            throw new IllegalArgumentException(fieldLabel + " 仅允许字母、数字和下划线且不能以数字开头: " + col);
        }
        return col;
    }

    private static String escapeSqlStringLiteral(String s) {
        return s.replace("'", "''");
    }

    private static String extractTableLeaf(String full) {
        int lastDot = full.lastIndexOf('.');
        return lastDot >= 0 ? full.substring(lastDot + 1) : full;
    }

    static String starRocksLabelPrefix(String id) {
        if (id == null || id.isBlank()) return "dsp_preview";
        try {
            byte[] hash = java.security.MessageDigest.getInstance("SHA-256")
                    .digest(id.getBytes(java.nio.charset.StandardCharsets.UTF_8));
            return "dsp_" + java.util.HexFormat.of().formatHex(hash, 0, 16);
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    private static String normalizedType(String type, String defaultType) {
        String normalized = type == null ? defaultType : type.trim().toLowerCase(Locale.ROOT);
        return "postgresql".equals(normalized) ? "postgres" : normalized;
    }

    private static String defaultTargetNs(String sinkType) {
        switch (sinkType) {
            case "postgres":
            case "kingbase":
                return "public";
            case "sqlserver":
                return "dbo";
            case "dameng":
                return "SYSDBA";
            default:
                return "ods_test";
        }
    }

    static String replicationSlotName(String type, String taskId) {
        return switch (type) {
            case "kingbase" -> sanitizeSlot("dbz_kb_" + (taskId != null ? taskId : "kb"));
            case "postgres" -> sanitizeSlot("flink_cdc_" + (taskId != null ? taskId : "pg"));
            default -> throw new IllegalArgumentException("源类型没有平台管理的复制槽");
        };
    }

    private static String sanitizeSlot(String raw) {
        return raw.toLowerCase(Locale.ROOT).replaceAll("[^a-z0-9_]", "_");
    }

    private static boolean isBlank(String s) {
        return s == null || s.isBlank();
    }

    static String yamlScalar(String val) {
        if (val == null) return "\"\"";
        return "\"" + val.replace("\\", "\\\\").replace("\"", "\\\"") + "\"";
    }
}
