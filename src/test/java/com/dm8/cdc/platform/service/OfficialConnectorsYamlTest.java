package com.dm8.cdc.platform.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.dm8.cdc.platform.model.PlatformModels.DataSourceConfig;
import com.dm8.cdc.platform.model.PlatformModels.SyncTaskConfig;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.flink.cdc.cli.parser.YamlPipelineDefinitionParser;
import org.apache.flink.cdc.common.configuration.ConfigOption;
import org.apache.flink.cdc.common.configuration.Configuration;
import org.apache.flink.cdc.common.factories.DataSinkFactory;
import org.apache.flink.cdc.common.factories.DataSourceFactory;
import org.apache.flink.cdc.common.factories.Factory;
import org.apache.flink.cdc.composer.definition.PipelineDef;
import org.apache.flink.cdc.composer.utils.FactoryDiscoveryUtils;
import org.junit.jupiter.api.Test;

/** Every option the platform writes must be one the official connector factory accepts. */
class OfficialConnectorsYamlTest {
    private static final List<String> FORWARDED_PREFIXES = List.of(
            "catalog.properties.",
            "properties.",
            "table.properties.",
            "hoodie.",
            "sink.properties.",
            "table.create.properties.");

    @Test
    void serverTimeZoneIsValidatedAndIncludedInPositionIdentity() {
        var src = source("mysql");
        src.databaseName = "app";
        var dst = sink("mysql", d -> d.databaseName = "target");
        var t = task("app.orders");
        String original = TaskRunnerService.positionFingerprint(t, src, dst);
        src.serverTimeZone = null;
        assertEquals(original, TaskRunnerService.positionFingerprint(t, src, dst));
        src.serverTimeZone = "UTC";
        assertTrue(PipelineYamlBuilder.buildYaml(src, dst, t).contains("server-time-zone: UTC"));
        assertTrue(DiagnosticService.buildJdbcUrl(src).contains("serverTimezone=UTC"));
        assertFalse(original.equals(TaskRunnerService.positionFingerprint(t, src, dst)));
        var instant = java.time.Instant.parse("2026-01-01T00:00:00Z");
        assertTrue(DiagnosticService.matchesOffset("UTC", 0, instant));
        assertFalse(DiagnosticService.matchesOffset("Asia/Shanghai", 0, instant));
        assertTrue(DiagnosticService.matchesOffset("Asia/Shanghai", 28800, instant));
        src.serverTimeZone = "+08:00";
        assertTrue(DiagnosticService.buildJdbcUrl(src).contains("serverTimezone=%2B08%3A00"));
        src.serverTimeZone = "UTC&allowLoadLocalInfile=true";
        assertThrows(IllegalArgumentException.class, () -> DiagnosticService.buildJdbcUrl(src));
        src.serverTimeZone = "Invalid/Zone";
        assertThrows(IllegalArgumentException.class, () -> PipelineYamlBuilder.buildYaml(src, dst, t));
    }

    @Test
    void postgresRouteIncludesDatabaseAndAllStarRocksSourcesAreStrict() {
        var pg = source("postgres");
        pg.databaseName = "app";
        var sr = sink("starrocks", d -> {
            d.port = 9030;
            d.loadUrl = "localhost:8040";
        });
        var t = task("app.public.orders");
        t.id = "fixture-task";
        t.starRocksBuckets = 16;
        assertEquals(PipelineYamlBuilder.starRocksLabelPrefix(t.id), PipelineYamlBuilder.starRocksLabelPrefix(t.id));
        assertFalse(PipelineYamlBuilder.starRocksLabelPrefix(t.id)
                .equals(PipelineYamlBuilder.starRocksLabelPrefix("other-task")));
        String yaml = PipelineYamlBuilder.buildYaml(pg, sr, t);
        assertTrue(yaml.contains("table-id.include-database: true"));
        assertTrue(yaml.contains("sink.properties.strict_mode: true"));
        assertTrue(yaml.contains("sink.properties.max_filter_ratio: 0"));
        assertTrue(yaml.contains("table.create.num-buckets: 16"));
        t.starRocksBuckets = 0;
        assertThrows(IllegalArgumentException.class, () -> PipelineYamlBuilder.buildYaml(pg, sr, t));
    }

    @Test
    void officialSinksReceiveOnlyDeclaredOptions() throws Exception {
        var source = source("mysql");
        Map<String, DataSourceConfig> sinks = Map.of(
                "elasticsearch",
                        sink("elasticsearch", ds -> {
                            ds.port = 9200;
                            ds.databaseName = "8";
                        }),
                "fluss", sink("fluss", ds -> ds.port = 9123),
                "hudi",
                        sink("hudi", ds -> {
                            ds.host = "";
                            ds.uri = "/data/hudi";
                        }),
                "iceberg",
                        sink("iceberg", ds -> {
                            ds.host = "";
                            ds.uri = "/data/iceberg";
                        }),
                "paimon",
                        sink("paimon", ds -> {
                            ds.port = 9083;
                            ds.uri = "hdfs://nn:8020/paimon";
                        }),
                "maxcompute",
                        sink("maxcompute", ds -> {
                            ds.host = "";
                            ds.uri = "https://service.cn-hangzhou.maxcompute.aliyun.com/api";
                            ds.databaseName = "proj";
                        }),
                "oceanbase", sink("oceanbase", ds -> ds.port = 2881));
        for (var entry : sinks.entrySet()) {
            String yaml = PipelineYamlBuilder.buildYaml(source, entry.getValue(), task("APP.ORDERS"));
            PipelineDef def = parse(yaml);
            assertEquals(entry.getKey(), def.getSink().getType(), yaml);
            assertDeclared(
                    FactoryDiscoveryUtils.getFactoryByIdentifier(entry.getKey(), DataSinkFactory.class),
                    def.getSink().getConfig(),
                    yaml);
            assertFalse(yaml.contains("sink-secret"), "masked YAML must not leak the sink secret: " + yaml);
        }
    }

    @Test
    void lakehouseCatalogFollowsMetastoreHost() {
        var source = source("mysql");
        var paimon = sink("paimon", ds -> {
            ds.host = "";
            ds.uri = "/data/paimon";
        });
        String filesystem = PipelineYamlBuilder.buildYaml(source, paimon, task("APP.ORDERS"));
        assertTrue(filesystem.contains("catalog.properties.metastore: filesystem"), filesystem);
        assertFalse(filesystem.contains("thrift://"), filesystem);

        paimon.host = "hms.example.test";
        paimon.port = 9083;
        String hive = PipelineYamlBuilder.buildYaml(source, paimon, task("APP.ORDERS"));
        assertTrue(hive.contains("catalog.properties.metastore: hive"), hive);
        assertTrue(hive.contains("catalog.properties.uri: \"thrift://hms.example.test:9083\""), hive);

        var maxCompute = sink("maxcompute", ds -> {
            ds.host = "";
            ds.uri = "https://mc.example.test/api";
            ds.databaseName = "proj";
        });
        String masked = PipelineYamlBuilder.buildYaml(source, maxCompute, task("APP.ORDERS"));
        assertTrue(masked.contains("access-key: \"${SINK_PASSWORD}\""), masked);

        var dlqTask = task("APP.ORDERS");
        dlqTask.dlqEnabled = true;
        assertThrows(IllegalArgumentException.class, () -> PipelineYamlBuilder.buildYaml(source, paimon, dlqTask));
        paimon.uri = "";
        assertThrows(
                IllegalArgumentException.class,
                () -> PipelineYamlBuilder.buildYaml(source, paimon, task("APP.ORDERS")));
    }

    @Test
    void mysqlCompatibleSourcesApplyTlsModeToJdbcAndBinlog() throws Exception {
        var dst = sink("mysql", ds -> ds.port = 3306);
        var task = task("app.orders");
        for (String type : List.of("mysql", "mariadb", "oceanbase")) {
            var src = source(type);
            src.databaseName = "app";
            src.loadUrl = "localhost:2983";
            var defaults = parse(PipelineYamlBuilder.buildYaml(src, dst, task))
                    .getSource()
                    .getConfig()
                    .toMap();
            assertFalse(defaults.containsKey("debezium.database.ssl.mode"));

            src.jdbcParameters = Map.of("sslMode", "VERIFY_IDENTITY", "connectTimeout", "5000");
            var options = parse(PipelineYamlBuilder.buildYaml(src, dst, task))
                    .getSource()
                    .getConfig()
                    .toMap();
            assertEquals("VERIFY_IDENTITY", options.get("jdbc.properties.sslMode"));
            assertEquals("verify_identity", options.get("debezium.database.ssl.mode"));
            assertEquals("5000", options.get("jdbc.properties.connectTimeout"));

            src.jdbcParameters = Map.of("sslMode", "unknown");
            assertThrows(IllegalArgumentException.class, () -> PipelineYamlBuilder.buildYaml(src, dst, task));
        }
    }

    @Test
    void sqlServerToStarRocksSelectsSinkWithSqlServerDefaultHandling() throws Exception {
        var sqlServer = source("sqlserver");
        sqlServer.databaseName = "app";
        var starRocks = sink("starrocks", ds -> ds.loadUrl = "localhost:8040");
        var yaml = PipelineYamlBuilder.buildYaml(sqlServer, starRocks, task("app.dbo.orders"));
        var sink = parse(yaml).getSink();
        assertEquals("starrocks-sqlserver", sink.getType());
        assertDeclared(
                FactoryDiscoveryUtils.getFactoryByIdentifier(sink.getType(), DataSinkFactory.class),
                sink.getConfig(),
                yaml);

        var mysql = source("mysql");
        mysql.databaseName = "app";
        assertEquals(
                "starrocks",
                parse(PipelineYamlBuilder.buildYaml(mysql, starRocks, task("app.orders")))
                        .getSink()
                        .getType());
    }

    @Test
    void sqlServerSourceForwardsExplicitJdbcOptions() throws Exception {
        var src = source("sqlserver");
        src.databaseName = "app";
        src.port = 1433;
        var dst = sink("mysql", ds -> ds.port = 3306);
        var task = task("app.dbo.orders");

        var defaults = parse(PipelineYamlBuilder.buildYaml(src, dst, task))
                .getSource()
                .getConfig()
                .toMap();
        assertFalse(defaults.containsKey("jdbc.properties.trustServerCertificate"));

        src.jdbcParameters = Map.of("encrypt", "true", "trustservercertificate", "true", "socketTimeout", "30000");
        var options = parse(PipelineYamlBuilder.buildYaml(src, dst, task))
                .getSource()
                .getConfig()
                .toMap();
        assertEquals("true", options.get("jdbc.properties.encrypt"));
        assertEquals("true", options.get("jdbc.properties.trustServerCertificate"));
        assertEquals("30000", options.get("jdbc.properties.socketTimeout"));
    }

    @Test
    void officialFlinkSourcesReceiveOnlyDeclaredOptions() throws Exception {
        var sink = sink("mysql", ds -> ds.port = 3306);
        var db2 = source("db2");
        db2.port = 50000;
        db2.databaseName = "TESTDB";
        var vitess = source("vitess");
        vitess.port = 15306;
        vitess.databaseName = "commerce";
        vitess.loadUrl = "vtgate.example.test:15991";
        var tidb = source("tidb");
        tidb.captureEngine = "tidb-cdc";
        tidb.loadUrl = "pd1.example.test:2379, pd2.example.test:2379";

        Map<String, Object[]> cases = Map.of(
                "db2-cdc", new Object[] {db2, task("DB2INST1.ORDERS"), "initial"},
                "vitess-cdc", new Object[] {vitess, task("commerce.orders"), "latest-offset"},
                "tidb-cdc", new Object[] {tidb, task("app.orders"), "initial"});
        for (var entry : cases.entrySet()) {
            var task = (SyncTaskConfig) entry.getValue()[1];
            task.startupMode = (String) entry.getValue()[2];
            String yaml = PipelineYamlBuilder.buildYaml((DataSourceConfig) entry.getValue()[0], sink, task);
            PipelineDef def = parse(yaml);
            assertEquals(entry.getKey(), def.getSource().getType(), yaml);
            assertDeclared(
                    FactoryDiscoveryUtils.getFactoryByIdentifier(entry.getKey(), DataSourceFactory.class),
                    def.getSource().getConfig(),
                    yaml);
        }
        assertTrue(PipelineYamlBuilder.buildYaml(tidb, sink, task("app.orders"))
                .contains("pd-addresses: \"pd1.example.test:2379,pd2.example.test:2379\""));
    }

    @Test
    void sourceRestrictionsAreEnforcedBeforeSubmission() {
        var sink = sink("mysql", ds -> ds.port = 3306);
        var vitess = source("vitess");
        vitess.databaseName = "commerce";
        vitess.loadUrl = "vtgate.example.test:15991";
        var initial = task("commerce.orders");
        assertThrows(IllegalArgumentException.class, () -> PipelineYamlBuilder.buildYaml(vitess, sink, initial));
        var otherKeyspace = task("other.orders");
        otherKeyspace.startupMode = "latest-offset";
        assertThrows(IllegalArgumentException.class, () -> PipelineYamlBuilder.buildYaml(vitess, sink, otherKeyspace));

        var tidb = source("tidb");
        tidb.captureEngine = "tidb-cdc";
        tidb.loadUrl = "pd.example.test:2379";
        var twoTables = task("app.orders");
        twoTables.tables = List.of("app.orders", "app.users");
        assertTrue(PipelineYamlBuilder.buildYaml(tidb, sink, twoTables).contains("app.orders,app.users"));
        twoTables.tables = List.of("app.orders", "other.users");
        assertThrows(IllegalArgumentException.class, () -> PipelineYamlBuilder.buildYaml(tidb, sink, twoTables));
        tidb.loadUrl = "";
        assertThrows(IllegalArgumentException.class, () -> DiagnosticService.validateDataSourceConfig(tidb));

        var db2 = source("db2");
        assertThrows(IllegalArgumentException.class, () -> DiagnosticService.validateDataSourceConfig(db2));
    }

    @Test
    void tiKvUsesStableIndependentOffsetsAndOneDownstreamPipeline() throws Exception {
        var src = source("tidb");
        src.captureEngine = "tidb-cdc";
        src.loadUrl = "127.0.0.1:2379";
        var dst = sink("tidb", ds -> ds.databaseName = "ods");
        var t = task("app.orders");
        t.tables = List.of("app.orders", "app.users");
        t.customMappings = Map.of("app.orders", "ods.dc_orders", "app.users", "ods.dc_users");
        t.tableColumns = Map.of("app.orders", Map.of("OrderID", "order_id"), "app.users", Map.of("ID", "user_id"));
        t.tablePrimaryKeys = Map.of("app.orders", List.of("OrderID"), "app.users", List.of("ID"));
        t.tiDbTablePattern = "^dc_[a-z]+$";
        t.tiDbColumnPattern = "^[a-z]+_id$";
        for (String mode : List.of("initial", "latest-offset")) {
            t.startupMode = mode;
            String yaml = PipelineYamlBuilder.buildYaml(src, dst, t);
            var def = new YamlPipelineDefinitionParser().parse(yaml, FlinkRecovery.pipelineConfiguration());
            assertEquals("true", def.getSink().getConfig().toMap().get("auto-create-table"));
            assertEquals(mode, def.getSource().getConfig().toMap().get("scan.startup.mode"));
            var orders = def.getTransforms().stream().filter(d -> d.getSourceTable().equals("app.orders")).findFirst().orElseThrow();
            assertEquals("`orderid` AS `order_id`", orders.getProjection());
            assertEquals("order_id", orders.getPrimaryKeys());
            var composer = org.apache.flink.cdc.composer.flink.FlinkPipelineComposer.ofMiniCluster();
            try (var env = composer.getEnv()) {
                composer.compose(def);
                var graph = env.getStreamGraph();
                var ids = new HashSet<String>();
                var downstream = new HashSet<Integer>();
                for (int id : graph.getSourceIDs()) {
                    var node = graph.getStreamNode(id);
                    ids.add(node.getTransformationUID());
                    node.getOutEdges().forEach(edge -> downstream.add(edge.getTargetId()));
                }
                assertEquals(Set.of("dm8cdc-source-app.orders", "dm8cdc-source-app.users"), ids);
                assertEquals(1, downstream.size());
            }
            t.tables = List.of("app.users", "app.orders");
        }
        t.tableColumns = Map.of("app.orders", Map.of("OrderID", "Wrong"));
        assertThrows(IllegalArgumentException.class, () -> PipelineYamlBuilder.buildYaml(src, dst, t));
        t.tableColumns = Map.of();
        t.tiDbColumnPattern = "";
        t.customMappings = Map.of("app.orders", "ods.dc_users", "app.users", "ods.dc_users");
        assertThrows(IllegalArgumentException.class, () -> PipelineYamlBuilder.buildYaml(src, dst, t));
        t.tiDbTablePattern = "";
        t.customMappings = Map.of("app.orders", "app.users");
        dst.port = src.port;
        assertThrows(IllegalArgumentException.class, () -> PipelineYamlBuilder.buildYaml(src, dst, t));
    }

    @Test
    void tiKvSelectionLimitIncludesTheHundredthTable() throws Exception {
        var src = source("tidb");
        src.captureEngine = "tidb-cdc";
        src.loadUrl = "127.0.0.1:2379";
        var dst = sink("tidb", ds -> ds.databaseName = "ods");
        var t = task("app.t0");
        t.tables = java.util.stream.IntStream.range(0, 100).mapToObj(i -> "app.t" + i).toList();
        assertEquals(100, parse(PipelineYamlBuilder.buildYaml(src, dst, t)).getRoute().size());
        t.tables = java.util.stream.IntStream.range(0, 101).mapToObj(i -> "app.t" + i).toList();
        assertThrows(IllegalArgumentException.class, () -> PipelineYamlBuilder.buildYaml(src, dst, t));
    }

    private static void assertDeclared(Factory factory, Configuration config, String yaml) {
        Set<String> declared = new HashSet<>();
        for (ConfigOption<?> option : factory.requiredOptions()) {
            declared.add(option.key());
            assertTrue(config.contains(option), "missing required " + option.key() + " in\n" + yaml);
        }
        factory.optionalOptions().forEach(option -> declared.add(option.key()));
        for (String key : config.toMap().keySet()) {
            assertTrue(
                    declared.contains(key) || FORWARDED_PREFIXES.stream().anyMatch(key::startsWith),
                    factory.identifier() + " does not declare " + key + " in\n" + yaml);
        }
    }

    private static PipelineDef parse(String yaml) throws Exception {
        return new YamlPipelineDefinitionParser().parse(yaml, new Configuration());
    }

    private static SyncTaskConfig task(String table) {
        var task = new SyncTaskConfig();
        task.tables = List.of(table);
        task.tablePrimaryKeys = Map.of(table, List.of("ID"));
        return task;
    }

    private static DataSourceConfig source(String type) {
        var ds = new DataSourceConfig();
        ds.type = type;
        ds.host = "localhost";
        ds.port = 4000;
        ds.username = "reader";
        ds.password = "source-secret";
        return ds;
    }

    private static DataSourceConfig sink(String type, java.util.function.Consumer<DataSourceConfig> customizer) {
        var ds = new DataSourceConfig();
        ds.type = type;
        ds.name = type + " target";
        ds.host = "localhost";
        ds.port = 1234;
        ds.username = "writer";
        ds.password = "sink-secret";
        customizer.accept(ds);
        return ds;
    }
}
