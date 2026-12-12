package com.dm8.cdc.platform.service;

import static org.junit.jupiter.api.Assertions.*;

import com.dm8.cdc.platform.model.PlatformModels.DataSourceConfig;
import com.dm8.cdc.platform.model.PlatformModels.SyncTaskConfig;
import com.dm8.cdc.platform.store.PlatformStore;
import com.dm8.cdc.sink.jdbc.JdbcDataSinkOptions;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.apache.flink.cdc.cli.parser.YamlPipelineDefinitionParser;
import org.apache.flink.cdc.common.configuration.Configuration;
import org.apache.flink.cdc.common.schema.Column;
import org.apache.flink.cdc.common.source.SupportedMetadataColumn;
import org.apache.flink.cdc.common.types.DataTypes;
import org.apache.flink.cdc.runtime.parser.TransformParser;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class OperationsFeaturesTest {
    @TempDir
    Path directory;

    @Test
    void flinkStatesRemainDistinctFromCaptureProgress() {
        assertEquals("STARTING", TaskRunnerService.platformStatus(org.apache.flink.api.common.JobStatus.INITIALIZING));
        assertEquals("RUNNING", TaskRunnerService.platformStatus(org.apache.flink.api.common.JobStatus.RUNNING));
        assertEquals("RESTARTING", TaskRunnerService.platformStatus(org.apache.flink.api.common.JobStatus.RESTARTING));
        assertEquals("FAILING", TaskRunnerService.platformStatus(org.apache.flink.api.common.JobStatus.FAILING));
        assertEquals("STOPPED", TaskRunnerService.platformStatus(org.apache.flink.api.common.JobStatus.CANCELED));
    }

    @Test
    void damengCaptureEngineSelectsPipelineWithoutChangingTarget() {
        var source = config("dameng");
        var sink = config("mysql");
        var task = new SyncTaskConfig();
        task.tables = List.of("APP.ORDERS");
        assertThrows(IllegalArgumentException.class, () -> PipelineYamlBuilder.buildYaml(source, sink, task));
        source.captureEngine = "logminer";
        assertThrows(IllegalArgumentException.class, () -> PipelineYamlBuilder.buildYaml(source, sink, task));
        source.captureEngine = "debezium";
        String yaml = PipelineYamlBuilder.buildYaml(source, sink, task);
        assertTrue(yaml.contains("type: dameng-debezium\n"));
        assertTrue(yaml.contains("type: jdbc\n"));
        assertFalse(yaml.contains("debezium.string-max-bytes"));
        assertTrue(yaml.contains("${SOURCE_PASSWORD}"));
        assertThrows(IllegalStateException.class, () -> SourceConnectorManager.validateInstalled(source));
        source.captureEngine = "unknown";
        assertThrows(IllegalArgumentException.class, () -> PipelineYamlBuilder.buildYaml(source, sink, task));
    }

    @Test
    void kingbaseUsesDebeziumAndASeparateReplicationSlot() {
        var source = config("kingbase");
        var sink = config("starrocks");
        var task = new SyncTaskConfig();
        task.id = "kingbase-orders";
        task.tables = List.of("public.orders");
        String yaml = PipelineYamlBuilder.buildYaml(source, sink, task);
        assertTrue(yaml.contains("type: kingbase-debezium\n"));
        assertTrue(yaml.contains("slot.name: \"dbz_kb_kingbase_orders\""));
        assertTrue(yaml.contains("sink.properties.strict_mode: true"));
        assertTrue(yaml.contains("debezium.string-max-bytes: 1048576\n"));
        task.startupMode = "latest-offset";
        assertThrows(IllegalArgumentException.class, () -> PipelineYamlBuilder.buildYaml(source, sink, task));
    }

    @Test
    void changingKafkaConfigurationInvalidatesPersistedTiDbConfirmation() throws Exception {
        var store = new PlatformStore(directory.toFile());
        var source = store.saveDataSource(config("tidb"));
        var sink = store.saveDataSource(config("mysql"));
        var kafka = store.saveDataSource(config("kafka"));
        var task = new SyncTaskConfig();
        task.sourceId = source.id;
        task.sinkId = sink.id;
        task.tables = List.of("app.orders");
        store.saveTask(task);
        var handoff = new com.dm8.cdc.tidb.TiDbHandoff.State(
                "123", kafka.id, "cluster", "topic", "topicId", 0, 1, 2, List.of());
        store.saveTiDbHandoff(task, null, handoff, source, sink, kafka);

        var replacement = config("kafka");
        replacement.id = kafka.id;
        replacement.port = 19092;
        store.saveDataSource(replacement);

        assertNull(store.findTask(task.id).tiDbHandoff);
        assertNull(new PlatformStore(directory.toFile()).findTask(task.id).tiDbHandoff);
        assertThrows(
                IllegalStateException.class, () -> store.saveTiDbHandoff(task, null, handoff, source, sink, kafka));
    }

    @Test
    void tiDbYamlUsesConfirmedHandoffAndSupportsBothTargets() throws Exception {
        var source = config("tidb");
        var kafka = config("kafka");
        kafka.id = "broker";
        kafka.port = 9092;
        kafka.databaseName = "ti-cdc";
        var task = new SyncTaskConfig();
        task.tables = List.of("app.orders");
        var column = new com.dm8.cdc.tidb.TiDbPipelineSourceFactory.ColumnSpec("id", "BIGINT", false, 0, 0, "bigint");
        var table = new com.dm8.cdc.tidb.TiDbPipelineSourceFactory.TableSpec(
                "app", "orders", List.of(column), List.of("id"));
        assertThrows(
                IllegalArgumentException.class,
                () -> PipelineYamlBuilder.buildYaml(source, config("mysql"), task, false, kafka));
        task.tiDbHandoff = new com.dm8.cdc.tidb.TiDbHandoff.State(
                "123", kafka.id, "cluster", "ti-cdc", "topic", 0, 1, 2, List.of(table));
        for (String target : List.of("mysql", "starrocks")) {
            String yaml = PipelineYamlBuilder.buildYaml(source, config(target), task, true, kafka);
            assertTrue(yaml.contains("type: tidb"));
            assertTrue(yaml.contains("handoff.offset: 0"));
            assertTrue(yaml.contains("handoff.schemas:"));
            assertTrue(yaml.contains("${SINK_PASSWORD}"));
            assertFalse(yaml.contains("${SOURCE_PASSWORD}"));
            var pipeline = new YamlPipelineDefinitionParser().parse(yaml, new Configuration());
            var factory = java.util.ServiceLoader.load(org.apache.flink.cdc.common.factories.Factory.class).stream()
                    .map(java.util.ServiceLoader.Provider::get)
                    .filter(item ->
                            item.identifier().equals(pipeline.getSource().getType()))
                    .map(org.apache.flink.cdc.common.factories.DataSourceFactory.class::cast)
                    .findFirst()
                    .orElseThrow();
            var context = new org.apache.flink.cdc.common.factories.FactoryHelper.DefaultContext(
                    pipeline.getSource().getConfig(),
                    pipeline.getConfig(),
                    getClass().getClassLoader());
            var sourceConnector = factory.createDataSource(context);
            var tableId = org.apache.flink.cdc.common.event.TableId.tableId("app", "orders");
            assertEquals(
                    List.of("id"),
                    sourceConnector
                            .getMetadataAccessor()
                            .getTableSchema(tableId)
                            .primaryKeys());
            assertInstanceOf(
                    org.apache.flink.cdc.common.source.FlinkSourceProvider.class,
                    sourceConnector.getEventSourceProvider());
            if (target.equals("mysql")) assertTrue(yaml.contains("auto-create-table: false"));
        }
    }

    @Test
    void oceanBaseSourceUsesBinlogEndpointWhileTargetUsesOfficialSink() {
        var source = config("oceanbase");
        source.host = "sql.example.test";
        source.port = 2881;
        source.loadUrl = "cdc.example.test:2983";
        var sink = config("oceanbase");
        sink.port = 2881;
        var task = new SyncTaskConfig();
        task.tables = List.of("APP.ORDERS");
        task.tablePrimaryKeys = Map.of("APP.ORDERS", List.of("ID"));

        String yaml = PipelineYamlBuilder.buildYaml(source, sink, task);
        assertTrue(yaml.contains("type: mysql"));
        assertTrue(yaml.contains("cdc.example.test"));
        assertTrue(yaml.contains("port: 2983"));
        assertFalse(yaml.contains("sql.example.test"));
        assertTrue(yaml.contains("sink:\n  type: oceanbase\n"));
        assertTrue(yaml.contains("url: \"jdbc:mysql://localhost:2881/"));
        task.dlqEnabled = true;
        assertThrows(IllegalArgumentException.class, () -> PipelineYamlBuilder.buildYaml(source, sink, task));
        task.dlqEnabled = false;

        task.tablePrimaryKeys = Map.of();
        assertThrows(IllegalArgumentException.class, () -> PipelineYamlBuilder.buildYaml(source, sink, task));
    }

    @Test
    void mongoYamlUsesSelectedCollectionsAndMasksCredentials() {
        var source = config("mongodb");
        source.databaseName = "app";
        source.port = 27017;
        source.username = "reader";
        source.password = "fixture-only-password";
        var task = new SyncTaskConfig();
        task.parallelism = 1;
        task.tables = List.of("app.orders");
        String yaml = PipelineYamlBuilder.buildYaml(source, config("mysql"), task);
        assertTrue(yaml.contains("type: mongodb"));
        assertTrue(yaml.contains("hosts:"));
        assertTrue(yaml.contains("app.orders"));
        assertTrue(yaml.contains("${SOURCE_PASSWORD}"));
        assertFalse(yaml.contains("fixture-only-password"));
        assertFalse(yaml.contains("hostname:"));

        task.tables = List.of("other.orders");
        assertThrows(
                IllegalArgumentException.class, () -> PipelineYamlBuilder.buildYaml(source, config("mysql"), task));
    }

    @Test
    void dorisYamlUsesOfficialSinkAndMasksCredentials() {
        var source = config("dameng");
        source.captureEngine = "debezium";
        var sink = config("doris");
        sink.port = 9030;
        sink.loadUrl = "localhost:8030";
        var task = new SyncTaskConfig();
        task.tables = List.of("APP.ORDERS");
        task.targetDatabase = "ods";
        var yaml = PipelineYamlBuilder.buildYaml(source, sink, task);
        assertTrue(yaml.contains("type: doris"));
        assertTrue(yaml.contains("localhost:8030"));
        assertTrue(yaml.contains("${SINK_PASSWORD}"));
        assertTrue(yaml.contains("ods.orders"));
        assertFalse(yaml.contains("dialect:"));

        task.dlqEnabled = true;
        assertThrows(IllegalArgumentException.class, () -> PipelineYamlBuilder.buildYaml(source, sink, task));
        task.dlqEnabled = false;
        sink.loadUrl = "localhost:99999";
        assertThrows(IllegalArgumentException.class, () -> PipelineYamlBuilder.buildYaml(source, sink, task));
    }

    @Test
    void mappingAndSharedRouteSurviveRedactedBackupAndImport() throws Exception {
        var store = new PlatformStore(directory.toFile());
        var dameng = config("dameng");
        dameng.captureEngine = "debezium";
        var source = store.saveDataSource(dameng);
        var sink = store.saveDataSource(config("mysql"));
        var task = new SyncTaskConfig();
        task.sourceId = source.id;
        task.sinkId = sink.id;
        task.tables = List.of("APP.SHARD1", "APP.SHARD2");
        task.tablePrimaryKeys = Map.of("APP.SHARD1", List.of("ID"), "APP.SHARD2", List.of("ID"));
        task.tableColumns = Map.of(
                "APP.SHARD1", Map.of("ID", "record_id", "TITLE", "name"),
                "APP.SHARD2", Map.of("ID", "record_id", "TITLE", "name"));
        task.customMappings = Map.of("APP.SHARD1", "warehouse.records", "APP.SHARD2", "warehouse.records");
        task.dlqEnabled = true;
        store.saveTask(task);

        var pipeline = new YamlPipelineDefinitionParser().parse(task.generatedYaml, new Configuration());
        assertEquals(2, pipeline.getTransforms().size());
        assertEquals(2, pipeline.getRoute().size());
        assertTrue(pipeline.getSink().getConfig().get(JdbcDataSinkOptions.DLQ_ENABLED));
        assertTrue(task.generatedYaml.contains("primary-keys: \"record_id\""));

        List<Column> physical = List.of(
                Column.physicalColumn("ID", DataTypes.BIGINT()),
                Column.physicalColumn("TITLE", DataTypes.STRING()),
                Column.physicalColumn("ATTACHMENT", DataTypes.BYTES()));
        var output = TransformParser.generateProjectionColumns(
                pipeline.getTransforms().get(0).getProjection(), physical, List.of(), new SupportedMetadataColumn[0]);
        assertEquals(2, output.size());

        var mapper = new ObjectMapper();
        String export = mapper.writeValueAsString(store.exportConfig());
        assertFalse(export.contains("private-test-secret"));
        assertFalse(export.contains("${SOURCE_PASSWORD}"));
        var backup = mapper.readValue(export, PlatformStore.ConfigBackup.class);
        assertEquals(backup.tasks().size(), store.importConfig(backup).get("tasks"));
        var imported = store.listTasks().stream()
                .filter(item -> item.dlqEnabled && !item.id.equals(task.id))
                .findFirst()
                .orElseThrow();
        assertNotEquals(source.id, imported.sourceId);
        assertNotEquals(sink.id, imported.sinkId);
        assertEquals(task.customMappings, imported.customMappings);
        assertEquals(task.tableColumns, imported.tableColumns);
        assertEquals("", store.findDataSource(imported.sourceId).password);

        task.tableColumns = Map.of("APP.SHARD1", Map.of("TITLE", "name"));
        assertThrows(IllegalArgumentException.class, () -> PipelineYamlBuilder.buildYaml(source, sink, task));
    }

    @Test
    void auditQueriesNewestFirstAndExportsAllMatchingRows() throws Exception {
        var log = new AuditLog(directory.resolve("audit.jsonl"));
        log.append(new AuditLog.Entry(100, "alice", "127.0.0.1", "POST", "/api/auth/login", 200));
        log.append(new AuditLog.Entry(200, "bob", "127.0.0.1", "POST", "/api/tasks/t/start", 200));
        log.append(new AuditLog.Entry(300, "alice", "127.0.0.1", "DELETE", "/api/datasources/d", 200));
        assertEquals(300, log.query("alice", 0, 300, 1).entries().get(0).timestamp());
        assertEquals(100, log.query("alice", 0, 299, 500).entries().get(0).timestamp());

        var export = directory.resolve("export.json");
        log.export("alice", 0, 300, export);
        var rows = new ObjectMapper().readTree(export.toFile());
        assertEquals(2, rows.size());
        assertEquals("/api/datasources/d", rows.get(1).get("resource").asText());
    }

    @Test
    void storeLoadsLegacyLogMinerTaskWithoutFailing() throws Exception {
        var legacy = config("dameng");
        legacy.id = "ds-legacy";
        var sink = config("mysql");
        sink.id = "ds-sink";
        var task = new SyncTaskConfig();
        task.id = "task-legacy";
        task.sourceId = legacy.id;
        task.sinkId = sink.id;
        task.tables = List.of("APP.ORDERS");
        task.generatedYaml = "stored";
        var state = new com.dm8.cdc.platform.model.PlatformModels.PlatformState();
        state.dataSources = List.of(legacy, sink);
        state.tasks = List.of(task);
        new ObjectMapper().writeValue(directory.resolve("platform-store.json").toFile(), state);

        var store = new PlatformStore(directory.toFile());
        assertEquals("stored", store.findTask("task-legacy").generatedYaml);
    }

    @Test
    void auditSkipsUnreadableLinesAndReportsTheirCount() throws Exception {
        var file = directory.resolve("audit.jsonl");
        var log = new AuditLog(file);
        log.append(new AuditLog.Entry(100, "alice", "127.0.0.1", "POST", "/api/a", 200));
        // A crash in the middle of an append leaves an unterminated fragment.
        java.nio.file.Files.writeString(file, "{\"timestamp\":15", java.nio.file.StandardOpenOption.APPEND);
        log.append(new AuditLog.Entry(200, "alice", "127.0.0.1", "POST", "/api/b", 200));
        java.nio.file.Files.writeString(file, "garbage\nnull\n", java.nio.file.StandardOpenOption.APPEND);

        var result = log.query(null, 0, Long.MAX_VALUE, 500);
        assertEquals(
                List.of(200L, 100L),
                result.entries().stream().map(AuditLog.Entry::timestamp).toList(),
                "The entry appended after the fragment must not be lost with it");
        assertEquals(3, result.skippedLines());

        var export = directory.resolve("export.json");
        assertEquals(3, log.export(null, 0, Long.MAX_VALUE, export));
        assertEquals(2, new ObjectMapper().readTree(export.toFile()).size());
    }

    @Test
    void importKeepsDeprecatedDamengSourcesWithoutYaml() {
        var store = new PlatformStore(directory.toFile());
        var logMiner = config("dameng");
        logMiner.id = "old-logminer";
        logMiner.captureEngine = "logminer";
        var legacy = config("dameng");
        legacy.id = "old-blank-engine";
        var sink = config("mysql");
        sink.id = "old-sink";
        var tasks = new java.util.ArrayList<SyncTaskConfig>();
        for (var source : List.of(logMiner, legacy)) {
            var task = new SyncTaskConfig();
            task.id = "task-" + source.id;
            task.sourceId = source.id;
            task.sinkId = sink.id;
            task.tables = List.of("APP.ORDERS");
            tasks.add(task);
        }
        var result = store.importConfig(new PlatformStore.ConfigBackup(1, List.of(logMiner, legacy, sink), tasks));
        assertEquals(Map.of("dataSources", 3, "tasks", 2, "deprecatedDataSources", 2), result);
        for (var task : tasks) {
            assertNull(store.findTask(task.id).generatedYaml);
        }
        assertEquals("logminer", store.findDataSource(tasks.get(0).sourceId).captureEngine);
        assertThrows(
                IllegalArgumentException.class,
                () -> PipelineYamlBuilder.buildYaml(
                        store.findDataSource(tasks.get(0).sourceId),
                        store.findDataSource(tasks.get(0).sinkId),
                        tasks.get(0)));

        var unsafe = config("dameng");
        unsafe.id = "unsafe";
        unsafe.captureEngine = "logminer";
        unsafe.host = "127.0.0.1?autoDeserialize=true";
        assertThrows(
                IllegalArgumentException.class,
                () -> store.importConfig(new PlatformStore.ConfigBackup(1, List.of(unsafe), List.of())),
                "Deprecated sources still need safe connection settings");
    }

    @Test
    void tiDbYamlRuleIsTheSameOnSaveImportAndLoad() throws Exception {
        var store = new PlatformStore(directory.toFile());
        var tiDbCdc = config("tidb");
        tiDbCdc.captureEngine = "tidb-cdc";
        tiDbCdc.loadUrl = "pd.example.test:2379";
        var cdcSource = store.saveDataSource(tiDbCdc);
        var handoffSource = store.saveDataSource(config("tidb"));
        var sink = config("mysql");
        sink.port = 3306;
        sink = store.saveDataSource(sink);
        for (var source : List.of(cdcSource, handoffSource)) {
            var task = new SyncTaskConfig();
            task.name = source.captureEngine == null ? "handoff" : "direct";
            task.sourceId = source.id;
            task.sinkId = sink.id;
            task.tables = List.of("app.orders");
            task.tablePrimaryKeys = Map.of("app.orders", List.of("ID"));
            store.saveTask(task);
        }
        store.importConfig(new ObjectMapper()
                .readValue(
                        new ObjectMapper().writeValueAsString(store.exportConfig()), PlatformStore.ConfigBackup.class));
        for (var reloaded : List.of(store, new PlatformStore(directory.toFile()))) {
            var tiDbTasks = reloaded.listTasks().stream()
                    .filter(task -> "direct".equals(task.name) || "handoff".equals(task.name))
                    .toList();
            assertEquals(4, tiDbTasks.size());
            for (var task : tiDbTasks) {
                if ("direct".equals(task.name)) {
                    assertNotNull(task.generatedYaml, "tidb-cdc tasks keep their YAML");
                    assertTrue(task.generatedYaml.contains("type: tidb-cdc"));
                } else {
                    assertNull(task.generatedYaml, "TiCDC handoff tasks need a confirmed handoff first");
                }
            }
        }
    }

    @Test
    void dorisTargetNamespaceUsesMySqlProtocolInsteadOfAJdbcDialect() {
        assertTrue(DiagnosticService.createsDatabaseOverMySqlProtocol("doris"));
        assertTrue(DiagnosticService.createsDatabaseOverMySqlProtocol(" Doris "));
        assertTrue(DiagnosticService.createsDatabaseOverMySqlProtocol("starrocks"));
        assertFalse(DiagnosticService.createsDatabaseOverMySqlProtocol("mysql"));
        assertEquals("CREATE DATABASE IF NOT EXISTS `ods_test`", DiagnosticService.createDatabaseSql("ods_test"));
        assertThrows(IllegalArgumentException.class, () -> DiagnosticService.createDatabaseSql("ods`; DROP"));

        var doris = config("doris");
        doris.loadUrl = "bad-fe-address";
        var error = assertThrows(
                IllegalArgumentException.class, () -> new DiagnosticService().createTargetNamespace(doris, "ods_test"));
        assertFalse(error.getMessage().contains("Unsupported JDBC sink dialect"), error.getMessage());
    }

    private static DataSourceConfig config(String type) {
        var dataSource = new DataSourceConfig();
        dataSource.type = type;
        dataSource.host = "localhost";
        dataSource.port = 1234;
        dataSource.username = "tester";
        dataSource.password = "private-test-secret";
        return dataSource;
    }
}
