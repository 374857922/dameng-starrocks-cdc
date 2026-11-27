package com.dm8.cdc.platform.service;

import com.dm8.cdc.platform.model.PlatformModels.DataSourceConfig;
import com.dm8.cdc.platform.model.PlatformModels.SyncTaskConfig;
import com.dm8.cdc.platform.store.PlatformStore;
import com.dm8.cdc.sink.jdbc.JdbcDataSinkOptions;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.cdc.cli.parser.YamlPipelineDefinitionParser;
import org.apache.flink.cdc.common.configuration.Configuration;
import org.apache.flink.cdc.common.schema.Column;
import org.apache.flink.cdc.common.source.SupportedMetadataColumn;
import org.apache.flink.cdc.common.types.DataTypes;
import org.apache.flink.cdc.runtime.parser.TransformParser;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class OperationsFeaturesTest {
    @TempDir
    Path directory;

    @Test
    void mappingAndSharedRouteSurviveRedactedBackupAndImport() throws Exception {
        var store = new PlatformStore(directory.toFile());
        var source = store.saveDataSource(config("dameng"));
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

        List<Column> physical = List.of(Column.physicalColumn("ID", DataTypes.BIGINT()),
                Column.physicalColumn("TITLE", DataTypes.STRING()),
                Column.physicalColumn("ATTACHMENT", DataTypes.BYTES()));
        var output = TransformParser.generateProjectionColumns(pipeline.getTransforms().get(0).getProjection(),
                physical, List.of(), new SupportedMetadataColumn[0]);
        assertEquals(2, output.size());

        var mapper = new ObjectMapper();
        String export = mapper.writeValueAsString(store.exportConfig());
        assertFalse(export.contains("private-test-secret"));
        assertFalse(export.contains("${SOURCE_PASSWORD}"));
        var backup = mapper.readValue(export, PlatformStore.ConfigBackup.class);
        assertEquals(backup.tasks().size(), store.importConfig(backup).get("tasks"));
        var imported = store.listTasks().stream()
                .filter(item -> item.dlqEnabled && !item.id.equals(task.id)).findFirst().orElseThrow();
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
        assertEquals(300, log.query("alice", 0, 300, 1).get(0).timestamp());
        assertEquals(100, log.query("alice", 0, 299, 500).get(0).timestamp());

        var export = directory.resolve("export.json");
        log.export("alice", 0, 300, export);
        var rows = new ObjectMapper().readTree(export.toFile());
        assertEquals(2, rows.size());
        assertEquals("/api/datasources/d", rows.get(1).get("resource").asText());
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
