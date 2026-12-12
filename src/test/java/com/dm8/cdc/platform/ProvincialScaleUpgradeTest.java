package com.dm8.cdc.platform;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.dm8.cdc.connector.config.DamengSourceConfig;
import com.dm8.cdc.connector.source.DamengSplit;
import com.dm8.cdc.connector.source.DamengSplitSerializer;
import com.dm8.cdc.platform.model.PlatformModels;
import com.dm8.cdc.platform.service.DiagnosticService;
import com.dm8.cdc.platform.service.PipelineYamlBuilder;
import com.dm8.cdc.sink.jdbc.JdbcDialect;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import org.apache.flink.cdc.cli.parser.YamlPipelineDefinitionParser;
import org.apache.flink.cdc.common.configuration.Configuration;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.types.DataTypes;
import org.apache.flink.cdc.composer.definition.PipelineDef;
import org.apache.flink.cdc.composer.definition.TransformDef;
import org.apache.flink.core.fs.Path;
import org.junit.jupiter.api.Test;

/** 省级大规模（13 地市 × 100 表 × 百万级大表）升级特性的单元测试。 */
class ProvincialScaleUpgradeTest {

    @Test
    void testDamengSplitSerializerV2RoundTripAndV1Compat() throws Exception {
        DamengSplitSerializer ser = new DamengSplitSerializer();
        Set<String> completed = new LinkedHashSet<>(List.of("CDC_USER.T1", "CDC_USER.T2"));
        DamengSplit original =
                new DamengSplit("dm8-split-0", false, 1435000L, completed, "CDC_USER.BIG_ORDER", "950000");

        byte[] bytes = ser.serialize(original);
        DamengSplit restored = ser.deserialize(ser.getVersion(), bytes);

        assertEquals("dm8-split-0", restored.splitId());
        assertFalse(restored.isSnapshotCompleted());
        assertEquals(1435000L, restored.getLastCommittedScn());
        assertEquals(completed, restored.getCompletedSnapshotTables());
        assertEquals("CDC_USER.BIG_ORDER", restored.getInProgressTable());
        assertEquals("950000", restored.getLastChunkPkValue());

        // 验证向后兼容 v1 旧状态格式
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (DataOutputStream dos = new DataOutputStream(baos)) {
            dos.writeUTF("legacy-split");
            dos.writeBoolean(true);
            dos.writeLong(999999L);
        }
        DamengSplit legacy = ser.deserialize(1, baos.toByteArray());
        assertEquals("legacy-split", legacy.splitId());
        assertTrue(legacy.isSnapshotCompleted());
        assertEquals(999999L, legacy.getLastCommittedScn());
        assertTrue(legacy.getCompletedSnapshotTables().isEmpty());
        assertNull(legacy.getInProgressTable());
        assertNull(legacy.getLastChunkPkValue());
    }

    @Test
    void testTransformCityTagCompositePkParsesWithOfficialFlinkCdc37Parser() throws Exception {
        PlatformModels.DataSourceConfig src = new PlatformModels.DataSourceConfig();
        src.type = "dameng";
        src.captureEngine = "debezium";
        src.name = "广州达梦库";
        src.host = "127.0.0.1";
        src.port = 5236;
        src.databaseName = "DAMENG";
        src.username = "SYSDBA";
        src.password = "test-fixture-password";

        PlatformModels.DataSourceConfig sink = new PlatformModels.DataSourceConfig();
        sink.type = "starrocks";
        sink.name = "省厅 StarRocks";
        sink.host = "127.0.0.1";
        sink.port = 9030;
        sink.loadUrl = "127.0.0.1:8040";
        sink.username = "root";
        sink.password = "test-fixture-password";

        PlatformModels.SyncTaskConfig task = new PlatformModels.SyncTaskConfig();
        task.id = "task-gz-01";
        task.name = "广州100表汇总至省厅";
        task.tables = List.of("CDC_USER.T_ORDER", "CDC_USER.T_USER");
        task.tablePrimaryKeys = new LinkedHashMap<>();
        task.tablePrimaryKeys.put("CDC_USER.T_ORDER", List.of("ORDER_ID"));
        task.tablePrimaryKeys.put("CDC_USER.T_USER", List.of("USER_ID", "TENANT_ID"));
        task.targetDatabase = "ods_prov";
        task.tablePrefix = "prov_";
        task.snapshotChunkSize = 50000;
        task.cityTagColumn = "CITY_CODE";
        task.cityTagValue = "440100";
        task.cityNameColumn = "CITY_NAME";
        task.cityNameValue = "广州市";
        task.appendCityTagToPrimaryKey = true;
        task.rowFilter = "DEL_FLAG <> '1'";

        String yaml = PipelineYamlBuilder.buildYaml(src, sink, task, false);
        assertTrue(yaml.contains("snapshot.chunk.size: 50000"));
        assertTrue(yaml.contains("'440100' AS CITY_CODE"));
        assertTrue(yaml.contains("'广州市' AS CITY_NAME"));
        assertTrue(yaml.contains("CITY_CODE,ORDER_ID"));
        assertTrue(yaml.contains("CITY_CODE,USER_ID,TENANT_ID"));

        // 使用官方 Flink CDC 3.7.0 YamlPipelineDefinitionParser 实际解析验证 100% 合法
        java.nio.file.Path tmpYaml = Files.createTempFile("flink-cdc-transform-test-", ".yaml");
        try {
            Files.writeString(tmpYaml, yaml, StandardCharsets.UTF_8);
            YamlPipelineDefinitionParser parser = new YamlPipelineDefinitionParser();
            PipelineDef def = parser.parse(new Path(tmpYaml.toUri()), new Configuration());
            assertEquals(2, def.getTransforms().size());
            TransformDef t0 = def.getTransforms().get(0);
            assertEquals("CDC_USER.T_ORDER", t0.getSourceTable());
            assertEquals("*, '440100' AS CITY_CODE, '广州市' AS CITY_NAME", t0.getProjection());
            assertEquals("DEL_FLAG <> '1'", t0.getFilter());
            assertEquals("CITY_CODE,ORDER_ID", t0.getPrimaryKeys());
        } finally {
            Files.deleteIfExists(tmpYaml);
        }
    }

    @Test
    void testInvalidCityTagColumnRejected() {
        PlatformModels.DataSourceConfig src = new PlatformModels.DataSourceConfig();
        src.type = "dameng";
        src.captureEngine = "debezium";
        src.host = "127.0.0.1";
        src.port = 5236;
        src.username = "SYSDBA";
        src.password = "test-fixture-password";

        PlatformModels.DataSourceConfig sink = new PlatformModels.DataSourceConfig();
        sink.type = "starrocks";
        sink.host = "127.0.0.1";
        sink.port = 9030;
        sink.username = "root";
        sink.password = "test-fixture-password";

        PlatformModels.SyncTaskConfig task = new PlatformModels.SyncTaskConfig();
        task.tables = List.of("CDC_USER.T_ORDER");
        task.cityTagColumn = "CITY_CODE; DROP TABLE X";
        task.cityTagValue = "440100";

        assertThrows(IllegalArgumentException.class, () -> PipelineYamlBuilder.buildYaml(src, sink, task, true));
    }

    @Test
    void testBatchJdbcUrlsAndExactPatternDetection() {
        PlatformModels.DataSourceConfig mysql = new PlatformModels.DataSourceConfig();
        mysql.type = "mysql";
        mysql.host = "127.0.0.1";
        mysql.port = 3306;
        assertTrue(DiagnosticService.buildJdbcUrl(mysql).contains("rewriteBatchedStatements=true"));

        PlatformModels.DataSourceConfig pg = new PlatformModels.DataSourceConfig();
        pg.type = "postgres";
        pg.host = "127.0.0.1";
        pg.port = 5432;
        pg.databaseName = "mydb";
        assertTrue(DiagnosticService.buildJdbcUrl(pg).contains("reWriteBatchedInserts=true"));

        DamengSourceConfig exactCfg = new DamengSourceConfig(
                "127.0.0.1",
                5236,
                "u",
                "p",
                "DAMENG",
                List.of("CDC_USER.T1", "CDC_USER.T2"),
                List.of(),
                DamengSourceConfig.StartupMode.INITIAL,
                -1L,
                1000L,
                50000L,
                2048,
                100000,
                true,
                "Asia/Shanghai");
        assertTrue(exactCfg.hasOnlyExactTablePatterns());

        DamengSourceConfig regexCfg = new DamengSourceConfig(
                "127.0.0.1",
                5236,
                "u",
                "p",
                "DAMENG",
                List.of("CDC_USER\\..*"),
                List.of(),
                DamengSourceConfig.StartupMode.INITIAL,
                -1L,
                1000L,
                50000L,
                2048,
                100000,
                true,
                "Asia/Shanghai");
        assertFalse(regexCfg.hasOnlyExactTablePatterns());

        // 验证无界 STRING 列（来自 Flink CDC transform 常量注入）在联合主键中映射为可索引的 VARCHAR(255)/NVARCHAR(255)
        Schema compositeSchema = Schema.newBuilder()
                .physicalColumn("CITY_CODE", DataTypes.STRING())
                .physicalColumn("ID", DataTypes.BIGINT().notNull())
                .physicalColumn("REMARK", DataTypes.STRING())
                .primaryKey("CITY_CODE", "ID")
                .build();
        String dmBody = ((JdbcDialect.AbstractDialect) JdbcDialect.of("dameng")).buildCreateTableBody(compositeSchema);
        assertTrue(dmBody.contains("\"CITY_CODE\" VARCHAR(255) NOT NULL"), dmBody);
        assertTrue(dmBody.contains("\"REMARK\" TEXT"), dmBody);
        String mssqlBody =
                ((JdbcDialect.AbstractDialect) JdbcDialect.of("sqlserver")).buildCreateTableBody(compositeSchema);
        assertTrue(mssqlBody.contains("[CITY_CODE] NVARCHAR(255) NOT NULL"), mssqlBody);

        // 验证省厅达梦防打爆护航参数（限速休眠、批量大小、关闭自动建表、拦截 DROP COLUMN）正确生成至 YAML
        PlatformModels.DataSourceConfig dmSrc = new PlatformModels.DataSourceConfig();
        dmSrc.type = "dameng";
        dmSrc.captureEngine = "debezium";
        dmSrc.host = "127.0.0.1";
        dmSrc.port = 5236;
        dmSrc.username = "SYSDBA";
        dmSrc.password = "test-fixture-password";

        PlatformModels.SyncTaskConfig guardTask = new PlatformModels.SyncTaskConfig();
        guardTask.tables = List.of("CDC_USER.T_BIG");
        guardTask.targetDatabase = "PROV_ODS";
        guardTask.snapshotChunkSize = 50000;
        guardTask.snapshotChunkSleepMs = 300L;
        guardTask.sinkBatchSize = 2000;
        guardTask.flushIntervalMs = 3000L;
        guardTask.autoCreateTable = false;
        guardTask.ignoreDropColumn = true;

        String guardYaml = PipelineYamlBuilder.buildYaml(dmSrc, dmSrc, guardTask, true);
        assertTrue(guardYaml.contains("snapshot.chunk-sleep-ms: 300"), guardYaml);
        assertTrue(guardYaml.contains("sink.batch-size: 2000"), guardYaml);
        assertTrue(guardYaml.contains("auto-create-table: false"), guardYaml);
        assertTrue(guardYaml.contains("ignore-drop-column: true"), guardYaml);
    }
}
