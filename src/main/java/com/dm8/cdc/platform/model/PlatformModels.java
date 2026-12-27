package com.dm8.cdc.platform.model;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Persistent and API data transfer models for the Flink CDC Web Management Platform. */
public final class PlatformModels {

    private PlatformModels() {}

    public static class UserAccount {
        public String username;
        public String displayName;
        public String role; // ADMIN, OPERATOR
        public String salt;
        public String passwordHash;
        public long createdAt;
    }

    public static class DataSourceConfig {
        public String id;
        public String name;
        public String type; // "dameng" | "starrocks"
        public String captureEngine; // Debezium selection for sources with a platform-managed adapter
        public String host;
        public int port;
        public String loadUrl; // StarRocks Stream Load HTTP endpoint (e.g. 127.0.0.1:8040)
        public String uri; // Lakehouse warehouse path or MaxCompute endpoint
        public String databaseName; // DM8 database name (default DAMENG)
        public String serverTimeZone = "Asia/Shanghai";
        public Map<String, String> jdbcParameters = new LinkedHashMap<>();
        public String username;
        public String password;
        public String description;
        public long updatedAt;
    }

    public static class SyncTaskConfig {
        public String id;
        public String name;
        public String sourceId;
        public String sinkId;
        public List<String> tables = new ArrayList<>();
        public String targetDatabase;
        public String tablePrefix = "";
        public boolean lowerCaseTableName = true;
        public boolean allowSharedTarget;
        public Map<String, String> customMappings = new LinkedHashMap<>();
        public Map<String, Map<String, String>> tableColumns = new LinkedHashMap<>();
        public String tiDbTablePattern = "";
        public String tiDbColumnPattern = "";
        public boolean dlqEnabled;
        public Boolean truncateOversizedStarRocksText; // null uses the route default
        public boolean postgresFencing; // opt-in managed PostgreSQL lease, fixed schema only
        public boolean starRocksFencing; // opt-in StarRocks epoch-scoped lease fencing via coordination PostgreSQL
        public boolean allowKeyless; // explicit opt-in; duplicates and broad deletes are possible
        public String startupMode = "initial"; // initial, latest-offset, specific-offset
        public long specificScn = -1L;
        public long pollIntervalMs = 1000L;
        public boolean schemaChangeEnabled = true;
        public int parallelism = 1;
        public int replicationNum = 1;
        public int starRocksBuckets = 4;
        public long flushIntervalMs = 2000L;
        /** 达梦 8 大表全量快照主键分片大小（默认 10 万行/片，0 表示关闭分片） */
        public int snapshotChunkSize = 100000;
        /** 达梦 8 全量快照每片之间的柔和休眠限速（毫秒，0=不限速；白天补跑建议 200~500 防打爆省厅库） */
        public long snapshotChunkSleepMs = 0L;

        public long snapshotBatchDelayMs; // direct Debezium snapshot only
        /** 通用 JDBC 目标库每批提交条数（默认 1000，省厅大并发建议 1000~2000 减少 COMMIT 刷盘） */
        public int sinkBatchSize = 1000;

        public int sinkBatchMaxMiB = 8;
        public int sinkEventMaxMiB = 32;
        /** 通用 JDBC 目标库是否自动建表（省厅已提前建好 LIST 分区表时建议关闭） */
        public boolean autoCreateTable = true;
        /** 通用 JDBC 安全演进模式：自动拦截 DROP COLUMN，防止单地市删列破坏全省汇总表 */
        public boolean ignoreDropColumn = true;
        /** 省级汇聚：注入或改写的地市编码列名（如 CITY_CODE） */
        public String cityTagColumn = "";
        /** 省级汇聚：地市编码常量值（如 440100） */
        public String cityTagValue = "";
        /** 省级汇聚：可选地市名称列名（如 CITY_NAME） */
        public String cityNameColumn = "";
        /** 省级汇聚：可选地市名称常量值（如 广州市） */
        public String cityNameValue = "";
        /** 是否自动将地市编码并入每张表的联合主键（防止 13 地市主键冲突） */
        public boolean appendCityTagToPrimaryKey = true;
        /** 可选：自定义 Flink CDC SQL 投影改写表达式（如 *, UPPER(STATUS) AS STATUS） */
        public String customProjection = "";
        /** 可选：Flink CDC 行过滤表达式（如 DEL_FLAG <> '1'） */
        public String rowFilter = "";
        /** 选表时采集的源表主键映射（SCHEMA.TABLE -> 主键列清单），用于自动生成联合主键 */
        public Map<String, List<String>> tablePrimaryKeys = new LinkedHashMap<>();

        public String remoteFlinkCluster = ""; // blank = built-in MiniCluster
        public String workerNode = ""; // blank = local/direct remote; AUTO or configured worker ID
        /** 是否开启开机/服务重启自动恢复（仅对内置模式且曾处于运行状态的任务生效，优先从最近 Checkpoint 断点续传） */
        public boolean autoResumeOnBoot;
        /** 平台持久化维护的期望运行态：用户点击启动置 true，手动停止/重置位点置 false，异常宕机重启时保持 true */
        public boolean desiredRunning;

        public com.dm8.cdc.tidb.TiDbHandoff.State tiDbHandoff;
        public String groupParentId; // managed by the store
        public boolean groupContainer; // original task retained for history, never executable
        public int groupServerId; // reserved MySQL reader range start
        public String generatedYaml;
        public long createdAt;
        public long updatedAt;
    }

    public static class PlatformState {
        public List<UserAccount> users = new ArrayList<>();
        public List<DataSourceConfig> dataSources = new ArrayList<>();
        public List<SyncTaskConfig> tasks = new ArrayList<>();
    }
}
