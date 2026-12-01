package com.dm8.cdc.connector.config;

import org.apache.flink.cdc.common.configuration.ConfigOption;
import org.apache.flink.cdc.common.configuration.ConfigOptions;

/**
 * 达梦 8 (DM8) Flink CDC 3.x Pipeline 数据源配置项定义。
 *
 * <p>
 * 运维调优参考：
 * <ul>
 * <li>{@code tables}：格式为
 * {@code SCHEMA.TABLE}，多个表用英文逗号分隔，支持正则；达梦大小写敏感实例需严格匹配系统表大小写。
 * <li>{@code scan.startup.mode}：{@code initial}（全量快照+增量）、{@code latest-offset}（仅增量）、{@code specific-offset}（指定
 * SCN 起点）。
 * <li>{@code logminer.poll-interval-ms}：空闲时轮询达梦归档日志的间隔（默认
 * 1000ms），降低可减少延迟，调大可降低源库查询负载。
 * <li>{@code logminer.scn-batch-size}：单次 LogMiner 挖掘的最大 SCN 跨度（默认
 * 50000），避免大事务或长时间断流后单次挖掘内存过高。
 * </ul>
 */
public final class DamengDataSourceOptions {

        private DamengDataSourceOptions() {
        }

        public static final ConfigOption<String> HOSTNAME = ConfigOptions.key("hostname")
                        .stringType()
                        .noDefaultValue()
                        .withDescription("Hostname or IP address of the Dameng 8 database server.");

        public static final ConfigOption<Integer> PORT = ConfigOptions.key("port")
                        .intType()
                        .defaultValue(5236)
                        .withDescription("Port number of the Dameng 8 database server.");

        public static final ConfigOption<String> USERNAME = ConfigOptions.key("username")
                        .stringType()
                        .noDefaultValue()
                        .withDescription("Username with DBA/LogMiner privileges to connect to Dameng 8.");

        public static final ConfigOption<String> PASSWORD = ConfigOptions.key("password")
                        .stringType()
                        .noDefaultValue()
                        .withDescription("Password for the Dameng 8 user.");

        public static final ConfigOption<String> DATABASE_NAME = ConfigOptions.key("database-name")
                        .stringType()
                        .defaultValue("DAMENG")
                        .withDescription("Logical database name of Dameng 8.");

        public static final ConfigOption<String> TABLES = ConfigOptions.key("tables")
                        .stringType()
                        .noDefaultValue()
                        .withDescription(
                                        "Comma-separated list of table patterns (regex supported) in the form "
                                                        + "'SCHEMA.TABLE', e.g. 'CDC_USER.DM_PROD_ORDER,CDC_USER.T_.*'.");

        public static final ConfigOption<String> TABLES_EXCLUDE = ConfigOptions.key("tables.exclude")
                        .stringType()
                        .defaultValue("")
                        .withDescription(
                                        "Optional comma-separated list of table patterns to exclude, e.g. 'CDC_USER.LOG_MINING_FLUSH'.");

        public static final ConfigOption<String> SCAN_STARTUP_MODE = ConfigOptions.key("scan.startup.mode")
                        .stringType()
                        .defaultValue("initial")
                        .withDescription(
                                        "Startup mode for CDC sync: 'initial' (snapshot + streaming), "
                                                        + "'latest-offset' (streaming from current LSN), "
                                                        + "or 'specific-offset' (streaming from scan.startup.specific-offset.scn).");

        public static final ConfigOption<Long> SCAN_STARTUP_SPECIFIC_OFFSET_SCN = ConfigOptions
                        .key("scan.startup.specific-offset.scn")
                        .longType()
                        .defaultValue(-1L)
                        .withDescription("Starting SCN/LSN when scan.startup.mode is 'specific-offset'.");

        public static final ConfigOption<Long> LOGMINER_POLL_INTERVAL_MS = ConfigOptions
                        .key("logminer.poll-interval-ms")
                        .longType()
                        .defaultValue(1000L)
                        .withDescription("Polling interval in milliseconds for DM8 LogMiner incremental capture.");

        public static final ConfigOption<Long> LOGMINER_SCN_BATCH_SIZE = ConfigOptions.key("logminer.scn-batch-size")
                        .longType()
                        .defaultValue(50000L)
                        .withDescription("Maximum SCN window per LogMiner mining batch.");

        public static final ConfigOption<Integer> SNAPSHOT_FETCH_SIZE = ConfigOptions.key("snapshot.fetch-size")
                        .intType()
                        .defaultValue(2048)
                        .withDescription("JDBC ResultSet fetch size during initial snapshot phase.");

        public static final ConfigOption<Integer> SNAPSHOT_CHUNK_SIZE = ConfigOptions.key("snapshot.chunk.size")
                        .intType()
                        .defaultValue(100000)
                        .withDescription(
                                        "Chunk size for keyset-paginated resumable snapshot on single-PK large tables (0 disables chunking).");

        public static final ConfigOption<Long> SNAPSHOT_CHUNK_SLEEP_MS = ConfigOptions.key("snapshot.chunk-sleep-ms")
                        .longType()
                        .defaultValue(0L)
                        .withDescription(
                                        "Optional throttle pause in milliseconds between snapshot chunks to protect target provincial DB IO.");

        public static final ConfigOption<Boolean> SCHEMA_CHANGE_ENABLED = ConfigOptions.key("schema-change.enabled")
                        .booleanType()
                        .defaultValue(true)
                        .withDescription("Whether to capture DDL changes and emit SchemaChangeEvents.");

        public static final ConfigOption<String> SERVER_TIME_ZONE = ConfigOptions.key("server-time-zone")
                        .stringType()
                        .defaultValue("Asia/Shanghai")
                        .withDescription("Session time zone of the Dameng 8 server.");

        public static final ConfigOption<Boolean> DEBEZIUM_TRUNCATE_OVERSIZED_STRINGS = ConfigOptions
                        .key("debezium.truncate-oversized-strings")
                        .booleanType()
                        .defaultValue(false)
                        .withDescription("Explicitly truncate oversized non-key text values at a UTF-8 boundary.");

        public static final ConfigOption<Long> SNAPSHOT_BATCH_DELAY_MS =
                ConfigOptions.key("snapshot.batch-delay-ms").longType().defaultValue(0L);

        public static final ConfigOption<Long> DEBEZIUM_STRING_MAX_BYTES = ConfigOptions
                        .key("debezium.string-max-bytes")
                        .longType()
                        .defaultValue(0L)
                        .withDescription("Debezium sources only: reject a CHAR/VARCHAR/STRING value whose UTF-8 "
                                        + "length exceeds this many bytes, naming table, column and primary key. "
                                        + "0 disables the check.");
}
