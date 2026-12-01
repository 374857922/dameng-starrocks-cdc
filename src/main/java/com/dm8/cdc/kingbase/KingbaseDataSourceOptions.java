package com.dm8.cdc.kingbase;

import org.apache.flink.cdc.common.configuration.ConfigOption;
import org.apache.flink.cdc.common.configuration.ConfigOptions;

/** Configuration options for the KingbaseES (人大金仓 V8/V9) Flink CDC 3.7.0 source connector. */
public final class KingbaseDataSourceOptions {

    private KingbaseDataSourceOptions() {}

    public static final ConfigOption<String> HOSTNAME =
            ConfigOptions.key("hostname")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Hostname or IP of KingbaseES server.");

    public static final ConfigOption<Integer> PORT =
            ConfigOptions.key("port")
                    .intType()
                    .defaultValue(54321)
                    .withDescription("Port of KingbaseES server (default 54321).");

    public static final ConfigOption<String> USERNAME =
            ConfigOptions.key("username")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("KingbaseES user with REPLICATION / SUPERUSER privileges.");

    public static final ConfigOption<String> PASSWORD =
            ConfigOptions.key("password")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Password for KingbaseES user.");

    public static final ConfigOption<String> DATABASE_NAME =
            ConfigOptions.key("database-name")
                    .stringType()
                    .defaultValue("test")
                    .withDescription("Target KingbaseES database name.");

    public static final ConfigOption<String> TABLES =
            ConfigOptions.key("tables")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Comma-separated schema.table patterns, e.g. 'public.t_user,public.t_.*'.");

    public static final ConfigOption<String> TABLES_EXCLUDE =
            ConfigOptions.key("tables.exclude")
                    .stringType()
                    .defaultValue("")
                    .withDescription("Optional comma-separated exclude table patterns.");

    public static final ConfigOption<String> SLOT_NAME =
            ConfigOptions.key("slot.name")
                    .stringType()
                    .defaultValue("flink_cdc_kingbase_slot")
                    .withDescription("Logical replication slot name (lowercase letters, digits, underscore).");

    public static final ConfigOption<String> PUBLICATION_NAME =
            ConfigOptions.key("publication.name").stringType().defaultValue("")
                    .withDescription("Optional publication for an isolated table group.");

    public static final ConfigOption<String> DECODING_PLUGIN_NAME =
            ConfigOptions.key("decoding.plugin.name")
                    .stringType()
                    .defaultValue("syslogical_output")
                    .withDescription("KingbaseES logical decoding plugin (default 'syslogical_output').");

    public static final ConfigOption<String> SCAN_STARTUP_MODE =
            ConfigOptions.key("scan.startup.mode")
                    .stringType()
                    .defaultValue("initial")
                    .withDescription("Startup mode: 'initial' or 'latest-offset'.");

    public static final ConfigOption<Long> POLL_INTERVAL_MS =
            ConfigOptions.key("poll-interval-ms")
                    .longType()
                    .defaultValue(1000L)
                    .withDescription("Polling interval in milliseconds for logical slot changes.");

    public static final ConfigOption<Integer> SNAPSHOT_FETCH_SIZE =
            ConfigOptions.key("snapshot.fetch-size")
                    .intType()
                    .defaultValue(2048)
                    .withDescription("JDBC fetch size during initial snapshot.");

    public static final ConfigOption<Boolean> SCHEMA_CHANGE_ENABLED =
            ConfigOptions.key("schema-change.enabled")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription("Whether to detect schema changes.");

    public static final ConfigOption<String> SERVER_TIME_ZONE =
            ConfigOptions.key("server-time-zone")
                    .stringType()
                    .defaultValue("Asia/Shanghai")
                    .withDescription("Server time zone.");
}
