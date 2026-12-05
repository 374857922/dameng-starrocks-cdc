package com.dm8.cdc.sink.jdbc;

import org.apache.flink.cdc.common.configuration.ConfigOption;
import org.apache.flink.cdc.common.configuration.ConfigOptions;

/** Configuration options for the universal multi-dialect RDBMS JDBC Pipeline Sink (`type: jdbc`). */
public final class JdbcDataSinkOptions {

    private JdbcDataSinkOptions() {}

    public static final ConfigOption<String> DIALECT =
            ConfigOptions.key("dialect")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Target database dialect: 'mysql', 'postgres', 'sqlserver', 'dameng', or 'kingbase'.");

    public static final ConfigOption<String> URL =
            ConfigOptions.key("url")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Target JDBC connection URL.");

    public static final ConfigOption<String> USERNAME =
            ConfigOptions.key("username")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Target database username.");

    public static final ConfigOption<String> PASSWORD =
            ConfigOptions.key("password")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Target database password.");

    public static final ConfigOption<Integer> BATCH_SIZE =
            ConfigOptions.key("sink.batch-size")
                    .intType()
                    .defaultValue(200)
                    .withDescription("Number of events to buffer before flushing to JDBC target.");

    public static final ConfigOption<Long> BATCH_BYTES=ConfigOptions.key("sink.batch-max-bytes")
            .longType().defaultValue(JdbcSinkConfig.DEFAULT_BATCH_BYTES).withDescription("Estimated buffered event bytes per writer; larger valid events flush alone.");
    public static final ConfigOption<Long> EVENT_BYTES=ConfigOptions.key("sink.event-max-bytes")
            .longType().defaultValue(JdbcSinkConfig.DEFAULT_EVENT_BYTES).withDescription("Maximum estimated bytes of one event including before and after; reject larger events.");
    public static final ConfigOption<Long> FLUSH_INTERVAL_MS =
            ConfigOptions.key("sink.flush-interval-ms")
                    .longType()
                    .defaultValue(1000L)
                    .withDescription("Maximum interval in milliseconds before flushing buffered events.");

    public static final ConfigOption<Boolean> AUTO_CREATE_TABLE =
            ConfigOptions.key("auto-create-table")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription("Whether to automatically create target tables on CreateTableEvent.");

    public static final ConfigOption<Boolean> DLQ_ENABLED =
            ConfigOptions.key("sink.dlq-enabled")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription("Quarantine row errors in local JSON and fail the job without skipping the event.");

    public static final ConfigOption<String> DLQ_TASK = ConfigOptions.key("sink.dlq-task-id")
            .stringType().defaultValue("").withDescription("Managed task id for incident routing.");
    public static final ConfigOption<String> DLQ_PATH = ConfigOptions.key("sink.dlq-directory")
            .stringType().defaultValue("").withDescription("Local incident root on the execution node.");

    public static final ConfigOption<Boolean> ALLOW_KEYLESS =
            ConfigOptions.key("sink.allow-keyless")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription("Explicitly allow unsafe keyless writes (duplicates or broad deletes on recovery).");

    public static final ConfigOption<String> FENCE = ConfigOptions.key("sink.postgres-fence")
            .stringType().defaultValue("").withDescription("Internal lease identity: schema/table/task/owner/epoch; requires precreated keyed PostgreSQL target.");

    public static final ConfigOption<Boolean> IGNORE_DROP_COLUMN =
            ConfigOptions.key("ignore-drop-column")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription(
                            "Ignore source DROP COLUMN events and retain target columns for checkpoint replay. If false, DROP COLUMN events fail; automatic physical column deletion is never supported.");
}
