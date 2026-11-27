package com.dm8.cdc.connector.config;

import org.apache.flink.cdc.common.event.TableId;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.regex.Pattern;

/** Serializable immutable configuration for the Dameng 8 Flink CDC pipeline connector. */
public class DamengSourceConfig implements Serializable {
    private static final long serialVersionUID = 1L;

    public enum StartupMode {
        INITIAL,
        LATEST_OFFSET,
        SPECIFIC_OFFSET;

        public static StartupMode fromString(String value) {
            if (value == null || value.isBlank()) {
                return INITIAL;
            }
            switch (value.trim().toLowerCase(Locale.ROOT)) {
                case "initial":
                    return INITIAL;
                case "latest-offset":
                case "latest":
                    return LATEST_OFFSET;
                case "specific-offset":
                case "specific":
                    return SPECIFIC_OFFSET;
                default:
                    throw new IllegalArgumentException("Unsupported scan.startup.mode: " + value);
            }
        }
    }

    private final String hostname;
    private final int port;
    private final String username;
    private final String password;
    private final String databaseName;
    private final List<String> tablePatterns;
    private final List<String> excludeTablePatterns;
    private final StartupMode startupMode;
    private final long startupSpecificScn;
    private final long logMinerPollIntervalMs;
    private final long logMinerScnBatchSize;
    private final int snapshotFetchSize;
    private final int snapshotChunkSize;
    private final long snapshotChunkSleepMs;
    private final boolean schemaChangeEnabled;
    private final String serverTimeZone;

    private transient List<Pattern> compiledIncludes;
    private transient List<Pattern> compiledExcludes;

    public DamengSourceConfig(
            String hostname,
            int port,
            String username,
            String password,
            String databaseName,
            List<String> tablePatterns,
            List<String> excludeTablePatterns,
            StartupMode startupMode,
            long startupSpecificScn,
            long logMinerPollIntervalMs,
            long logMinerScnBatchSize,
            int snapshotFetchSize,
            boolean schemaChangeEnabled,
            String serverTimeZone) {
        this(
                hostname,
                port,
                username,
                password,
                databaseName,
                tablePatterns,
                excludeTablePatterns,
                startupMode,
                startupSpecificScn,
                logMinerPollIntervalMs,
                logMinerScnBatchSize,
                snapshotFetchSize,
                100000,
                0L,
                schemaChangeEnabled,
                serverTimeZone);
    }

    public DamengSourceConfig(
            String hostname,
            int port,
            String username,
            String password,
            String databaseName,
            List<String> tablePatterns,
            List<String> excludeTablePatterns,
            StartupMode startupMode,
            long startupSpecificScn,
            long logMinerPollIntervalMs,
            long logMinerScnBatchSize,
            int snapshotFetchSize,
            int snapshotChunkSize,
            boolean schemaChangeEnabled,
            String serverTimeZone) {
        this(
                hostname,
                port,
                username,
                password,
                databaseName,
                tablePatterns,
                excludeTablePatterns,
                startupMode,
                startupSpecificScn,
                logMinerPollIntervalMs,
                logMinerScnBatchSize,
                snapshotFetchSize,
                snapshotChunkSize,
                0L,
                schemaChangeEnabled,
                serverTimeZone);
    }

    public DamengSourceConfig(
            String hostname,
            int port,
            String username,
            String password,
            String databaseName,
            List<String> tablePatterns,
            List<String> excludeTablePatterns,
            StartupMode startupMode,
            long startupSpecificScn,
            long logMinerPollIntervalMs,
            long logMinerScnBatchSize,
            int snapshotFetchSize,
            int snapshotChunkSize,
            long snapshotChunkSleepMs,
            boolean schemaChangeEnabled,
            String serverTimeZone) {
        this.hostname = hostname;
        this.port = port;
        this.username = username;
        this.password = password;
        this.databaseName = databaseName;
        this.tablePatterns = Collections.unmodifiableList(new ArrayList<>(tablePatterns));
        this.excludeTablePatterns =
                Collections.unmodifiableList(new ArrayList<>(excludeTablePatterns));
        this.startupMode = startupMode;
        this.startupSpecificScn = startupSpecificScn;
        this.logMinerPollIntervalMs = logMinerPollIntervalMs;
        this.logMinerScnBatchSize = logMinerScnBatchSize;
        this.snapshotFetchSize = snapshotFetchSize;
        this.snapshotChunkSize = Math.max(0, snapshotChunkSize);
        this.snapshotChunkSleepMs = Math.max(0L, snapshotChunkSleepMs);
        this.schemaChangeEnabled = schemaChangeEnabled;
        this.serverTimeZone = serverTimeZone;
    }

    public String getJdbcUrl() {
        return String.format("jdbc:dm://%s:%d?zeroDateTimeBehavior=convertToNull", hostname, port);
    }

    public String getHostname() {
        return hostname;
    }

    public int getPort() {
        return port;
    }

    public String getUsername() {
        return username;
    }

    public String getPassword() {
        return password;
    }

    public String getDatabaseName() {
        return databaseName;
    }

    public List<String> getTablePatterns() {
        return tablePatterns;
    }

    public List<String> getExcludeTablePatterns() {
        return excludeTablePatterns;
    }

    public StartupMode getStartupMode() {
        return startupMode;
    }

    public long getStartupSpecificScn() {
        return startupSpecificScn;
    }

    public long getLogMinerPollIntervalMs() {
        return logMinerPollIntervalMs;
    }

    public long getLogMinerScnBatchSize() {
        return logMinerScnBatchSize;
    }

    public int getSnapshotFetchSize() {
        return snapshotFetchSize;
    }

    public int getSnapshotChunkSize() {
        return snapshotChunkSize;
    }

    public long getSnapshotChunkSleepMs() {
        return snapshotChunkSleepMs;
    }

    /** 判断配置的表清单是否全部为精确表名（不含正则通配符），供 LogMiner SQL 谓词下推优化使用。 */
    public boolean hasOnlyExactTablePatterns() {
        if (tablePatterns.isEmpty()) {
            return false;
        }
        for (String raw : tablePatterns) {
            String t = raw.trim();
            if (t.contains("*") || t.contains("[") || t.contains("(") || t.contains("\\")) {
                return false;
            }
        }
        return true;
    }

    public boolean isSchemaChangeEnabled() {
        return schemaChangeEnabled;
    }

    public String getServerTimeZone() {
        return serverTimeZone;
    }

    public boolean matchesTable(TableId tableId) {
        return matchesTable(tableId.getSchemaName(), tableId.getTableName());
    }

    public boolean matchesTable(String schemaName, String tableName) {
        if (schemaName == null || tableName == null) {
            return false;
        }
        String fullName = schemaName + "." + tableName;
        ensurePatternsCompiled();
        boolean included = false;
        for (Pattern p : compiledIncludes) {
            if (p.matcher(fullName).matches()) {
                included = true;
                break;
            }
        }
        if (!included) {
            return false;
        }
        for (Pattern p : compiledExcludes) {
            if (p.matcher(fullName).matches()) {
                return false;
            }
        }
        return true;
    }

    private void ensurePatternsCompiled() {
        if (compiledIncludes == null) {
            List<Pattern> inc = new ArrayList<>();
            for (String raw : tablePatterns) {
                inc.add(compilePattern(raw));
            }
            this.compiledIncludes = inc;
        }
        if (compiledExcludes == null) {
            List<Pattern> exc = new ArrayList<>();
            for (String raw : excludeTablePatterns) {
                exc.add(compilePattern(raw));
            }
            this.compiledExcludes = exc;
        }
    }

    private static Pattern compilePattern(String raw) {
        String trimmed = raw.trim();
        // Support both exact names like "CDC_USER.DM_PROD_ORDER" and regex like "CDC_USER\\..*"
        if (!trimmed.contains("*") && !trimmed.contains("[") && !trimmed.contains("(") && !trimmed.contains("\\")) {
            return Pattern.compile("^" + Pattern.quote(trimmed) + "$");
        }
        return Pattern.compile("^" + trimmed + "$");
    }

    public static List<String> splitPatterns(String csv) {
        if (csv == null || csv.isBlank()) {
            return Collections.emptyList();
        }
        List<String> result = new ArrayList<>();
        for (String part : csv.split(",")) {
            String trimmed = part.trim();
            if (!trimmed.isEmpty()) {
                result.add(trimmed);
            }
        }
        return result;
    }
}
