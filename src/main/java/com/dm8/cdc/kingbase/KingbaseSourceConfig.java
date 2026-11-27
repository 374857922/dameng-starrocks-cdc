package com.dm8.cdc.kingbase;

import com.dm8.cdc.connector.config.DamengSourceConfig;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.regex.Pattern;

/** Immutable serializable configuration for the KingbaseES Flink CDC 3.7.0 source connector. */
public class KingbaseSourceConfig implements Serializable {
    private static final long serialVersionUID = 1L;

    private final String hostname;
    private final int port;
    private final String username;
    private final String password;
    private final String databaseName;
    private final List<String> tablePatterns;
    private final List<String> excludePatterns;
    private final String slotName;
    private final String decodingPlugin;
    private final DamengSourceConfig.StartupMode startupMode;
    private final long pollIntervalMs;
    private final int snapshotFetchSize;
    private final boolean schemaChangeEnabled;
    private final String serverTimeZone;

    private transient List<Pattern> compiledIncludes;
    private transient List<Pattern> compiledExcludes;

    public KingbaseSourceConfig(
            String hostname,
            int port,
            String username,
            String password,
            String databaseName,
            List<String> tablePatterns,
            List<String> excludePatterns,
            String slotName,
            String decodingPlugin,
            DamengSourceConfig.StartupMode startupMode,
            long pollIntervalMs,
            int snapshotFetchSize,
            boolean schemaChangeEnabled,
            String serverTimeZone) {
        this.hostname = hostname;
        this.port = port;
        this.username = username;
        this.password = password;
        this.databaseName = databaseName;
        this.tablePatterns = Collections.unmodifiableList(new ArrayList<>(tablePatterns));
        this.excludePatterns = Collections.unmodifiableList(new ArrayList<>(excludePatterns));
        this.slotName = sanitizeSlotName(slotName);
        this.decodingPlugin = decodingPlugin;
        this.startupMode = startupMode;
        this.pollIntervalMs = pollIntervalMs;
        this.snapshotFetchSize = snapshotFetchSize;
        this.schemaChangeEnabled = schemaChangeEnabled;
        this.serverTimeZone = serverTimeZone;
    }

    public String getJdbcUrl() {
        return String.format("jdbc:kingbase8://%s:%d/%s", hostname, port, databaseName);
    }

    public String getHostname() { return hostname; }
    public int getPort() { return port; }
    public String getUsername() { return username; }
    public String getPassword() { return password; }
    public String getDatabaseName() { return databaseName; }
    public String getSlotName() { return slotName; }
    public String getDecodingPlugin() { return decodingPlugin; }
    public DamengSourceConfig.StartupMode getStartupMode() { return startupMode; }
    public long getPollIntervalMs() { return pollIntervalMs; }
    public int getSnapshotFetchSize() { return snapshotFetchSize; }
    public boolean isSchemaChangeEnabled() { return schemaChangeEnabled; }
    public String getServerTimeZone() { return serverTimeZone; }

    public boolean matchesTable(String schema, String table) {
        if (schema == null || table == null) return false;
        String full = schema + "." + table;
        String fullWithDb = databaseName + "." + schema + "." + table;
        if (compiledIncludes == null) {
            compiledIncludes = compileAll(tablePatterns);
            compiledExcludes = compileAll(excludePatterns);
        }
        boolean ok = false;
        for (Pattern p : compiledIncludes) {
            if (p.matcher(full).matches() || p.matcher(fullWithDb).matches()) {
                ok = true;
                break;
            }
        }
        if (!ok) return false;
        for (Pattern p : compiledExcludes) {
            if (p.matcher(full).matches() || p.matcher(fullWithDb).matches()) {
                return false;
            }
        }
        return true;
    }

    private static List<Pattern> compileAll(List<String> rawList) {
        List<Pattern> list = new ArrayList<>();
        for (String raw : rawList) {
            String t = raw.trim();
            if (!t.contains("*") && !t.contains("[") && !t.contains("(") && !t.contains("\\")) {
                list.add(Pattern.compile("^" + Pattern.quote(t) + "$"));
            } else {
                list.add(Pattern.compile("^" + t + "$"));
            }
        }
        return list;
    }

    private static String sanitizeSlotName(String raw) {
        if (raw == null || raw.isBlank()) return "flink_cdc_kingbase_slot";
        return raw.toLowerCase().replaceAll("[^a-z0-9_]", "_");
    }
}
