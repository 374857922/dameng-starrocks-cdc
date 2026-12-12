package com.dm8.cdc.platform.service;

import com.dm8.cdc.platform.model.PlatformModels.DataSourceConfig;
import java.util.Set;

/** Connector families whose platform behaviour differs from JDBC databases. */
public final class ConnectorTypes {
    private ConnectorTypes() {}

    /** Official pipeline sinks without a JDBC namespace, dead-letter files, preview or parity checks. */
    static final Set<String> NON_JDBC_SINKS =
            Set.of("kafka", "elasticsearch", "fluss", "hudi", "iceberg", "maxcompute", "paimon");

    public static boolean hasJdbcTarget(String type) {
        return type != null && !NON_JDBC_SINKS.contains(type.strip().toLowerCase(java.util.Locale.ROOT));
    }

    /** Sinks located by a warehouse path or service endpoint in {@link DataSourceConfig#uri}. */
    static final Set<String> URI_SINKS = Set.of("hudi", "iceberg", "maxcompute", "paimon");

    /** Official Flink CDC sources that the platform cannot reconcile against their target. */
    static final Set<String> PARITY_UNSUPPORTED_SOURCES = Set.of("mongodb", "db2", "vitess");

    static final String TIDB_CDC_ENGINE = "tidb-cdc";

    static boolean isTiDbCdc(DataSourceConfig source) {
        return "tidb".equalsIgnoreCase(source.type) && TIDB_CDC_ENGINE.equals(source.captureEngine);
    }

    /**
     * TiDB sources replicated through a TiCDC → Kafka handoff. Their YAML depends on a confirmed handoff, so
     * save, import and load all store none; {@code tidb-cdc} sources get a regular YAML.
     */
    public static boolean isTiDbHandoffSource(DataSourceConfig source) {
        return "tidb".equalsIgnoreCase(source.type) && !isTiDbCdc(source);
    }

    /** DM sources still on the removed self-built LogMiner capture (explicit {@code logminer} or legacy blank engine). */
    public static boolean isDeprecatedDamengSource(DataSourceConfig source) {
        return "dameng".equalsIgnoreCase(source.type)
                && (source.captureEngine == null
                        || source.captureEngine.isBlank()
                        || "logminer".equals(source.captureEngine));
    }
}
