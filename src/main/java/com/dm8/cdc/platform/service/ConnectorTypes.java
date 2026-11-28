package com.dm8.cdc.platform.service;

import com.dm8.cdc.platform.model.PlatformModels.DataSourceConfig;

import java.util.Set;

/** Connector families whose platform behaviour differs from JDBC databases. */
final class ConnectorTypes {
    private ConnectorTypes() {}

    /** Official pipeline sinks without a JDBC namespace, dead-letter files, preview or parity checks. */
    static final Set<String> NON_JDBC_SINKS =
            Set.of("kafka", "elasticsearch", "fluss", "hudi", "iceberg", "maxcompute", "paimon");

    /** Sinks located by a warehouse path or service endpoint in {@link DataSourceConfig#uri}. */
    static final Set<String> URI_SINKS = Set.of("hudi", "iceberg", "maxcompute", "paimon");

    /** Official Flink CDC sources that the platform cannot reconcile against their target. */
    static final Set<String> PARITY_UNSUPPORTED_SOURCES = Set.of("mongodb", "db2", "vitess");

    static final String TIDB_CDC_ENGINE = "tidb-cdc";

    static boolean isTiDbCdc(DataSourceConfig source) {
        return "tidb".equalsIgnoreCase(source.type) && TIDB_CDC_ENGINE.equals(source.captureEngine);
    }
}
