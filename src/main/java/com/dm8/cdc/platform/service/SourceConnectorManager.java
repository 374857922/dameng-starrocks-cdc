package com.dm8.cdc.platform.service;

import com.dm8.cdc.connector.debezium.DamengDebeziumSourceFactory;
import com.dm8.cdc.connector.debezium.KingbaseDebeziumSourceFactory;
import com.dm8.cdc.connector.factory.DamengDataSourceFactory;
import com.dm8.cdc.platform.model.PlatformModels.DataSourceConfig;

import java.util.Set;

final class SourceConnectorManager {
    private SourceConnectorManager() {}

    static void validateSelection(DataSourceConfig source) {
        String engine = source.captureEngine;
        if (engine == null || engine.isBlank()) return;
        if ("dameng".equalsIgnoreCase(source.type) && "logminer".equals(engine)) {
            throw new IllegalArgumentException(DamengDataSourceFactory.DEPRECATION_MESSAGE);
        }
        if (ConnectorTypes.isTiDbCdc(source)) return;
        if (!("dameng".equalsIgnoreCase(source.type) || "kingbase".equalsIgnoreCase(source.type))
                || !"debezium".equals(engine)) {
            throw new IllegalArgumentException("不支持的数据库采集方式");
        }
    }

    static String pipelineType(DataSourceConfig source, String normalizedType) {
        validateSelection(source);
        if ("dameng".equals(normalizedType)) {
            // Legacy records without an engine were LogMiner sources; switching them silently would
            // discard their checkpoint semantics, so the operator must re-select Debezium.
            if (!"debezium".equals(source.captureEngine)) {
                throw new IllegalArgumentException(DamengDataSourceFactory.DEPRECATION_MESSAGE);
            }
            return DamengDebeziumSourceFactory.IDENTIFIER;
        }
        if ("kingbase".equals(normalizedType)) return KingbaseDebeziumSourceFactory.IDENTIFIER;
        if (ConnectorTypes.isTiDbCdc(source)) return ConnectorTypes.TIDB_CDC_ENGINE;
        if ("db2".equals(normalizedType)) return "db2-cdc";
        if ("vitess".equals(normalizedType)) return "vitess-cdc";
        return Set.of("mariadb", "oceanbase").contains(normalizedType) ? "mysql" : normalizedType;
    }

    static void validateInstalled(DataSourceConfig source) {
        validateSelection(source);
        if ("kingbase".equalsIgnoreCase(source.type)) {
            KingbaseDebeziumSourceFactory.requireInstalled();
        } else if ("debezium".equals(source.captureEngine)) {
            DamengDebeziumSourceFactory.requireInstalled(Thread.currentThread().getContextClassLoader());
        }
    }
}
