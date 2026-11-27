package com.dm8.cdc.connector.source;

import com.dm8.cdc.connector.config.DamengSourceConfig;
import com.dm8.cdc.connector.schema.DamengSchemaResolver;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.source.MetadataAccessor;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;

/** {@link MetadataAccessor} implementation backed by Dameng 8 system catalog views. */
public class DamengMetadataAccessor implements MetadataAccessor {

    private final DamengSourceConfig config;
    private final DamengSchemaResolver resolver;

    public DamengMetadataAccessor(DamengSourceConfig config) {
        this.config = config;
        this.resolver = new DamengSchemaResolver(config);
    }

    @Override
    public List<String> listNamespaces() {
        return Collections.singletonList(config.getDatabaseName());
    }

    @Override
    public List<String> listSchemas(String namespace) {
        try (Connection conn = resolver.openConnection()) {
            return resolver.listSchemas(conn);
        } catch (SQLException e) {
            throw new RuntimeException("Failed to list Dameng 8 schemas", e);
        }
    }

    @Override
    public List<TableId> listTables(String namespace, String schemaName) {
        try (Connection conn = resolver.openConnection()) {
            List<TableId> all = resolver.listMatchedTables(conn);
            if (schemaName == null || schemaName.isBlank()) {
                return all;
            }
            return all.stream()
                    .filter(t -> schemaName.equals(t.getSchemaName()))
                    .collect(Collectors.toList());
        } catch (SQLException e) {
            throw new RuntimeException("Failed to list Dameng 8 tables", e);
        }
    }

    @Override
    public Schema getTableSchema(TableId tableId) {
        try (Connection conn = resolver.openConnection()) {
            return resolver.loadTableSchema(conn, tableId);
        } catch (SQLException e) {
            throw new RuntimeException("Failed to get Dameng 8 schema for " + tableId, e);
        }
    }
}
