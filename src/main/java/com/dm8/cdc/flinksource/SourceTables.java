package com.dm8.cdc.flinksource;

import java.util.Arrays;
import java.util.List;
import java.util.function.Function;
import java.util.regex.Pattern;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.source.MetadataAccessor;

/** Shared parsing of the {@code tables} option and the static metadata view of the selected tables. */
final class SourceTables {
    private SourceTables() {}

    /** Parses a comma-separated list of exact {@code namespace.table} names. */
    static List<TableId> parse(String connector, String tables) {
        List<TableId> parsed = Arrays.stream(tables.split(",", -1))
                .map(String::trim)
                .map(value -> parseOne(connector, value))
                .distinct()
                .toList();
        if (parsed.isEmpty()) {
            throw new IllegalArgumentException(connector + " requires at least one table");
        }
        return parsed;
    }

    private static TableId parseOne(String connector, String value) {
        int dot = value.indexOf('.');
        if (dot < 1 || dot == value.length() - 1 || value.indexOf('.', dot + 1) >= 0) {
            throw new IllegalArgumentException(
                    connector + " tables must be exact namespace.table names, got '" + value + "'");
        }
        return TableId.tableId(value.substring(0, dot), value.substring(dot + 1));
    }

    /** Debezium include-list entry matching exactly {@code namespace.table}. */
    static String includePattern(TableId table) {
        return Pattern.quote(table.getSchemaName() + "." + table.getTableName());
    }

    /**
     * Metadata view limited to the configured tables. The Flink CDC 3.7 composer does not call the accessor
     * (sources announce schemas through {@code CreateTableEvent}); {@code schemaLoader} serves direct callers.
     */
    static MetadataAccessor accessor(List<TableId> tables, Function<TableId, Schema> schemaLoader) {
        List<String> namespaces =
                tables.stream().map(TableId::getSchemaName).distinct().toList();
        return new MetadataAccessor() {
            @Override
            public List<String> listNamespaces() {
                return List.of();
            }

            @Override
            public List<String> listSchemas(String namespace) {
                return namespaces;
            }

            @Override
            public List<TableId> listTables(String namespace, String schemaName) {
                return tables.stream()
                        .filter(table -> schemaName == null || schemaName.equals(table.getSchemaName()))
                        .toList();
            }

            @Override
            public Schema getTableSchema(TableId tableId) {
                if (!tables.contains(tableId)) {
                    throw new IllegalArgumentException("Table is not selected: " + tableId);
                }
                return schemaLoader.apply(tableId);
            }
        };
    }
}
