package com.dm8.cdc.tidb;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.math.BigInteger;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.flink.cdc.common.configuration.ConfigOption;
import org.apache.flink.cdc.common.configuration.ConfigOptions;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.factories.DataSourceFactory;
import org.apache.flink.cdc.common.factories.FactoryHelper;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.source.DataSource;
import org.apache.flink.cdc.common.source.FlinkSourceProvider;
import org.apache.flink.cdc.common.source.MetadataAccessor;
import org.apache.flink.cdc.common.types.DataType;
import org.apache.flink.cdc.common.types.DataTypes;

/** Pipeline entry point for a TiCDC handoff with a frozen source schema. */
public final class TiDbPipelineSourceFactory implements DataSourceFactory {
    private static final ConfigOption<String> BROKERS = stringOption("kafka.bootstrap.servers");
    private static final ConfigOption<String> TOPIC = stringOption("kafka.topic");
    private static final ConfigOption<String> HANDOFF_ID = stringOption("handoff.id");
    private static final ConfigOption<String> TSO = stringOption("handoff.tso");
    private static final ConfigOption<String> SCHEMAS = stringOption("handoff.schemas");
    private static final ConfigOption<Long> OFFSET =
            ConfigOptions.key("handoff.offset").longType().noDefaultValue();

    private static ConfigOption<String> stringOption(String key) {
        return ConfigOptions.key(key).stringType().noDefaultValue();
    }

    public record ColumnSpec(String name, String type, boolean nullable, int precision, int scale, String sourceType) {}

    public record TableSpec(String database, String table, List<ColumnSpec> columns, List<String> primaryKeys) {}

    @Override
    public String identifier() {
        return "tidb";
    }

    @Override
    public Set<ConfigOption<?>> requiredOptions() {
        return Set.of(BROKERS, TOPIC, HANDOFF_ID, TSO, SCHEMAS, OFFSET);
    }

    @Override
    public Set<ConfigOption<?>> optionalOptions() {
        return Set.of();
    }

    @Override
    public DataSource createDataSource(Context context) {
        FactoryHelper.createFactoryHelper(this, context).validate();
        var config = context.getFactoryConfiguration();
        var schemas = parseSchemas(config.get(SCHEMAS));
        String handoffId = config.get(HANDOFF_ID);
        long offset = config.get(OFFSET);
        if (handoffId.isBlank() || offset < 0) {
            throw new IllegalArgumentException("Invalid TiDB handoff identity or offset");
        }
        var source = new TiDbKafkaSource(
                config.get(BROKERS),
                config.get(TOPIC),
                handoffId,
                offset,
                new BigInteger(TiDbHandoff.validTso(config.get(TSO))),
                schemas);
        return new DataSource() {
            @Override
            public FlinkSourceProvider getEventSourceProvider() {
                return FlinkSourceProvider.of(source);
            }

            @Override
            public MetadataAccessor getMetadataAccessor() {
                return new MetadataAccessor() {
                    @Override
                    public List<String> listNamespaces() {
                        return List.of();
                    }

                    @Override
                    public List<String> listSchemas(String namespace) {
                        return schemas.keySet().stream()
                                .map(TableId::getSchemaName)
                                .distinct()
                                .toList();
                    }

                    @Override
                    public List<TableId> listTables(String namespace, String schemaName) {
                        return schemas.keySet().stream()
                                .filter(id -> schemaName == null || schemaName.equals(id.getSchemaName()))
                                .toList();
                    }

                    @Override
                    public Schema getTableSchema(TableId tableId) {
                        var schema = schemas.get(tableId);
                        if (schema == null)
                            throw new IllegalArgumentException("TiDB table is not in the handoff: " + tableId);
                        return schema;
                    }
                };
            }
        };
    }

    static Map<TableId, Schema> parseSchemas(String json) {
        List<TableSpec> tables;
        try {
            tables = new ObjectMapper().readValue(json, new TypeReference<>() {});
        } catch (IOException e) {
            throw new IllegalArgumentException("Invalid TiDB handoff schema JSON", e);
        }
        if (tables == null || tables.isEmpty()) throw new IllegalArgumentException("No TiDB tables in handoff");
        var output = new LinkedHashMap<TableId, Schema>();
        for (var table : tables) {
            if (table.database() == null
                    || table.database().isBlank()
                    || table.table() == null
                    || table.table().isBlank()
                    || table.primaryKeys() == null
                    || table.primaryKeys().isEmpty()
                    || table.columns() == null
                    || table.columns().isEmpty()) {
                throw new IllegalArgumentException("TiDB handoff requires tables with columns and primary keys");
            }
            var id = TableId.tableId(table.database(), table.table());
            var builder = Schema.newBuilder();
            var names = new java.util.HashSet<String>();
            for (var column : table.columns()) {
                if (column.name() == null || column.name().isBlank() || !names.add(column.name())) {
                    throw new IllegalArgumentException("Invalid or duplicated TiDB column in " + id);
                }
                var type = columnType(column);
                if (table.primaryKeys().contains(column.name())
                        && type.getTypeRoot() == org.apache.flink.cdc.common.types.DataTypeRoot.BOOLEAN) {
                    throw new IllegalArgumentException("Unsupported TiDB primary key type: " + column.name());
                }
                builder.physicalColumn(
                        column.name(),
                        column.nullable() && !table.primaryKeys().contains(column.name()) ? type : type.notNull());
            }
            if (!names.containsAll(table.primaryKeys())
                    || Set.copyOf(table.primaryKeys()).size()
                            != table.primaryKeys().size()) {
                throw new IllegalArgumentException("Invalid TiDB primary key in " + id);
            }
            if (output.putIfAbsent(id, builder.primaryKey(table.primaryKeys()).build()) != null) {
                throw new IllegalArgumentException("Duplicated TiDB handoff table " + id);
            }
        }
        return output;
    }

    private static DataType columnType(ColumnSpec col) {
        return switch (col.type()) {
            case "STRING" -> DataTypes.STRING();
            case "TINYINT" -> DataTypes.TINYINT();
            case "SMALLINT" -> DataTypes.SMALLINT();
            case "INT" -> DataTypes.INT();
            case "BIGINT" -> DataTypes.BIGINT();
            case "BOOLEAN" -> DataTypes.BOOLEAN();
            case "DECIMAL" -> DataTypes.DECIMAL(col.precision(), col.scale());
            default -> throw new IllegalArgumentException("Unsupported TiDB column type: " + col.type());
        };
    }
}
