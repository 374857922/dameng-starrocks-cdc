package com.dm8.cdc.sink.starrocks;

import java.util.Optional;
import java.util.Set;
import java.util.regex.Pattern;
import org.apache.flink.cdc.common.event.AddColumnEvent;
import org.apache.flink.cdc.common.event.CreateTableEvent;
import org.apache.flink.cdc.common.event.SchemaChangeEvent;
import org.apache.flink.cdc.common.event.SchemaChangeEventType;
import org.apache.flink.cdc.common.exceptions.SchemaEvolveException;
import org.apache.flink.cdc.common.schema.Column;
import org.apache.flink.cdc.common.sink.DataSink;
import org.apache.flink.cdc.common.sink.EventSinkProvider;
import org.apache.flink.cdc.common.sink.ExistingTableSchemaExpansionSupport;
import org.apache.flink.cdc.common.sink.MetadataApplier;
import org.apache.flink.cdc.common.types.DataTypeChecks;
import org.apache.flink.cdc.common.types.DataTypes;
import org.apache.flink.cdc.common.types.DecimalType;
import org.apache.flink.cdc.connectors.starrocks.sink.StarRocksDataSinkFactory;

/** Uses the official StarRocks writer with SQL Server default handling for target table creation. */
public final class SqlServerStarRocksSinkFactory extends StarRocksDataSinkFactory {
    public static final String IDENTIFIER = "starrocks-sqlserver";
    private static final Pattern SQL_SERVER_GENERATED_DEFAULT = Pattern.compile(
            "(?:sysutcdatetime|sysdatetime|sysdatetimeoffset|getutcdate|getdate)\\s*\\(\\s*\\)",
            Pattern.CASE_INSENSITIVE);
    private static final Pattern SQL_SERVER_CONVERSION =
            Pattern.compile("(?:try_)?(?:convert|cast)\\s*\\(.*\\)", Pattern.CASE_INSENSITIVE | Pattern.DOTALL);

    @Override
    public String identifier() {
        return IDENTIFIER;
    }

    @Override
    public DataSink createDataSink(Context context) {
        var sink = super.createDataSink(context);
        return new DataSink() {
            @Override
            public EventSinkProvider getEventSinkProvider() {
                return sink.getEventSinkProvider();
            }

            @Override
            public MetadataApplier getMetadataApplier() {
                return new SqlServerDefaultsApplier(sink.getMetadataApplier());
            }
        };
    }

    static CreateTableEvent targetCreateEvent(CreateTableEvent event) throws SchemaEvolveException {
        var schema = event.getSchema();
        for (String key : schema.primaryKeys()) {
            var type = schema.getColumn(key).orElseThrow().getType();
            switch (type.getTypeRoot()) {
                case BINARY, VARBINARY, FLOAT, DOUBLE -> throw new SchemaEvolveException(
                        event, "StarRocks primary key does not support column " + key + " of type " + type);
                case TIMESTAMP_WITHOUT_TIME_ZONE, TIMESTAMP_WITH_TIME_ZONE, TIMESTAMP_WITH_LOCAL_TIME_ZONE -> {
                    if (DataTypeChecks.getPrecision(type) > 6) {
                        throw new SchemaEvolveException(
                                event,
                                "StarRocks primary key column " + key
                                        + " exceeds DATETIME microsecond precision; use a lossless key mapping");
                    }
                }
                default -> {}
            }
        }
        var columns = schema.getColumns().stream()
                .map(column -> {
                    var target = targetColumn(column);
                    if (schema.primaryKeys().contains(column.getName())
                            && target.getType() instanceof DecimalType decimal
                            && decimal.getScale() == decimal.getPrecision()) {
                        // Account for the sign, the leading zero and the decimal point.
                        return target.copy(
                                DataTypes.VARCHAR(decimal.getPrecision() + 3).notNull());
                    }
                    return target;
                })
                .toList();
        return columns.equals(schema.getColumns())
                ? event
                : new CreateTableEvent(event.tableId(), schema.copy(columns));
    }

    static AddColumnEvent targetAddEvent(AddColumnEvent event) throws SchemaEvolveException {
        for (var entry : event.getAddedColumns()) {
            Column column = entry.getAddColumn();
            if (!column.getType().isNullable() && targetColumn(column) != column) {
                throw new SchemaEvolveException(
                        event,
                        "StarRocks added NOT NULL column " + column.getName()
                                + " requires an explicit target-side backfill for its SQL Server default");
            }
        }
        var columns = event.getAddedColumns().stream()
                .map(entry -> {
                    var column = targetColumn(entry.getAddColumn());
                    return column == entry.getAddColumn()
                            ? entry
                            : new AddColumnEvent.ColumnWithPosition(
                                    column, entry.getPosition(), entry.getExistedColumnName());
                })
                .toList();
        return columns.equals(event.getAddedColumns()) ? event : new AddColumnEvent(event.tableId(), columns);
    }

    private static Column targetColumn(Column column) {
        String expression = column.getDefaultValueExpression();
        if (!column.isPhysical() || expression == null) {
            return column;
        }
        String value = expression.trim();
        boolean unsupported =
                switch (column.getType().getTypeRoot()) {
                        // The SQL Server connector has already unquoted text literals, so function-like
                        // text defaults cannot be distinguished from source-generated defaults here.
                    case CHAR, VARCHAR -> false;
                    case BINARY, VARBINARY -> !value.isEmpty();
                    default -> SQL_SERVER_GENERATED_DEFAULT.matcher(value).matches()
                            || SQL_SERVER_CONVERSION.matcher(value).matches();
                };
        return unsupported ? Column.physicalColumn(column.getName(), column.getType(), column.getComment()) : column;
    }

    private record SqlServerDefaultsApplier(MetadataApplier delegate) implements MetadataApplier {
        @Override
        public void applySchemaChange(SchemaChangeEvent event) throws SchemaEvolveException {
            if (event instanceof CreateTableEvent create) {
                delegate.applySchemaChange(targetCreateEvent(create));
            } else if (event instanceof AddColumnEvent add) {
                delegate.applySchemaChange(targetAddEvent(add));
            } else {
                delegate.applySchemaChange(event);
            }
        }

        @Override
        public Optional<ExistingTableSchemaExpansionSupport> getExistingTableSchemaExpansionSupport() {
            return delegate.getExistingTableSchemaExpansionSupport();
        }

        @Override
        public MetadataApplier setAcceptedSchemaEvolutionTypes(Set<SchemaChangeEventType> types) {
            var configured = delegate.setAcceptedSchemaEvolutionTypes(types);
            return configured == delegate ? this : new SqlServerDefaultsApplier(configured);
        }

        @Override
        public boolean acceptsSchemaEvolutionType(SchemaChangeEventType type) {
            return delegate.acceptsSchemaEvolutionType(type);
        }

        @Override
        public Set<SchemaChangeEventType> getSupportedSchemaEvolutionTypes() {
            return delegate.getSupportedSchemaEvolutionTypes();
        }

        @Override
        public void close() throws Exception {
            delegate.close();
        }
    }
}
