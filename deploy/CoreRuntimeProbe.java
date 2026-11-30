import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.StatefulSink;
import org.apache.flink.cdc.common.data.GenericRecordData;
import org.apache.flink.cdc.common.data.TimestampData;
import org.apache.flink.cdc.common.factories.Factory;
import org.apache.flink.cdc.common.types.DataTypes;
import org.apache.flink.cdc.connectors.starrocks.sink.StarRocksUtils;

class CoreRuntimeProbe {
    public static void main(String[] args) throws ReflectiveOperationException {
        var identifiers = ServiceLoader.load(Factory.class).stream()
                .map(ServiceLoader.Provider::get)
                .map(Factory::identifier)
                .collect(Collectors.toSet());
        var required = Set.of("dameng-debezium", "kingbase-debezium", "mysql",
                "postgres", "sqlserver", "mongodb", "starrocks", "jdbc");
        if (!identifiers.containsAll(required)) {
            throw new IllegalStateException("Missing core factory: " + identifiers);
        }
        var legacyContext = Class.forName(Sink.class.getName() + "$InitContext");
        StatefulSink.class.getMethod("createWriter", legacyContext);
        var field = StarRocksUtils.createFieldGetter(DataTypes.TIMESTAMP(6), 0, ZoneOffset.UTC);
        var timestamp = TimestampData.fromLocalDateTime(LocalDateTime.parse("2026-10-21T17:31:27.000009"));
        if (!"2026-10-21 17:31:27.000009".equals(field.getFieldOrNull(GenericRecordData.of(timestamp)))) {
            throw new IllegalStateException("StarRocks writer lost timestamp microseconds");
        }
        System.out.println("Core factory discovery, StarRocks writer compatibility and microseconds verified");
    }
}
