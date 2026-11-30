import java.util.ServiceLoader;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.StatefulSink;
import org.apache.flink.cdc.common.factories.Factory;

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
        System.out.println("Core factory discovery and StarRocks writer compatibility verified");
    }
}
