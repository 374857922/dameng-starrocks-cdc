import org.apache.kafka.connect.source.SourceConnector;

/** Confirms the connector loads without starting any database connection. */
class ConnectorProbe {
    public static void main(String[] args) throws Exception {
        boolean kingbase = args.length == 1 && "kingbase".equals(args[0]);
        var implementation = Class.forName(kingbase
                ? "io.debezium.connector.kingbase.KBConnector" : "io.debezium.connector.dm.DMConnector")
                .asSubclass(SourceConnector.class);
        var connector = implementation.getConstructor().newInstance();
        var keys = connector.config().names();
        for (String required : new String[]{"database.hostname", "database.user", "snapshot.mode",
                kingbase ? "plugin.name" : "database.connection.adapter"}) {
            if (!keys.contains(required)) {
                throw new IllegalStateException("Missing connector option: " + required);
            }
        }
        connector.taskClass().getConstructor().newInstance();
        System.out.printf("%s %s, task=%s, options=%d%n", implementation.getName(),
                connector.version(), connector.taskClass().getName(), keys.size());
    }
}
