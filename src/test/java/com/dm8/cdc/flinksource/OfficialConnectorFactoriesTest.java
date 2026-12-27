package com.dm8.cdc.flinksource;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.flink.cdc.common.configuration.Configuration;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.factories.DataSinkFactory;
import org.apache.flink.cdc.common.factories.DataSourceFactory;
import org.apache.flink.cdc.common.factories.FactoryHelper;
import org.apache.flink.cdc.common.source.FlinkSourceFunctionProvider;
import org.apache.flink.cdc.common.source.FlinkSourceProvider;
import org.apache.flink.cdc.composer.utils.FactoryDiscoveryUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class OfficialConnectorFactoriesTest {
    @Test
    void discoversNewSourcesAndOfficialSinks() {
        assertInstanceOf(
                Db2CdcSourceFactory.class,
                FactoryDiscoveryUtils.getFactoryByIdentifier("db2-cdc", DataSourceFactory.class));
        assertInstanceOf(
                VitessCdcSourceFactory.class,
                FactoryDiscoveryUtils.getFactoryByIdentifier("vitess-cdc", DataSourceFactory.class));
        assertInstanceOf(
                TiDbCdcSourceFactory.class,
                FactoryDiscoveryUtils.getFactoryByIdentifier("tidb-cdc", DataSourceFactory.class));
        for (String sink : List.of("elasticsearch", "fluss", "hudi", "iceberg", "maxcompute", "oceanbase", "paimon")) {
            assertNotNull(FactoryDiscoveryUtils.getFactoryByIdentifier(sink, DataSinkFactory.class), sink);
        }
    }

    @Test
    void createsLakehouseSinksOnLocalWarehouseWithoutNetwork(@TempDir Path dir) {
        assertNotNull(sink(
                "paimon",
                Map.of(
                        "catalog.properties.metastore",
                        "filesystem",
                        "catalog.properties.warehouse",
                        dir.resolve("paimon").toUri().toString())));
        assertNotNull(sink(
                "iceberg",
                Map.of(
                        "catalog.properties.type",
                        "hadoop",
                        "catalog.properties.warehouse",
                        dir.resolve("iceberg").toUri().toString())));
        assertNotNull(sink(
                "hudi", Map.of("path", dir.resolve("hudi").toUri().toString(), "hoodie.table.type", "MERGE_ON_READ")));
    }

    @Test
    void buildsSourcesWithoutConnecting() {
        var db2 = source(
                "db2-cdc",
                Map.of(
                        "hostname",
                        "db2.example.test",
                        "username",
                        "db2inst1",
                        "password",
                        "secret",
                        "database-name",
                        "TESTDB",
                        "tables",
                        "DB2INST1.ORDERS,DB2INST1.ITEMS"));
        assertInstanceOf(FlinkSourceProvider.class, db2.getEventSourceProvider());
        assertEquals(
                List.of(TableId.tableId("DB2INST1", "ORDERS"), TableId.tableId("DB2INST1", "ITEMS")),
                db2.getMetadataAccessor().listTables(null, "DB2INST1"));

        var vitess = source(
                "vitess-cdc",
                Map.of(
                        "hostname",
                        "vtgate.example.test",
                        "keyspace",
                        "commerce",
                        "tables",
                        "commerce.orders",
                        "tablet-type",
                        "replica"));
        assertInstanceOf(FlinkSourceFunctionProvider.class, vitess.getEventSourceProvider());

        var tidb = source(
                "tidb-cdc",
                Map.of(
                        "pd-addresses",
                        "pd1.example.test:2379",
                        "database-name",
                        "app",
                        "tables",
                        "app.orders",
                        "scan.startup.mode",
                        "latest-offset"));
        assertInstanceOf(FlinkSourceFunctionProvider.class, tidb.getEventSourceProvider());
    }

    @Test
    void rejectsUnsupportedSourceSettings() {
        Map<String, String> vitess = Map.of("hostname", "vtgate", "keyspace", "commerce", "tables", "commerce.orders");
        assertThrows(
                IllegalArgumentException.class,
                () -> source("vitess-cdc", with(vitess, "scan.startup.mode", "initial")));
        assertThrows(
                IllegalArgumentException.class, () -> source("vitess-cdc", with(vitess, "tables", "other.orders")));
        assertThrows(IllegalArgumentException.class, () -> source("vitess-cdc", with(vitess, "tablet-type", "leader")));
        assertThrows(IllegalArgumentException.class, () -> new VitessCdcSourceFactory()
                .createDataSource(new FactoryHelper.DefaultContext(
                        Configuration.fromMap(vitess),
                        Configuration.fromMap(Map.of("parallelism", "2")),
                        getClass().getClassLoader())));

        Map<String, String> tidb = Map.of("pd-addresses", "pd:2379", "database-name", "app", "tables", "app.orders");
        var multi = source("tidb-cdc", with(tidb, "tables", "app.orders,app.items"));
        assertEquals(List.of(TableId.tableId("app", "orders"), TableId.tableId("app", "items")),
                multi.getMetadataAccessor().listTables(null, "app"));
        for (String bad : List.of("app.orders,other.items", "app.orders,app.Orders", "app.*", "app.a,")) {
            assertThrows(IllegalArgumentException.class, () -> source("tidb-cdc", with(tidb, "tables", bad)), bad);
        }
        assertThrows(IllegalArgumentException.class, () -> source("tidb-cdc", with(tidb, "tables", "other.orders")));

        assertThrows(
                IllegalArgumentException.class,
                () -> source(
                        "db2-cdc",
                        Map.of(
                                "hostname",
                                "db2",
                                "username",
                                "u",
                                "password",
                                "p",
                                "database-name",
                                "TESTDB",
                                "tables",
                                "ORDERS")));
    }

    private static Map<String, String> with(Map<String, String> base, String key, String value) {
        var copy = new HashMap<>(base);
        copy.put(key, value);
        return copy;
    }

    private static org.apache.flink.cdc.common.source.DataSource source(
            String identifier, Map<String, String> options) {
        return FactoryDiscoveryUtils.getFactoryByIdentifier(identifier, DataSourceFactory.class)
                .createDataSource(context(options));
    }

    private static org.apache.flink.cdc.common.sink.DataSink sink(String identifier, Map<String, String> options) {
        return FactoryDiscoveryUtils.getFactoryByIdentifier(identifier, DataSinkFactory.class)
                .createDataSink(context(options));
    }

    private static FactoryHelper.DefaultContext context(Map<String, String> options) {
        return new FactoryHelper.DefaultContext(
                Configuration.fromMap(options),
                new Configuration(),
                OfficialConnectorFactoriesTest.class.getClassLoader());
    }
}
