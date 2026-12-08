package com.dm8.cdc.platform.service;

import com.dm8.cdc.platform.model.PlatformModels.DataSourceConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import java.sql.*;
import java.util.List;
import static org.junit.jupiter.api.Assertions.*;

class JdbcBatchSyncServiceTest {
    private static JdbcBatchSyncService.Input input(String mode,String field,int interval,int size,int lookback) {
        return new JdbcBatchSyncService.Input("test","source","target","orders","orders",mode,field,interval,size,lookback);
    }
    @Test void validatesModesAndBounds() {
        assertDoesNotThrow(()->JdbcBatchSyncService.validate(input("FULL",null,0,1000,0)));
        assertDoesNotThrow(()->JdbcBatchSyncService.validate(input("ID",null,5,100,0)));
        assertDoesNotThrow(()->JdbcBatchSyncService.validate(input("TIME","updated_at",5,100,10)));
        assertThrows(IllegalArgumentException.class,()->JdbcBatchSyncService.validate(input("TIME","updated_at",5,100,0)));
        assertThrows(IllegalArgumentException.class,()->JdbcBatchSyncService.validate(input("TIME","x;delete",5,100,10)));
        assertThrows(IllegalArgumentException.class,()->JdbcBatchSyncService.validate(input("FULL",null,1441,100,0)));
        assertThrows(IllegalArgumentException.class,()->JdbcBatchSyncService.validate(input("FULL",null,5,1001,0)));
        assertThrows(IllegalArgumentException.class,()->JdbcBatchSyncService.validate(input("TRUNCATE",null,5,100,0)));
        assertThrows(IllegalArgumentException.class,()->JdbcBatchSyncService.identifier("orders` WHERE 1=1"));
    }
    @Test void generatesParameterizedNonDestructiveUpsert() {
        assertEquals("INSERT INTO `db`.`orders` (`id`,`name`) VALUES (?,?) ON DUPLICATE KEY UPDATE `name`=VALUES(`name`)",
                JdbcBatchSyncService.upsert(JdbcBatchSyncService.table("db","orders"),List.of("id","name"),"id"));
    }
    @Test
    @EnabledIfEnvironmentVariable(named="CDC_BATCH_MYSQL_TEST",matches="true")
    void realMysqlWithoutBinlog() throws Exception {
        DataSourceConfig source=ds("source",Integer.parseInt(System.getenv("CDC_BATCH_SOURCE_PORT")),"batch_reader","batch-reader-secret");
        DataSourceConfig sourceAdmin=ds("source-admin",source.port,"root",System.getenv("CDC_BATCH_ROOT_PASSWORD"));
        DataSourceConfig target=ds("target",Integer.parseInt(System.getenv("CDC_BATCH_TARGET_PORT")),"root",System.getenv("CDC_BATCH_ROOT_PASSWORD"));
        String ddl="CREATE TABLE orders (id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY, name VARCHAR(40) NOT NULL, updated_at DATETIME(6) NOT NULL) ENGINE=InnoDB";
        try(Connection a=connect(sourceAdmin);Connection b=connect(target);Statement s=a.createStatement();Statement t=b.createStatement()){
            try(ResultSet r=s.executeQuery("SELECT @@GLOBAL.log_bin")){assertTrue(r.next());assertEquals(0,r.getInt(1));}
            s.execute("DROP TABLE IF EXISTS orders"); t.execute("DROP TABLE IF EXISTS orders");
            s.execute(ddl);t.execute(ddl);
            s.execute("CREATE USER IF NOT EXISTS 'batch_reader'@'%' IDENTIFIED BY 'batch-reader-secret'");
            s.execute("GRANT SELECT ON batch_test.* TO 'batch_reader'@'%'");
            s.execute("INSERT INTO orders VALUES (1,'one','2020-01-01 00:00:00.123456'),(2,'two','2020-01-01 00:00:00.123456'),(3,'three','2020-01-01 00:00:01')");
            var id=input("ID",null,5,1,0);
            var first=JdbcBatchSyncService.execute(id,source,target,null);
            assertEquals("3",first.watermark());assertEquals(3,first.rows());
            s.execute("INSERT INTO orders VALUES(4,'four','2020-01-01 00:00:02')");
            assertEquals(1,JdbcBatchSyncService.execute(id,source,target,first.watermark()).rows());
            s.execute("UPDATE orders SET name='changed' WHERE id=1");
            assertEquals(4,JdbcBatchSyncService.execute(input("FULL",null,5,2,0),source,target,null).rows());
            try(ResultSet r=t.executeQuery("SELECT name FROM orders WHERE id=1")){assertTrue(r.next());assertEquals("changed",r.getString(1));}
            var time=input("TIME","updated_at",5,1,10);
            var ts=JdbcBatchSyncService.execute(time,source,target,null);
            assertEquals(4,ts.rows());assertNotNull(ts.watermark());
            s.execute("UPDATE orders SET name='recent',updated_at=UTC_TIMESTAMP(6)-INTERVAL 120 SECOND WHERE id=1");
            JdbcBatchSyncService.execute(time,source,target,ts.watermark());
            // Force a deterministic second window rather than relying on wall-clock microseconds.
            JdbcBatchSyncService.execute(time,source,target,"2020-01-01 00:00:00.000000");
            try(ResultSet r=t.executeQuery("SELECT name FROM orders WHERE id=1")){assertTrue(r.next());assertEquals("recent",r.getString(1));}
            t.execute("CREATE UNIQUE INDEX extra_unique ON orders(name)");
            assertThrows(IllegalArgumentException.class,()->JdbcBatchSyncService.execute(input("FULL",null,5,2,0),source,target,null));
        }
    }
    private static Connection connect(DataSourceConfig d)throws SQLException{
        return DriverManager.getConnection(DiagnosticService.buildJdbcUrl(d),d.username,d.password);
    }
    private static DataSourceConfig ds(String id,int port,String user,String pass){
        DataSourceConfig d=new DataSourceConfig();d.id=id;d.name=id;d.type="mysql";d.host="127.0.0.1";d.port=port;
        d.databaseName="batch_test";d.username=user;d.password=pass;d.serverTimeZone="UTC";return d;
    }
}
