package com.dm8.cdc.platform.service;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import java.sql.*;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.*;
import static org.junit.jupiter.api.Assertions.*;

@EnabledIfEnvironmentVariable(named="CDC_IT_DIALECT",matches="postgres")
class PostgresLeaseIT {
    private static Connection connect()throws SQLException{
        return DriverManager.getConnection(System.getenv("CDC_IT_URL"),System.getenv("CDC_IT_USER"),System.getenv("CDC_IT_PASSWORD"));
    }
    @Test void concurrentOwnerFencingAndMonotonicEpoch()throws Exception{
        assertEquals("YES",System.getenv("CDC_IT_ALLOW_DDL"));
        String schema=System.getenv("CDC_IT_NAMESPACE");
        assertTrue(schema.matches("[A-Za-z_][A-Za-z0-9_]{0,62}"));
        String name="dsp_lease_"+UUID.randomUUID().toString().replace("-","");
        String table="\""+schema+"\".\""+name+"\"";
        String data="\""+schema+"\".\""+name+"_data\"";
        var lease=new PostgresTaskLease(schema,name);
        var ownerA=UUID.randomUUID();var ownerB=UUID.randomUUID();
        var pool=Executors.newSingleThreadExecutor();
        try(var c=connect();var other=connect();var writer=connect()){
            try(var st=c.createStatement()){
                st.execute("CREATE TABLE "+table+" (task_key VARCHAR(128) PRIMARY KEY, owner_id UUID NOT NULL, epoch BIGINT NOT NULL, expires_at TIMESTAMPTZ NOT NULL)");
                st.execute("CREATE TABLE "+data+" (id INT PRIMARY KEY)");
            }
            try{
                var a=lease.acquire(c,"task",ownerA,Duration.ofSeconds(2)).orElseThrow();
                assertTrue(lease.acquire(other,"task",ownerB,Duration.ofSeconds(5)).isEmpty());
                assertEquals(a.epoch(),lease.renew(c,a,Duration.ofSeconds(2)).orElseThrow().epoch());
                writer.setAutoCommit(false);
                lease.fenceTransaction(writer,a);
                try(var st=writer.createStatement()){st.executeUpdate("INSERT INTO "+data+" VALUES (1)");}
                // Use DB clock to wait for expiry while the writer holds its transaction lock.
                Thread.sleep(2300);
                var requested=new CountDownLatch(1);
                var next=pool.submit(()->{requested.countDown();return lease.acquire(other,"task",ownerB,Duration.ofSeconds(30));});
                assertTrue(requested.await(3,TimeUnit.SECONDS));
                try{assertThrows(TimeoutException.class,()->next.get(400,TimeUnit.MILLISECONDS));}
                finally{writer.commit();}
                var b=next.get(10,TimeUnit.SECONDS).orElseThrow();
                assertEquals(a.epoch()+1,b.epoch());
                assertTrue(lease.renew(c,a,Duration.ofSeconds(5)).isEmpty());
                assertFalse(lease.release(c,a));
                assertThrows(SQLException.class,()->lease.fenceTransaction(writer,a));
                writer.rollback();
                lease.fenceTransaction(writer,b);
                try(var st=writer.createStatement()){st.executeUpdate("INSERT INTO "+data+" VALUES (2)");}
                writer.commit();
                assertTrue(lease.release(c,b));
                var again=lease.acquire(c,"task",ownerA,Duration.ofSeconds(30)).orElseThrow();
                assertEquals(b.epoch()+1,again.epoch());
                try(var st=c.createStatement();var rs=st.executeQuery("SELECT count(*) FROM "+data)){
                    assertTrue(rs.next());assertEquals(2,rs.getInt(1));
                }
            }finally{
                writer.rollback();
                try(var st=c.createStatement()){st.execute("DROP TABLE "+data);st.execute("DROP TABLE "+table);}
            }
        }finally{pool.shutdownNow();}
    }
}
