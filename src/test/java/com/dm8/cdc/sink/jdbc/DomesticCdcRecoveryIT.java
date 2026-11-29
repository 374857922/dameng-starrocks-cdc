package com.dm8.cdc.sink.jdbc;

import com.dm8.cdc.platform.model.PlatformModels.DataSourceConfig;
import com.dm8.cdc.platform.model.PlatformModels.SyncTaskConfig;
import com.dm8.cdc.platform.service.DiagnosticService;
import com.dm8.cdc.platform.service.FlinkRecovery;
import com.dm8.cdc.platform.service.PipelineYamlBuilder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.CleanupMode;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

/** Real, opt-in domestic source -> packaged Flink process -> database recovery acceptance gate. */
class DomesticCdcRecoveryIT {
    @TempDir(cleanup = CleanupMode.ON_SUCCESS) Path work;
    private static final Duration PHASE_TIMEOUT = Duration.ofMinutes(setting("CDC_E2E_PHASE_MINUTES",3,1,90));
    private static int setting(String key,int def,int min,int max){int value=Integer.parseInt(System.getenv().getOrDefault(key,String.valueOf(def)));if(value<min||value>max)throw new IllegalArgumentException(key+" outside bounds");return value;}
    private static final String LARGE = "数据同步-中文-".repeat(12000);

    record Digest(long count,String sha256) {}

    @Test
    @Timeout(value = 240, unit = TimeUnit.MINUTES)
    void snapshotStreamingRollbackAndForcedProcessRecovery() throws Exception {
        assertEquals("YES", System.getenv("CDC_E2E_ALLOW_DDL"), "Use only isolated databases and explicitly authorize fixture DDL");
        var source = config("SOURCE", List.of("dameng", "kingbase", "mysql", "postgres"));
        var target = config("TARGET", List.of("starrocks", "mysql", "postgres"));
        String token = UUID.randomUUID().toString().replace("-", "").substring(0, 16);
        String sourceNamespace = identifier(required("SOURCE_NAMESPACE"));
        String targetNamespace = identifier(required("TARGET_NAMESPACE"));
        String sourceLeaf = source.type.equals("dameng") ? "DSP_E2E_" + token.toUpperCase(java.util.Locale.ROOT) : "dsp_e2e_" + token;
        String targetLeaf = "dsp_e2e_dst_" + token;
        String id = source.type.equals("dameng") ? "ID" : "id";
        String body = source.type.equals("dameng") ? "BODY" : "body";
        String amount = source.type.equals("dameng") ? "AMOUNT" : "amount";
        var src = new Endpoint(source, sourceNamespace, sourceLeaf, id, body, amount);
        var dst = new Endpoint(target, targetNamespace, targetLeaf, id, body, amount);
        Path yaml = work.resolve("pipeline.yaml");
        Path checkpoints = work.resolve("checkpoints");
        Path firstLog = work.resolve("first.log"), secondLog = work.resolve("recovered.log");
        int bulkRows=setting("CDC_E2E_BULK_ROWS",0,0,10000000);
        int burst=Math.min(bulkRows/10,100000);
        Process process = null;
        try (src; dst) {
            src.create();
            dst.create();
            // Use a unique task id for the Kingbase logical replication slot.
            var task = new SyncTaskConfig();
            task.id = token;
            task.name = "DataSyncPilot acceptance " + token;
            task.tables = List.of(("postgres".equals(source.type)?source.databaseName+".":"")+src.namespace+"."+src.leaf);
            task.targetDatabase = dst.namespace;
            task.customMappings = Map.of(task.tables.get(0), dst.namespace + "." + dst.leaf);
            task.lowerCaseTableName = false;
            task.tablePrimaryKeys = Map.of(task.tables.get(0), List.of(id));
            task.autoCreateTable = false;
            task.flushIntervalMs = 1000L;
            task.sinkBatchSize = bulkRows>0?1000:10;
            task.parallelism = 1;
            System.out.println("E2E fixture token=" + token + "; source=" + src.namespace + "." + src.leaf
                    + "; target=" + dst.namespace + "." + dst.leaf + "; diagnostics=" + work);
            if ("kingbase".equals(source.type)) System.out.println("Test-only replication slot: dbz_kb_" + token);

            try {
                writePrivate(yaml, PipelineYamlBuilder.buildYaml(source, target, task, false));
                src.insert(1, LARGE, "12.3400");
                src.insert(2, "will delete while offline", "1.0000");
                src.insert(3, null, null);
                long loadStart=System.nanoTime();
                src.bulkInsert(1000,bulkRows,0);
                System.out.println("Bulk source seed rows="+bulkRows+" seconds="+(System.nanoTime()-loadStart)/1e9);
                long snapshotStart=System.nanoTime();
                process = launch(yaml, checkpoints, firstLog);
                awaitParity(process, src, dst, "initial snapshot");
                System.out.println("Initial snapshot verified rows="+(bulkRows+3L)+" seconds="+(System.nanoTime()-snapshotStart)/1e9);
                src.bulkChurn(1000,burst);
                src.bulkInsert(1000L+bulkRows,burst,1);
                src.update(1, "committed update 中文", "5.4321");
                src.insert(4, LARGE + "new", "-0.0010");
                src.rollbackInsert(99);
                awaitParity(process, src, dst, "streaming CRUD and rollback");
                long committedObservedAt = System.currentTimeMillis();
                var checkpoint = awaitCheckpoint(process, checkpoints, committedObservedAt, null);
                stop(process); process = null;
                // A final checkpoint may have completed between observation and process death.
                checkpoint = FlinkRecovery.newestComplete(checkpoints).orElseThrow();
                assertTrue(checkpoint.completedAt() >= committedObservedAt);
                System.out.println("Killed first JVM after checkpoint #" + checkpoint.id());

                src.delete(2); // fresh snapshot alone must not hide an offline delete in a pre-existing target
                src.update(1, LARGE + "offline", "999.0001");
                src.insert(5, "offline insert", null);
                src.rollbackInsert(98);
                src.bulkInsert(1000L+bulkRows+burst,burst,2);
                if(burst>0)src.bulkChurn(1000L+burst,burst);
                assertFalse(src.digest().equals(dst.digest()), "Offline changes must not have reached stopped target");
                long restartAt = System.currentTimeMillis();
                process = launch(yaml, checkpoints, secondLog);
                awaitParity(process, src, dst, "restore including offline delete/update/insert");
                assertTrue(logContains(secondLog, "Resuming from retained checkpoint #" + checkpoint.id()),
                        "Restart did not select the retained checkpoint; inspect " + secondLog);
                src.update(5, "after restart", "7.0000");
                awaitParity(process, src, dst, "post-recovery streaming");
                var recovered = awaitCheckpoint(process, checkpoints, restartAt, checkpoint.directory().getParent());
                System.out.println("New job completed checkpoint #" + recovered.id());
                assertEquals(src.digest(),dst.digest(),"Final source/target parity failed");
            } finally {
                try { if (process != null) stop(process); }
                finally { Files.deleteIfExists(yaml); }
            }
        }
    }

    private static DataSourceConfig config(String prefix, List<String> allowed) {
        var ds = new DataSourceConfig();
        ds.type = required(prefix + "_TYPE");
        if (!allowed.contains(ds.type)) throw new IllegalArgumentException("Unsupported " + prefix + " dialect");
        if ("SOURCE".equals(prefix)&&List.of("dameng","kingbase").contains(ds.type)) ds.captureEngine = "debezium";
        ds.host = required(prefix + "_HOST");
        ds.port = Integer.parseInt(required(prefix + "_PORT"));
        ds.databaseName = required(prefix + "_DATABASE");
        ds.username = required(prefix + "_USER");
        ds.password = required(prefix + "_PASSWORD");
        ds.serverTimeZone=System.getenv().getOrDefault("CDC_E2E_"+prefix+"_TIME_ZONE","Asia/Shanghai");
        if ("starrocks".equals(ds.type)) ds.loadUrl = required(prefix + "_LOAD_URL");
        DiagnosticService.validateDataSourceConfig(ds);
        return ds;
    }

    private static String required(String suffix) {
        String name = "CDC_E2E_" + suffix;
        String value = System.getenv(name);
        if (value == null || value.isBlank()) throw new IllegalStateException("Missing " + name);
        return value;
    }

    private static String identifier(String name) {
        if (!name.matches("[A-Za-z_][A-Za-z0-9_]{0,63}")) throw new IllegalArgumentException("Use a simple dedicated namespace");
        return name;
    }

    private static void writePrivate(Path file, String content) throws Exception {
        if (Files.getFileStore(file.getParent()).supportsFileAttributeView("posix")) {
            Files.createFile(file, PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")));
        } else {
            Files.createFile(file);
        }
        Files.writeString(file, content);
    }

    private static Process launch(Path yaml, Path checkpoints, Path log) throws Exception {
        Path root = Path.of("").toAbsolutePath();
        Path libs = root.resolve("target/runtime-libs");
        Path jar = root.resolve("target/flink-cdc-pipeline-connector-dameng-3.7.0-SNAPSHOT.jar");
        Path runtime = libs.resolve("flink-cdc-runtime-3.7.0-2.2.jar");
        assertTrue(Files.isRegularFile(jar) && Files.isRegularFile(runtime), "Run the packaged verify lifecycle");
        String javaExecutable = Path.of(System.getProperty("java.home"), "bin",
                System.getProperty("os.name").toLowerCase(java.util.Locale.ROOT).contains("win") ? "java.exe" : "java").toString();
        String cp = String.join(File.pathSeparator, jar.toString(), runtime.toString(), libs.resolve("*").toString());
        writePrivate(log, "");
        var builder = new ProcessBuilder(javaExecutable, "-Xmx2g", "-Dfile.encoding=UTF-8", "-cp", cp, "com.dm8.cdc.app.DamengToStarRocksApp",
                "--yaml", yaml.toString(), "--checkpoint-dir", checkpoints.toString());
        builder.directory(root.toFile()).redirectErrorStream(true).redirectOutput(log.toFile());
        // Do not pass the test credential environment to capture children; the private YAML contains the required credentials.
        builder.environment().keySet().removeIf(key -> key.startsWith("CDC_E2E_"));
        return builder.start();
    }

    private static void stop(Process process) throws Exception {
        var children = process.descendants().toList();
        process.destroyForcibly();
        for (var child : children) if (child.isAlive()) child.destroyForcibly();
        assertTrue(process.waitFor(30, TimeUnit.SECONDS), "Flink JVM did not stop");
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        for (var child : children) {
            while (child.isAlive() && System.nanoTime() < deadline) Thread.sleep(100);
            assertFalse(child.isAlive(), "Capture child did not stop: " + child.pid());
        }
    }

    private static void requireAlive(Process process, String phase) {
        assertTrue(process.isAlive(), "Flink exited during " + phase + "; inspect the private process log");
    }

    private static void awaitParity(Process process, Endpoint src, Endpoint dst, String phase) throws Exception {
        Digest expected=src.digest();
        long deadline=System.nanoTime()+PHASE_TIMEOUT.toNanos();
        long observed=-1;
        while (System.nanoTime() < deadline) {
            requireAlive(process, phase);
            observed=dst.count();
            if(observed==expected.count()&&expected.equals(dst.digest()))return;
            Thread.sleep(2000);
        }
        // Do not dump row images (including large CLOB values) into the test report.
        fail(phase+": expected rows="+expected.count()+", observed rows="+observed+"; digest may differ");
    }

    private static FlinkRecovery.RetainedCheckpoint awaitCheckpoint(Process process, Path root, long after,
            Path previousJob) throws Exception {
        long deadline = System.nanoTime() + PHASE_TIMEOUT.toNanos();
        while (System.nanoTime() < deadline) {
            requireAlive(process, "checkpoint");
            var newest = FlinkRecovery.newestComplete(root);
            if (newest.isPresent()) {
                var checkpoint = newest.get();
                if (checkpoint.completedAt() >= after
                        && !checkpoint.directory().getParent().equals(previousJob)) return checkpoint;
            }
            Thread.sleep(1000);
        }
        throw new AssertionError("No fresh completed checkpoint; inspect " + root);
    }

    private static boolean logContains(Path file, String value) throws Exception {
        try (var lines = Files.lines(file)) {
            return lines.anyMatch(line -> line.contains(value));
        }
    }

    static final class Endpoint implements AutoCloseable {
        final DataSourceConfig config;
        final JdbcDialect dialect;
        final String namespace, leaf, table, id, body, amount;
        boolean owned;

        Endpoint(DataSourceConfig config, String namespace, String leaf, String id, String body, String amount) {
            this.config = config;
            this.namespace = namespace;
            this.leaf = leaf;
            dialect = JdbcDialect.of(config.type.equals("starrocks") ? "mysql" : config.type);
            table = q(namespace) + "." + q(leaf);
            this.id = q(id); this.body = q(body); this.amount = q(amount);
        }

        String q(String name) { return dialect.quoteIdentifier(name); }

        Connection open() throws SQLException {
            return DriverManager.getConnection(DiagnosticService.buildJdbcUrl(config), config.username, config.password);
        }

        void create() throws SQLException {
            String text = switch (config.type) {
                case "dameng" -> "CLOB";
                case "mysql" -> "LONGTEXT";
                case "starrocks" -> "VARCHAR(1048576)";
                default -> "TEXT";
            };
            String columns = id + " BIGINT NOT NULL, " + body + " " + text + ", " + amount + " DECIMAL(18,4)";
            String sql = "CREATE TABLE " + table + " (" + columns;
            if ("starrocks".equals(config.type)) {
                sql += ") PRIMARY KEY (" + id + ") DISTRIBUTED BY HASH(" + id + ") BUCKETS 4 PROPERTIES (\"replication_num\"=\"1\")";
            } else {
                sql += ", PRIMARY KEY (" + id + "))";
                if ("mysql".equals(config.type)) sql += " ENGINE=InnoDB DEFAULT CHARSET=utf8mb4";
            }
            try (var conn = open(); var st = conn.createStatement()) {
                st.execute(sql);
                owned = true;
                if(List.of("postgres","kingbase").contains(config.type))st.execute("ALTER TABLE "+table+" REPLICA IDENTITY FULL");
            }
        }

        void insert(long key, String value, String number) throws SQLException {
            try (var conn = open()) {
                insert(conn, key, value, number);
            }
        }

        private void insert(Connection conn, long key, String value, String number) throws SQLException {
            try (var ps = conn.prepareStatement("INSERT INTO " + table + " (" + id + "," + body + "," + amount + ") VALUES (?,?,?)")) {
                ps.setLong(1, key); ps.setString(2, value); ps.setBigDecimal(3, number == null ? null : new BigDecimal(number));
                assertEquals(1, ps.executeUpdate());
            }
        }

        void update(long key, String value, String number) throws SQLException {
            try (var conn = open(); var ps = conn.prepareStatement("UPDATE " + table + " SET " + body + "=?," + amount + "=? WHERE " + id + "=?")) {
                ps.setString(1, value); ps.setBigDecimal(2, number == null ? null : new BigDecimal(number)); ps.setLong(3, key);
                assertEquals(1, ps.executeUpdate());
            }
        }

        void rollbackInsert(long key) throws SQLException {
            try (var conn = open()) {
                conn.setAutoCommit(false);
                try { insert(conn, key, "never committed", "1"); }
                finally { conn.rollback(); }
            }
        }

        void delete(long key) throws SQLException {
            try (var conn = open(); var ps = conn.prepareStatement("DELETE FROM " + table + " WHERE " + id + "=?")) {
                ps.setLong(1, key); assertEquals(1, ps.executeUpdate());
            }
        }

        void bulkInsert(long first,int count,int revision)throws SQLException{
            if(count==0)return;
            try(var c=open();var ps=c.prepareStatement("INSERT INTO "+table+" ("+id+","+body+","+amount+") VALUES (?,?,?)")){
                c.setAutoCommit(false);
                try{
                    for(int n=0;n<count;n++){
                        long key=first+n;ps.setLong(1,key);ps.setString(2,"bulk-"+key+"-"+revision+"-"+"中文abc".repeat(20));
                        ps.setBigDecimal(3,BigDecimal.valueOf(key,4));ps.addBatch();
                        if((n+1)%1000==0){ps.executeBatch();c.commit();}
                    }
                    if(count%1000!=0){ps.executeBatch();c.commit();}
                }catch(SQLException e){c.rollback();throw e;}
            }
        }

        void bulkChurn(long first,int count)throws SQLException{
            if(count==0)return;
            try(var c=open();var upd=c.prepareStatement("UPDATE "+table+" SET "+body+"=? WHERE "+id+"=?");
                var del=c.prepareStatement("DELETE FROM "+table+" WHERE "+id+"=?")){
                c.setAutoCommit(false);
                try{
                    for(int n=0;n<count;n++){
                        long key=first+n;
                        if(n%2==0){upd.setString(1,"bulk updated "+key);upd.setLong(2,key);upd.addBatch();}
                        else{del.setLong(1,key);del.addBatch();}
                        if((n+1)%1000==0){upd.executeBatch();del.executeBatch();c.commit();}
                    }
                    if(count%1000!=0){upd.executeBatch();del.executeBatch();c.commit();}
                }catch(SQLException e){c.rollback();throw e;}
            }
        }

        long count()throws SQLException{
            try(var c=open();var st=c.createStatement()){
                st.setQueryTimeout(120);
                try(var rs=st.executeQuery("SELECT COUNT(*) FROM "+table)){assertTrue(rs.next());return rs.getLong(1);}
            }
        }

        Digest digest()throws Exception{
            var digest=java.security.MessageDigest.getInstance("SHA-256");
            long total=0,last=Long.MIN_VALUE;
            try(var c=open();var st=c.createStatement()){
                st.setQueryTimeout(120);
                long min,max,expected;
                try(var rs=st.executeQuery("SELECT COUNT(*),MIN("+id+"),MAX("+id+") FROM "+table)){
                    assertTrue(rs.next());expected=rs.getLong(1);min=rs.getLong(2);max=rs.getLong(3);
                }
                if(expected==0)return new Digest(0,java.util.HexFormat.of().formatHex(digest.digest()));
                if(min<0||max>12000000L)throw new AssertionError("Fixture key outside bounded range");
                // Fixed ranges bound each result set, even on drivers with client-side buffering.
                try(var ps=c.prepareStatement("SELECT "+id+","+body+","+amount+" FROM "+table+" WHERE "+id+">=? AND "+id+"<? ORDER BY "+id)){
                    ps.setQueryTimeout(120);
                    for(long start=min;start<=max;start+=2048){
                        ps.setLong(1,start);ps.setLong(2,start+2048);
                        try(var rs=ps.executeQuery()){
                            while(rs.next()){
                                long key=rs.getLong(1);assertTrue(key>last,"Duplicate or unordered fixture key");last=key;
                                hashField(digest,Long.toString(key));hashField(digest,rs.getString(2));
                                var value=rs.getBigDecimal(3);hashField(digest,value==null?null:value.stripTrailingZeros().toPlainString());
                                total++;
                            }
                        }
                    }
                }
                // Target may still be changing while sampled. A different count cannot falsely pass parity.
                if(total!=expected)return new Digest(-1,"unstable");
            }
            return new Digest(total,java.util.HexFormat.of().formatHex(digest.digest()));
        }
        private static void hashField(java.security.MessageDigest digest,String value){
            if(value==null){digest.update((byte)0);return;}
            digest.update((byte)1);byte[] bytes=value.getBytes(java.nio.charset.StandardCharsets.UTF_8);
            digest.update(java.nio.ByteBuffer.allocate(4).putInt(bytes.length).array());digest.update(bytes);
        }

        @Override public void close() throws SQLException {
            if (!owned) return;
            try (var conn = open(); var st = conn.createStatement()) {
                st.execute("DROP TABLE " + table);
            }
        }
    }
}
