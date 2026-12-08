package com.dm8.cdc.platform.service;

import com.dm8.cdc.platform.model.PlatformModels.DataSourceConfig;
import com.dm8.cdc.platform.store.PlatformStore;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.file.*;
import java.nio.channels.FileChannel;
import java.sql.*;
import java.time.*;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.*;

/**
 * Experimental MySQL polling, without replication permissions.
 * A run freezes a source read view, commits bounded target pages, and advances
 * the durable watermark only after the entire run succeeds. Partial runs replay.
 */
public final class JdbcBatchSyncService implements AutoCloseable {
    public record Input(String name, String sourceId, String targetId, String sourceTable,
                        String targetTable, String mode, String timeColumn, int intervalMinutes,
                        int batchSize, int lookbackMinutes) {}
    public record Job(String id, Input config, String fingerprint, boolean enabled, boolean requested,
                      long nextAt, String status, String watermark, long lastRows,
                      long lastStarted, long lastFinished, String error) {}
    public record Ledger(List<Job> jobs) {}
    record Column(String type, String definition, String nullable, String extra, String collation) {}
    record Result(String watermark, long rows) {}
    private static final org.slf4j.Logger LOG = org.slf4j.LoggerFactory.getLogger(JdbcBatchSyncService.class);
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final DateTimeFormatter TIME = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSSSSS", Locale.ROOT);
    private static final Set<String> NUMERIC_KEYS = Set.of("tinyint","smallint","mediumint","int","bigint");
    private static final Set<String> TYPES = Set.of("tinyint","smallint","mediumint","int","bigint","decimal","float","double",
            "char","varchar","binary","varbinary","tinytext","text","tinyblob","blob","date","datetime","timestamp","time","year","bit");
    private final PlatformStore store;
    private final TaskRunnerService runner;
    private final Path file;
    private final Map<String, Job> jobs = new LinkedHashMap<>();
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "jdbc-batch-sync"); t.setDaemon(true); return t;
    });
    private boolean closed;
    private boolean started;

    public JdbcBatchSyncService(Path data, PlatformStore store, TaskRunnerService runner) throws IOException {
        this.store = store; this.runner = runner; this.file = data.resolve("jdbc-batch-sync.json");
        if (Files.exists(file)) {
            Ledger ledger = JSON.readValue(file.toFile(), Ledger.class);
            if (ledger.jobs() == null || ledger.jobs().size() > 64) throw new IOException("Invalid JDBC batch ledger");
            for (Job j : ledger.jobs()) {
                validate(j.config());
                if (j.id() == null || jobs.containsKey(j.id())) throw new IOException("Invalid JDBC batch job ID");
                if ("RUNNING".equals(j.status())) {
                    j = new Job(j.id(),j.config(),j.fingerprint(),false,false,j.nextAt(),"INTERRUPTED",j.watermark(),
                            j.lastRows(),j.lastStarted(),System.currentTimeMillis(),"上次执行中断，请核对目标后恢复；水位未推进");
                }
                jobs.put(j.id(),j);
            }
            persist(jobs);
        }
    }
    public synchronized void start() {
        if (closed || started) return;
        started = true;
        scheduler.scheduleWithFixedDelay(this::tickSafe,0,5,TimeUnit.SECONDS);
    }
    public synchronized List<Job> list() { return List.copyOf(jobs.values()); }
    public synchronized Job add(Input c) {
        validate(c);
        if (closed || jobs.size() >= 64) throw new IllegalStateException("任务数量已达上限或服务已关闭");
        DataSourceConfig s = endpoint(c.sourceId()), t = endpoint(c.targetId());
        if (TaskRunnerService.sameEndpoint(s,t)) throw new IllegalArgumentException("首版不允许同一数据库实例作为源和目标");
        for (Job j : jobs.values()) {
            DataSourceConfig other = store.findDataSource(j.config().targetId());
            if (TaskRunnerService.sameEndpoint(other,t) && j.config().targetTable().equalsIgnoreCase(c.targetTable()))
                throw new IllegalArgumentException("已有任务使用相同目标表");
        }
        Job j = new Job(UUID.randomUUID().toString(),c,fingerprint(s,t),false,false,0,"IDLE",null,0,0,0,null);
        save(j); return j;
    }
    public synchronized Job action(String id, String action) {
        Job j = jobs.get(id);
        if (closed || j == null) throw new IllegalArgumentException("任务不存在或服务已关闭");
        if ("RUNNING".equals(j.status())) throw new IllegalStateException("任务执行中，请等待本轮结束");
        long now = System.currentTimeMillis();
        switch (action) {
            case "resume" -> {
                if (j.config().intervalMinutes() == 0) throw new IllegalArgumentException("手动任务没有定时周期");
                j = new Job(id,j.config(),j.fingerprint(),true,false,now,"IDLE",j.watermark(),j.lastRows(),j.lastStarted(),j.lastFinished(),null);
            }
            case "pause" -> j = new Job(id,j.config(),j.fingerprint(),false,false,j.nextAt(),"IDLE",j.watermark(),j.lastRows(),j.lastStarted(),j.lastFinished(),null);
            case "run" -> j = new Job(id,j.config(),j.fingerprint(),j.enabled(),true,now,"QUEUED",j.watermark(),j.lastRows(),j.lastStarted(),j.lastFinished(),null);
            case "delete" -> {
                Map<String,Job> next = new LinkedHashMap<>(jobs); next.remove(id); replace(next); return j;
            }
            default -> throw new IllegalArgumentException("未知任务操作");
        }
        save(j); return j;
    }
    private void tickSafe() {
        try { tick(); } catch (Exception e) { LOG.error("JDBC batch scheduler error: {}",e.getClass().getSimpleName()); }
    }
    private void tick() {
        Job j;
        synchronized (this) {
            if (closed) return;
            long now = System.currentTimeMillis();
            j = jobs.values().stream().filter(x -> !"RUNNING".equals(x.status())
                    && (x.requested() || x.enabled()) && x.nextAt() <= now)
                    .min(Comparator.comparingLong(Job::nextAt)).orElse(null);
            if (j == null) return;
            j = new Job(j.id(),j.config(),j.fingerprint(),j.enabled(),false,j.nextAt(),"RUNNING",
                    j.watermark(),0,now,0,null);
            save(j);
        }
        Result result = null;
        String error = null;
        try {
            Input c = j.config();
            DataSourceConfig s, t;
            TaskRunnerService.RepairLease lease;
            synchronized (runner) {
                s = endpoint(c.sourceId()); t = endpoint(c.targetId());
                if (!fingerprint(s,t).equals(j.fingerprint()))
                    throw new IllegalStateException("数据源连接配置已变化");
                lease = runner.reserveRepair(s,t);
            }
            try (lease) {
                result = execute(c,s,t,j.watermark());
            }
        } catch (Exception e) {
            // JDBC exception messages can include credentials, SQL values or server details.
            error = e instanceof SQLException sql ? "数据库执行失败，SQLSTATE=" + sql.getSQLState()
                    : "执行失败：" + e.getClass().getSimpleName();
            LOG.warn("JDBC batch {} failed: {}",j.id(),error);
        }
        synchronized (this) {
            long now = System.currentTimeMillis();
            // Fail closed: any ambiguous commit or partial run requires operator review.
            Job end = new Job(j.id(),j.config(),j.fingerprint(),error == null && j.enabled(),false,
                    now + TimeUnit.MINUTES.toMillis(j.config().intervalMinutes()),error == null ? "SUCCESS" : "FAILED",
                    result == null ? j.watermark() : result.watermark(),result == null ? 0 : result.rows(),
                    j.lastStarted(),now,error);
            try { save(end); }
            catch (RuntimeException e) {
                // Keep RUNNING in memory and on disk; never dispatch again after a ledger failure.
                LOG.error("JDBC batch {} cannot persist final result; restart and reconcile", j.id());
            }
        }
    }
    private DataSourceConfig endpoint(String id) {
        DataSourceConfig ds = store.findDataSource(id);
        if (ds == null || !"mysql".equalsIgnoreCase(ds.type)) throw new IllegalArgumentException("首版仅支持 MySQL 数据源");
        identifier(ds.databaseName);
        return ds;
    }
    private static String fingerprint(DataSourceConfig a, DataSourceConfig b) {
        try {
            var digest = java.security.MessageDigest.getInstance("SHA-256");
            for (DataSourceConfig d : List.of(a,b)) {
                var identity = Arrays.asList(d.id,d.type,d.host,d.port,d.databaseName,d.username,d.serverTimeZone,
                        d.jdbcParameters == null ? Map.of() : new TreeMap<>(d.jdbcParameters));
                digest.update(JSON.writeValueAsBytes(identity));
            }
            return HexFormat.of().formatHex(digest.digest());
        } catch (Exception e) { throw new IllegalStateException("Cannot fingerprint endpoints",e); }
    }
    static void validate(Input c) {
        if (c == null || c.name() == null || c.name().isBlank() || c.name().length() > 128
                || c.sourceId() == null || c.targetId() == null || c.sourceId().equals(c.targetId())
                || c.intervalMinutes() < 0 || c.intervalMinutes() > 1440
                || c.batchSize() < 1 || c.batchSize() > 1000 || c.lookbackMinutes() < 0 || c.lookbackMinutes() > 1440
                || c.mode() == null || !Set.of("FULL","ID","TIME").contains(c.mode()))
            throw new IllegalArgumentException("无效 JDBC 同步配置");
        identifier(c.sourceTable()); identifier(c.targetTable());
        if ("TIME".equals(c.mode())) {
            identifier(c.timeColumn());
            if (c.lookbackMinutes() < 1) throw new IllegalArgumentException("时间增量需要回看窗口");
        }
    }
    static String identifier(String s) {
        if (s == null || !s.matches("[A-Za-z_][A-Za-z0-9_]{0,63}"))
            throw new IllegalArgumentException("首版仅支持简单 ASCII SQL 标识符");
        return "`" + s + "`";
    }
    static String table(String db,String name) { return identifier(db) + "." + identifier(name); }
    private static Map<String,Column> columns(Connection c,String db,String name) throws SQLException {
        try (PreparedStatement p=c.prepareStatement("SELECT ENGINE,TABLE_TYPE FROM information_schema.TABLES WHERE BINARY TABLE_SCHEMA=BINARY ? AND BINARY TABLE_NAME=BINARY ?")) {
            p.setQueryTimeout(60);p.setString(1,db);p.setString(2,name);
            try(ResultSet r=p.executeQuery()){
                if(!r.next()||!"InnoDB".equalsIgnoreCase(r.getString(1))||!"BASE TABLE".equals(r.getString(2)))
                    throw new IllegalArgumentException("只支持预建 InnoDB 基表");
            }
        }
        Map<String,Column> result = new LinkedHashMap<>();
        try(PreparedStatement p=c.prepareStatement("SELECT COLUMN_NAME,DATA_TYPE,COLUMN_TYPE,IS_NULLABLE,EXTRA,COLLATION_NAME FROM information_schema.COLUMNS WHERE BINARY TABLE_SCHEMA=BINARY ? AND BINARY TABLE_NAME=BINARY ? ORDER BY ORDINAL_POSITION")){
            p.setQueryTimeout(60);p.setString(1,db);p.setString(2,name);
            try(ResultSet r=p.executeQuery()){
                while(r.next()){
                    String n=r.getString(1), type=r.getString(2), extra=r.getString(5);
                    identifier(n);
                    if(!TYPES.contains(type)||(extra.toUpperCase(Locale.ROOT).contains("VIRTUAL GENERATED")||extra.toUpperCase(Locale.ROOT).contains("STORED GENERATED")))
                        throw new IllegalArgumentException("存在未支持字段类型或生成列");
                    result.put(n,new Column(type,r.getString(3),r.getString(4),extra,r.getString(6)));
                }
            }
        }
        if(result.isEmpty()||result.size()>128)throw new IllegalArgumentException("表字段数量不受支持");
        return result;
    }
    private static List<String> keys(Connection c,String db,String name,boolean target) throws SQLException {
        List<String> pk=new ArrayList<>();
        try(PreparedStatement p=c.prepareStatement("SELECT INDEX_NAME,COLUMN_NAME FROM information_schema.STATISTICS WHERE BINARY TABLE_SCHEMA=BINARY ? AND BINARY TABLE_NAME=BINARY ? AND NON_UNIQUE=0 ORDER BY INDEX_NAME,SEQ_IN_INDEX")){
            p.setQueryTimeout(60);p.setString(1,db);p.setString(2,name);
            try(ResultSet r=p.executeQuery()){
                while(r.next()){
                    if("PRIMARY".equals(r.getString(1)))pk.add(r.getString(2));
                    else if(target)throw new IllegalArgumentException("目标表存在额外唯一索引，拒绝不安全 UPSERT");
                }
            }
        }
        if(pk.isEmpty()||pk.size()>4)throw new IllegalArgumentException("要求 1–4 列物理主键");
        return List.copyOf(pk);
    }
    static String upsert(String table,List<String> columns,String key) {
        return upsert(table,columns,List.of(key));
    }
    static String upsert(String table,List<String> columns,List<String> keys) {
        List<String> names=columns.stream().map(JdbcBatchSyncService::identifier).toList();
        var updates=columns.stream().filter(n->!keys.contains(n)).map(n->identifier(n)+"=VALUES("+identifier(n)+")").toList();
        if(updates.isEmpty())updates=List.of(identifier(keys.get(0))+"="+identifier(keys.get(0)));
        return "INSERT INTO "+table+" ("+String.join(",",names)+") VALUES ("+
                String.join(",",Collections.nCopies(names.size(),"?"))+") ON DUPLICATE KEY UPDATE "+String.join(",",updates);
    }
    // Only suppress MySQL's VALUES() deprecation warning, not conversion/truncation warnings.
    static void checkWarnings(SQLWarning warning) throws SQLException {
        for (SQLWarning w=warning;w!=null;w=w.getNextWarning()) {
            String msg=w.getMessage();
            if(w.getErrorCode()!=1287 || msg==null || !msg.toLowerCase(Locale.ROOT).contains("values function"))
                throw new SQLException("Target write warning",w.getSQLState(),w.getErrorCode());
        }
    }
    static String after(List<String> columns, List<Object> values, List<Object> params) {
        if(columns.isEmpty()||columns.size()!=values.size())throw new IllegalArgumentException("Invalid cursor");
        List<String> terms=new ArrayList<>();
        for(int i=0;i<columns.size();i++){
            List<String> term=new ArrayList<>();
            for(int j=0;j<i;j++){term.add(identifier(columns.get(j))+" = ?");params.add(values.get(j));}
            term.add(identifier(columns.get(i))+" > ?");params.add(values.get(i));
            terms.add("("+String.join(" AND ",term)+")");
        }
        return "("+String.join(" OR ",terms)+")";
    }
    private static long valueBytes(Object v) {
        if(v==null)return 8;
        if(v instanceof byte[] bytes)return bytes.length+32L;
        if(v instanceof String s)return s.length()*4L+32;
        return 64;
    }
    private static Connection connect(DataSourceConfig ds) throws SQLException {
        return DriverManager.getConnection(DiagnosticService.buildJdbcUrl(ds),ds.username,ds.password);
    }
    private static void utc(Connection c,boolean target) throws SQLException {
        try(Statement s=c.createStatement()){
            s.setQueryTimeout(60);s.execute("SET time_zone = '+00:00'");
            if(target)try(ResultSet r=s.executeQuery("SELECT @@SESSION.sql_mode")){
                if(!r.next()||Arrays.stream(r.getString(1).split(",")).noneMatch(m->m.equals("STRICT_ALL_TABLES")||m.equals("STRICT_TRANS_TABLES")))
                    throw new IllegalArgumentException("目标连接必须开启严格 SQL 模式");
            }
        }
    }
    static Result execute(Input c,DataSourceConfig src,DataSourceConfig dst,String watermark) throws SQLException {
        validate(c);
        try(Connection read=connect(src);Connection write=connect(dst)){
            utc(read,false);utc(write,true);
            var cols=columns(read,src.databaseName,c.sourceTable());
            var target=columns(write,dst.databaseName,c.targetTable());
            if(!cols.equals(target))throw new IllegalArgumentException("首版要求目标表与源表字段定义一致");
            List<String> keys=keys(read,src.databaseName,c.sourceTable(),false);
            if(!keys.equals(keys(write,dst.databaseName,c.targetTable(),true)))
                throw new IllegalArgumentException("目标主键与源主键不一致");
            for(String k:keys){
                Column col=cols.get(k);
                if(!NUMERIC_KEYS.contains(col.type())&&!("varchar".equals(col.type())&&col.collation()!=null&&col.collation().endsWith("_bin")))
                    throw new IllegalArgumentException("主键必须为整数或二进制排序 VARCHAR");
            }
            String key=keys.get(0);
            if("ID".equals(c.mode())&&(keys.size()!=1||!NUMERIC_KEYS.contains(cols.get(key).type())||!cols.get(key).extra().contains("auto_increment")))
                throw new IllegalArgumentException("ID 增量要求单列整数自增主键");
            boolean time="TIME".equals(c.mode());
            if(time){
                Column t=cols.get(c.timeColumn());
                if(t==null||!Set.of("datetime","timestamp").contains(t.type())||!"NO".equals(t.nullable()))
                    throw new IllegalArgumentException("时间字段必须为非空 DATETIME/TIMESTAMP");
            }
            read.setReadOnly(true);read.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);read.setAutoCommit(false);
            write.setAutoCommit(false);
            String from=table(src.databaseName,c.sourceTable()), to=table(dst.databaseName,c.targetTable());
            String pk=identifier(key), tc=time?identifier(c.timeColumn()):null;
            List<String> names=new ArrayList<>(cols.keySet());
            String fields=String.join(",",names.stream().map(JdbcBatchSyncService::identifier).toList());
            boolean id="ID".equals(c.mode());
            List<String> order=new ArrayList<>(keys);
            if(time){order.remove(c.timeColumn());order.add(0,c.timeColumn());}
            List<Object> cursor=id&&watermark!=null?List.of(new BigDecimal(watermark)):null;
            BigDecimal upper=null;
            String lower=null, end=null;
            try(Statement p=read.createStatement()){
                p.setQueryTimeout(60);
                if(time){
                    try(ResultSet r=p.executeQuery("SELECT UTC_TIMESTAMP(6)")){
                        r.next();LocalDateTime clock=LocalDateTime.parse(r.getString(1).replace(' ','T'));
                        if("datetime".equals(cols.get(c.timeColumn()).type()))
                            clock=clock.atZone(ZoneOffset.UTC).withZoneSameInstant(ZoneId.of(src.serverTimeZone==null?"UTC":src.serverTimeZone)).toLocalDateTime();
                        clock=clock.minusSeconds(60);
                        end=clock.format(TIME);
                        if(watermark!=null){
                            LocalDateTime previous=LocalDateTime.parse(watermark.replace(' ','T'));
                            if(!clock.isAfter(previous))return new Result(watermark,0);
                            lower=previous.minusMinutes(c.lookbackMinutes()).format(TIME);
                        }
                    }
                }else if(id)try(ResultSet r=p.executeQuery("SELECT MAX("+pk+") FROM "+from)){
                    r.next();upper=r.getBigDecimal(1);
                    if(upper==null||cursor!=null&&upper.compareTo((BigDecimal)cursor.get(0))<=0)return new Result(watermark,0);
                }
            }
            long rows=0;
            String sqlWrite=upsert(to,names,keys);
            while(true){
                if(Thread.currentThread().isInterrupted())throw new SQLException("Interrupted","57014");
                List<Object> params=new ArrayList<>();
                StringBuilder query=new StringBuilder("SELECT "+fields+" FROM "+from+" WHERE 1=1");
                if(time){
                    query.append(tc).append(" < ?");params.add(end);
                    if(lower!=null){query.append(" AND ").append(tc).append(" >= ?");params.add(lower);}
                }else if(id){query.append(" AND ").append(pk).append(" <= ?");params.add(upper);}
                if(cursor!=null)query.append(" AND ").append(after(order,cursor,params));
                query.append(" ORDER BY ").append(String.join(",",order.stream().map(JdbcBatchSyncService::identifier).toList()));
                query.append(" LIMIT ?");params.add(c.batchSize());
                int count=0;
                try(PreparedStatement q=read.prepareStatement(query.toString(),ResultSet.TYPE_FORWARD_ONLY,ResultSet.CONCUR_READ_ONLY);
                    PreparedStatement out=write.prepareStatement(sqlWrite)){
                    q.setQueryTimeout(60);q.setFetchSize(Integer.MIN_VALUE);out.setQueryTimeout(60);
                    for(int i=0;i<params.size();i++)q.setObject(i+1,params.get(i));
                    long pendingBytes=0;
                    int pending=0;
                    try(ResultSet r=q.executeQuery()){
                        while(r.next()){
                            if(Thread.currentThread().isInterrupted())throw new SQLException("Interrupted","57014");
                            List<Object> values=new ArrayList<>();
                            long bytes=0;
                            for(int i=0;i<names.size();i++){
                                String type=cols.get(names.get(i)).type();
                                Object v=Set.of("date","datetime","timestamp","time").contains(type)?r.getString(i+1):r.getObject(i+1);
                                values.add(v);bytes+=valueBytes(v);
                                if(bytes>8L*1024*1024)throw new SQLException("Row exceeds batch memory limit","22000");
                            }
                            if(pending>0&&pendingBytes+bytes>8L*1024*1024){
                                flush(out,pending);pending=0;pendingBytes=0;
                            }
                            for(int i=0;i<values.size();i++)out.setObject(i+1,values.get(i));
                            out.addBatch();pending++;pendingBytes+=bytes;
                            cursor=new ArrayList<>();
                            for(String k:order){
                                String type=cols.get(k).type();
                                cursor.add(NUMERIC_KEYS.contains(type)?r.getBigDecimal(k):r.getString(k));
                            }
                            count++;
                        }
                    }
                    if(pending>0)flush(out,pending);
                    write.commit();
                }catch(SQLException|RuntimeException e){
                    try{write.rollback();}catch(SQLException failed){e.addSuppressed(failed);}throw e;
                }
                rows+=count;
                if(count<c.batchSize())break;
            }
            read.rollback();
            return new Result(time?end:("ID".equals(c.mode())?upper.toPlainString():null),rows);
        }
    }
    static void flush(PreparedStatement out,int expected)throws SQLException{
        int[] counts=out.executeBatch();
        if(counts.length!=expected||Arrays.stream(counts).anyMatch(n->n==Statement.EXECUTE_FAILED))
            throw new SQLException("Incomplete JDBC batch");
        checkWarnings(out.getWarnings());
        out.clearWarnings();out.clearBatch();
    }
    private void save(Job j) { Map<String,Job> next=new LinkedHashMap<>(jobs);next.put(j.id(),j);replace(next); }
    private void replace(Map<String,Job> next) {
        try { persist(next); }
        catch(IOException e){throw new IllegalStateException("无法持久化 JDBC 任务状态",e);}
        jobs.clear();jobs.putAll(next);
    }
    private void persist(Map<String,Job> next) throws IOException {
        Files.createDirectories(file.getParent());
        Path tmp=Files.createTempFile(file.getParent(),"jdbc-batch-",".tmp");
        try{
            JSON.writeValue(tmp.toFile(),new Ledger(List.copyOf(next.values())));
            try(FileChannel ch=FileChannel.open(tmp,StandardOpenOption.WRITE)){ch.force(true);}
            Files.move(tmp,file,StandardCopyOption.ATOMIC_MOVE,StandardCopyOption.REPLACE_EXISTING);
        }finally{Files.deleteIfExists(tmp);}
    }
    @Override public synchronized void close(){closed=true;scheduler.shutdownNow();}
}
