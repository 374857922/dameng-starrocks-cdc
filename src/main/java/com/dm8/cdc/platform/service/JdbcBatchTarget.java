package com.dm8.cdc.platform.service;

import com.dm8.cdc.platform.model.PlatformModels.DataSourceConfig;
import com.dm8.cdc.sink.jdbc.JdbcDialect;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.types.DataTypes;
import java.sql.*;
import java.util.*;

/** Conservative cross-database adapter: prebuilt targets only; no schema mutation. */
final class JdbcBatchTarget {
    record Layout(String sql, boolean star, boolean perRow) {}
    private record Meta(int type, int precision, int scale, int nullable, boolean signed, boolean generated) {}
    private JdbcBatchTarget() {}

    static Layout prepare(Connection conn, DataSourceConfig target, String namespace, String table,
                          Connection source, String sourceTable, List<String> names, List<String> keys,
                          Map<String,String> mapping) throws SQLException {
        String type=target.type.toLowerCase(Locale.ROOT);
        boolean star="starrocks".equals(type);
        var dialect=JdbcDialect.of(star?"mysql":type);
        var id=TableId.tableId(namespace,table);
        var targetKeys=keys.stream().map(mapping::get).toList();
        if(!JdbcTargetWrites.primaryKeys(conn,type,id).equals(targetKeys))
            throw new IllegalArgumentException("目标主键及顺序不匹配");
        if(star){
            try(Statement s=conn.createStatement()){
                s.setQueryTimeout(30);s.execute("SET enable_insert_strict=true");
            }
        }else verifyBaseTable(conn,type,namespace,table,targetKeys);
        var sm=metadata(source,sourceTable);
        var tm=metadata(conn,dialect.qualifyTable(id));
        if(tm.size()!=names.size()||!tm.keySet().equals(new HashSet<>(mapping.values())))
            throw new IllegalArgumentException("跨库写入必须映射全部预建目标列");
        var builder=Schema.newBuilder();
        for(String name:names){
            String to=mapping.get(name);
            Meta a=sm.get(name),b=tm.get(to);
            if(a==null||b==null||b.generated()||!compatible(a,b,keys.contains(name)))
                throw new IllegalArgumentException("跨库目标字段类型、精度或主键语义不兼容："+name);
            // The dialect uses names and keys for DML; these types are not used for DDL.
            builder.physicalColumn(to,keys.contains(name)?DataTypes.STRING().notNull():DataTypes.STRING());
        }
        var schema=builder.primaryKey(targetKeys).build();
        String sql=star?"INSERT INTO "+dialect.qualifyTable(id)+" ("+String.join(",",schema.getColumnNames().stream().map(dialect::quoteIdentifier).toList())+") VALUES ("+String.join(",",Collections.nCopies(names.size(),"?"))+")":JdbcTargetWrites.upsert(dialect,id,schema);
        return new Layout(sql,star,"dameng".equals(type)||star);
    }
    /** Only create PostgreSQL tables for types whose source semantics can be preserved. */
    static String postgresCreateSql(String namespace,String table,Map<String,JdbcBatchSyncService.Column> columns,
                                    List<String> keys,Map<String,String> mapping){
        var dialect=JdbcDialect.of("postgres");
        List<String> definitions=new ArrayList<>();
        for(var entry:columns.entrySet()){
            String name=entry.getKey();
            var col=entry.getValue();
            String type=col.type(), definition=col.definition().toLowerCase(Locale.ROOT);
            if(definition.contains("unsigned")||!Set.of("","auto_increment","DEFAULT_GENERATED").contains(col.extra()))
                throw new IllegalArgumentException("不支持该字段属性的跨库自动建表");
            String sql=switch(type){
                case "tinyint","smallint" -> "SMALLINT";
                case "mediumint","int" -> "INTEGER";
                case "bigint" -> "BIGINT";
                case "varchar" -> "VARCHAR("+length(definition,"varchar")+")";
                case "decimal" -> {
                    var m=java.util.regex.Pattern.compile("decimal\\(([0-9]+),([0-9]+)\\)").matcher(definition);
                    if(!m.matches())throw new IllegalArgumentException("非法 DECIMAL 定义");
                    int precision=Integer.parseInt(m.group(1)),scale=Integer.parseInt(m.group(2));
                    if(precision<1||precision>65||scale<0||scale>precision)throw new IllegalArgumentException("不支持的 DECIMAL 精度");
                    yield "NUMERIC("+precision+","+scale+")";
                }
                case "date" -> "DATE";
                case "datetime" -> {
                    int scale=definition.equals("datetime")?0:length(definition,"datetime");
                    if(scale<0||scale>6)throw new IllegalArgumentException("不支持的时间精度");
                    yield "TIMESTAMP("+scale+") WITHOUT TIME ZONE";
                }
                default -> throw new IllegalArgumentException("跨库自动建表暂不支持 "+type);
            };
            if(keys.contains(name)&&!Set.of("tinyint","smallint","mediumint","int","bigint").contains(type))
                throw new IllegalArgumentException("跨库自动建表主键必须为有符号整数");
            definitions.add(dialect.quoteIdentifier(mapping.get(name))+" "+sql+("NO".equals(col.nullable())?" NOT NULL":""));
        }
        definitions.add("PRIMARY KEY ("+String.join(",",keys.stream().map(mapping::get).map(dialect::quoteIdentifier).toList())+")");
        return "CREATE TABLE "+dialect.qualifyTable(TableId.tableId(namespace,table))+" ("+String.join(",",definitions)+")";
    }
    private static int length(String definition,String type){
        var m=java.util.regex.Pattern.compile(type+"\\(([0-9]+)\\)").matcher(definition);
        if(!m.matches())throw new IllegalArgumentException("非法字段长度");
        int n=Integer.parseInt(m.group(1));
        if(n<0||n>65535)throw new IllegalArgumentException("字段长度超限");
        return n;
    }
    static void createPostgresIfMissing(Connection conn,String namespace,String table,
                                        Map<String,JdbcBatchSyncService.Column> columns,List<String> keys,Map<String,String> mapping)throws SQLException{
        boolean exists=false;
        try(ResultSet r=conn.getMetaData().getTables(conn.getCatalog(),namespace,table,null)){
            while(r.next())if(namespace.equals(r.getString("TABLE_SCHEM"))&&table.equals(r.getString("TABLE_NAME")))exists=true;
        }
        if(exists)return;
        try(Statement s=conn.createStatement()){
            s.setQueryTimeout(60);s.execute(postgresCreateSql(namespace,table,columns,keys,mapping));
        }
    }
    private static Map<String,Meta> metadata(Connection conn,String table)throws SQLException{
        Map<String,Meta> out=new LinkedHashMap<>();
        try(Statement s=conn.createStatement()){
            s.setQueryTimeout(30);
            try(ResultSet r=s.executeQuery("SELECT * FROM "+table+" WHERE 1=0")){
                var m=r.getMetaData();
                for(int i=1;i<=m.getColumnCount();i++){
                    out.put(m.getColumnName(i),new Meta(m.getColumnType(i),m.getPrecision(i),m.getScale(i),m.isNullable(i),m.isSigned(i),m.isAutoIncrement(i)));
                }
            }
        }
        return out;
    }
    private static void verifyBaseTable(Connection c,String type,String schema,String table,List<String> keys)throws SQLException{
        var meta=c.getMetaData();
        String catalog="dameng".equals(type)?null:c.getCatalog();
        boolean found=false;
        try(ResultSet r=meta.getTables(catalog,schema,table,new String[]{"TABLE"})){
            while(r.next())if(schema.equals(r.getString("TABLE_SCHEM"))&&table.equals(r.getString("TABLE_NAME")))found=true;
        }
        if(!found)throw new IllegalArgumentException("跨库目标必须是预建基表");
        Map<String,TreeMap<Short,String>> indexes=new HashMap<>();
        try(ResultSet r=meta.getIndexInfo(catalog,schema,table,true,false)){
            while(r.next()){
                String index=r.getString("INDEX_NAME"), col=r.getString("COLUMN_NAME");
                if(index==null)continue;
                if(col==null)throw new IllegalArgumentException("不支持表达式唯一索引");
                indexes.computeIfAbsent(index,k->new TreeMap<>()).put(r.getShort("ORDINAL_POSITION"),col);
            }
        }
        for(var ix:indexes.values())if(!new ArrayList<>(ix.values()).equals(keys))
            throw new IllegalArgumentException("目标存在不同于主键的唯一约束");
    }
    private static boolean compatible(Meta a,Meta b,boolean key){
        if(a.nullable()!=ResultSetMetaData.columnNoNulls&&b.nullable()==ResultSetMetaData.columnNoNulls)return false;
        int at=a.type(),bt=b.type();
        int ar=integerRank(at),br=integerRank(bt);
        if(ar>0)return a.signed()&&b.signed()&&br>=ar;
        if(key)return false; // cross-db string collations are not assumed equivalent
        if(at==Types.DECIMAL||at==Types.NUMERIC)
            return (bt==Types.DECIMAL||bt==Types.NUMERIC)&&b.scale()>=a.scale()
                    &&b.precision()-b.scale()>=a.precision()-a.scale();
        if(at==Types.VARCHAR||at==Types.CHAR)
            return (bt==Types.VARCHAR||bt==Types.NVARCHAR)&&b.precision()>=a.precision();
        if(at==Types.DATE)return bt==Types.DATE;
        if(at==Types.TIMESTAMP)return bt==Types.TIMESTAMP&&b.scale()>=a.scale();
        return false;
    }
    private static int integerRank(int type){
        return switch(type){case Types.TINYINT->1;case Types.SMALLINT->2;case Types.INTEGER->3;case Types.BIGINT->4;default->0;};
    }
    static void bind(PreparedStatement out,int index,Object value,String sourceType,boolean cross)throws SQLException{
        if(cross&&value instanceof String s){
            if("datetime".equals(sourceType)) {out.setObject(index,java.time.LocalDateTime.parse(s.replace(' ','T')));return;}
            if("date".equals(sourceType)){out.setObject(index,java.time.LocalDate.parse(s));return;}
        }
        out.setObject(index,value);
    }
}
