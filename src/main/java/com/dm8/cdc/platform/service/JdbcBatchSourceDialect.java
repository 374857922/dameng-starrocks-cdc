package com.dm8.cdc.platform.service;

import com.dm8.cdc.platform.model.PlatformModels.DataSourceConfig;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * 无日志（No-Binlog / No-ArchiveLog）JDBC 批同步源端方言抽象。
 *
 * <p>支持 MySQL、PostgreSQL、人大金仓（KingbaseES）与达梦 8（DM8）作为只读批同步源库，统一封装：
 * <ul>
 *   <li>标识符安全转义与 Schema/表名解析（支持 {@code table} 或 {@code schema.table}）；
 *   <li>只读快照事务隔离与安全 {@code fetchSize}（避免 PostgreSQL/DM8 拒绝 MySQL 流式 {@code Integer.MIN_VALUE}）；
 *   <li>源表字段元数据与主键顺序采集，并归一化为统一标准类型；
 *   <li>数据库 UTC 时钟查询与分页游标 SQL 构造。
 * </ul>
 */
public final class JdbcBatchSourceDialect {

    public static final Set<String> SUPPORTED_SOURCES =
            Set.of("mysql", "tidb", "postgres", "kingbase", "dameng", "sqlserver", "oracle");

    public record SourceTableRef(String schema, String table) {}

    private final String type;

    private JdbcBatchSourceDialect(String type) {
        this.type = type;
    }

    public static JdbcBatchSourceDialect of(String rawType) {
        if (rawType == null) {
            throw new IllegalArgumentException("数据源类型不能为空");
        }
        String normalized = rawType.trim().toLowerCase(Locale.ROOT);
        if (!SUPPORTED_SOURCES.contains(normalized)) {
            throw new IllegalArgumentException("无日志批同步暂不支持源端类型: " + rawType);
        }
        return new JdbcBatchSourceDialect(normalized);
    }

    public String type() {
        return type;
    }

    public boolean isMysql() {
        return "mysql".equals(type) || "tidb".equals(type);
    }

    public boolean isPostgresLike() {
        return "postgres".equals(type) || "kingbase".equals(type);
    }

    public boolean isDameng() {
        return "dameng".equals(type);
    }

    public boolean isSqlServer() {
        return "sqlserver".equals(type);
    }

    public boolean isOracle() {
        return "oracle".equals(type);
    }

    /** 校验并转义简单 ASCII SQL 标识符（MySQL 反引号，SQL Server 方括号，PG/Kingbase/DM8/Oracle 双引号）。 */
    public String quoteIdentifier(String ident) {
        if (ident == null || !ident.matches("[A-Za-z_][A-Za-z0-9_]{0,63}")) {
            throw new IllegalArgumentException("仅支持简单 ASCII SQL 标识符: " + ident);
        }
        if (isMysql()) {
            return "`" + ident + "`";
        }
        if (isSqlServer()) {
            return "[" + ident + "]";
        }
        return "\"" + ident + "\"";
    }

    /**
     * 解析源表配置：
     * <ul>
     *   <li>MySQL 仅允许单段表名，库名取自 {@code ds.databaseName}；
     *   <li>PostgreSQL / KingbaseES 支持 {@code schema.table} 或单段表名（默认 {@code public}）；
     *   <li>达梦 8 支持 {@code SCHEMA.TABLE} 或单段表名（默认取数据源用户名大写或 {@code ds.databaseName}）。
     * </ul>
     */
    public SourceTableRef resolveTable(DataSourceConfig ds, String rawTable) {
        if (rawTable == null || rawTable.isBlank()) {
            throw new IllegalArgumentException("源表名不能为空");
        }
        String trimmed = rawTable.trim();
        int dot = trimmed.indexOf('.');
        if (isMysql()) {
            if (dot >= 0) {
                throw new IllegalArgumentException("MySQL 源表请直接填写表名，无需包含库名前缀");
            }
            quoteIdentifier(ds.databaseName);
            quoteIdentifier(trimmed);
            return new SourceTableRef(ds.databaseName, trimmed);
        }
        String schema;
        String table;
        if (dot >= 0) {
            if (trimmed.indexOf('.', dot + 1) >= 0) {
                throw new IllegalArgumentException("源表名最多允许两段格式 schema.table");
            }
            schema = trimmed.substring(0, dot).trim();
            table = trimmed.substring(dot + 1).trim();
        } else {
            table = trimmed;
            if (isPostgresLike()) {
                schema = "public";
            } else if (isSqlServer()) {
                schema = "dbo";
            } else {
                String fallback = (ds.username != null && !ds.username.isBlank())
                        ? ds.username.trim().toUpperCase(Locale.ROOT)
                        : ds.databaseName;
                schema = fallback == null || fallback.isBlank() ? (isOracle() ? "SYSTEM" : "SYSDBA") : fallback.trim();
            }
        }
        quoteIdentifier(schema);
        quoteIdentifier(table);
        return new SourceTableRef(schema, table);
    }

    public String qualifyTable(SourceTableRef ref) {
        return quoteIdentifier(ref.schema()) + "." + quoteIdentifier(ref.table());
    }

    /** 初始化只读连接会话（时区等）。 */
    public void initReadSession(Connection conn) throws SQLException {
        if (isMysql()) {
            try (Statement s = conn.createStatement()) {
                s.setQueryTimeout(60);
                s.execute("SET time_zone = '+00:00'");
            }
        } else if (isPostgresLike()) {
            try (Statement s = conn.createStatement()) {
                s.setQueryTimeout(60);
                s.execute("SET TIME ZONE 'UTC'");
            }
        }
    }

    /** 进入只读一致快照事务。 */
    public void beginReadSnapshot(Connection conn) throws SQLException {
        conn.setReadOnly(true);
        if (isDameng() || isSqlServer() || isOracle()) {
            conn.setTransactionIsolation(Connection.TRANSACTION_READ_COMMITTED);
        } else {
            conn.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
        }
        conn.setAutoCommit(false);
    }

    /** 各驱动流式拉取的最优安全 fetchSize。 */
    public int fetchSize(int batchSize) {
        if (isMysql()) {
            return Integer.MIN_VALUE;
        }
        return Math.max(1, Math.min(batchSize, 1000));
    }

    /** 各源库分页子句（参数绑定一个 int batchSize）。 */
    public String limitClause() {
        if (isSqlServer()) {
            return " OFFSET 0 ROWS FETCH NEXT ? ROWS ONLY";
        }
        if (isOracle()) {
            return " FETCH FIRST ? ROWS ONLY";
        }
        return " LIMIT ?";
    }

    /** 查询源数据库当前 UTC 时间（返回 {@code yyyy-MM-dd HH:mm:ss.SSSSSS} 格式字符串）。 */
    public String utcClockSql() {
        if (isMysql()) {
            return "SELECT UTC_TIMESTAMP(6)";
        }
        if (isPostgresLike()) {
            return "SELECT TO_CHAR(CURRENT_TIMESTAMP AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS.US')";
        }
        if (isSqlServer()) {
            return "SELECT CONVERT(VARCHAR(26), SYSUTCDATETIME(), 121)";
        }
        return "SELECT TO_CHAR(SYS_EXTRACT_UTC(SYSTIMESTAMP), 'YYYY-MM-DD HH24:MI:SS.FF6') FROM DUAL";
    }

    /** 构造多列字典序游标翻页条件（严格参数化）。 */
    public String afterCursorSql(List<String> columns, List<Object> values, List<Object> params) {
        if (columns.isEmpty() || columns.size() != values.size()) {
            throw new IllegalArgumentException("Invalid cursor");
        }
        List<String> terms = new ArrayList<>();
        for (int i = 0; i < columns.size(); i++) {
            List<String> term = new ArrayList<>();
            for (int j = 0; j < i; j++) {
                term.add(quoteIdentifier(columns.get(j)) + " = ?");
                params.add(values.get(j));
            }
            term.add(quoteIdentifier(columns.get(i)) + " > ?");
            params.add(values.get(i));
            terms.add("(" + String.join(" AND ", term) + ")");
        }
        return "(" + String.join(" OR ", terms) + ")";
    }

    /** 采集 PostgreSQL / KingbaseES / 达梦 8 / SQL Server / Oracle 源表列定义并归一化为标准类型。 */
    public Map<String, JdbcBatchSyncService.Column> loadColumns(Connection conn, SourceTableRef ref)
            throws SQLException {
        if (isPostgresLike()) {
            return loadPostgresColumns(conn, ref);
        }
        if (isDameng()) {
            return loadDamengOrOracleColumns(conn, ref, false);
        }
        if (isOracle()) {
            return loadDamengOrOracleColumns(conn, ref, true);
        }
        if (isSqlServer()) {
            return loadSqlServerColumns(conn, ref);
        }
        throw new IllegalStateException("MySQL 列元数据由主服务原有 InnoDB 严格校验逻辑加载");
    }

    /** 采集 PostgreSQL / KingbaseES / 达梦 8 / SQL Server / Oracle 源表物理主键（按主键序号严格排序）。 */
    public List<String> loadPrimaryKeys(Connection conn, SourceTableRef ref) throws SQLException {
        if (isPostgresLike() || isSqlServer()) {
            return loadJdbcMetadataPrimaryKeys(conn, ref);
        }
        if (isDameng() || isOracle()) {
            return loadDamengOrOraclePrimaryKeys(conn, ref);
        }
        throw new IllegalStateException("MySQL 主键元数据由主服务原有逻辑加载");
    }

    private Map<String, JdbcBatchSyncService.Column> loadPostgresColumns(Connection conn, SourceTableRef ref)
            throws SQLException {
        String sql = "SELECT column_name, data_type, character_maximum_length, numeric_precision, numeric_scale, "
                + "is_nullable, column_default, is_identity "
                + "FROM information_schema.columns "
                + "WHERE table_schema = ? AND table_name = ? ORDER BY ordinal_position";
        Map<String, JdbcBatchSyncService.Column> out = new LinkedHashMap<>();
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setQueryTimeout(60);
            ps.setString(1, ref.schema());
            ps.setString(2, ref.table());
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String name = rs.getString(1);
                    quoteIdentifier(name);
                    String rawType = rs.getString(2).toLowerCase(Locale.ROOT);
                    int charLen = rs.getInt(3);
                    boolean charNull = rs.wasNull();
                    int numPrec = rs.getInt(4);
                    boolean precNull = rs.wasNull();
                    int numScale = rs.getInt(5);
                    boolean scaleNull = rs.wasNull();
                    String nullable = "NO".equalsIgnoreCase(rs.getString(6)) ? "NO" : "YES";
                    String colDefault = rs.getString(7);
                    String isIdentity = rs.getString(8);
                    boolean autoInc = "YES".equalsIgnoreCase(isIdentity)
                            || (colDefault != null
                                    && colDefault.toLowerCase(Locale.ROOT).startsWith("nextval("));
                    out.put(
                            name,
                            normalizePostgresColumn(
                                    rawType,
                                    charNull ? null : charLen,
                                    precNull ? null : numPrec,
                                    scaleNull ? null : numScale,
                                    nullable,
                                    autoInc));
                }
            }
        }
        if (out.isEmpty()) {
            throw new IllegalArgumentException("源表不存在或无权读取字段元数据: " + ref.schema() + "." + ref.table());
        }
        return out;
    }

    private List<String> loadJdbcMetadataPrimaryKeys(Connection conn, SourceTableRef ref) throws SQLException {
        TreeMap<Short, String> ordered = new TreeMap<>();
        try (ResultSet rs = conn.getMetaData().getPrimaryKeys(conn.getCatalog(), ref.schema(), ref.table())) {
            while (rs.next()) {
                ordered.put(rs.getShort("KEY_SEQ"), rs.getString("COLUMN_NAME"));
            }
        }
        if (ordered.isEmpty()) {
            throw new IllegalArgumentException("源表缺少物理主键: " + ref.schema() + "." + ref.table());
        }
        return new ArrayList<>(ordered.values());
    }

    private Map<String, JdbcBatchSyncService.Column> loadSqlServerColumns(Connection conn, SourceTableRef ref)
            throws SQLException {
        String sql =
                "SELECT COLUMN_NAME, DATA_TYPE, CHARACTER_MAXIMUM_LENGTH, NUMERIC_PRECISION, NUMERIC_SCALE, IS_NULLABLE "
                        + "FROM INFORMATION_SCHEMA.COLUMNS "
                        + "WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? ORDER BY ORDINAL_POSITION";
        Map<String, JdbcBatchSyncService.Column> out = new LinkedHashMap<>();
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setQueryTimeout(60);
            ps.setString(1, ref.schema());
            ps.setString(2, ref.table());
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String name = rs.getString(1);
                    quoteIdentifier(name);
                    String rawType = rs.getString(2).toLowerCase(Locale.ROOT);
                    int charLen = rs.getInt(3);
                    boolean charNull = rs.wasNull();
                    int numPrec = rs.getInt(4);
                    boolean precNull = rs.wasNull();
                    int numScale = rs.getInt(5);
                    boolean scaleNull = rs.wasNull();
                    String nullable = "NO".equalsIgnoreCase(rs.getString(6)) ? "NO" : "YES";
                    out.put(
                            name,
                            normalizeSqlServerColumn(
                                    rawType,
                                    charNull ? null : charLen,
                                    precNull ? null : numPrec,
                                    scaleNull ? null : numScale,
                                    nullable));
                }
            }
        }
        if (out.isEmpty()) {
            throw new IllegalArgumentException("SQL Server 源表不存在或无权读取字段元数据: " + ref.schema() + "." + ref.table());
        }
        return out;
    }

    private Map<String, JdbcBatchSyncService.Column> loadDamengOrOracleColumns(
            Connection conn, SourceTableRef ref, boolean oracle) throws SQLException {
        String sql = "SELECT COLUMN_NAME, DATA_TYPE, DATA_LENGTH, DATA_PRECISION, DATA_SCALE, NULLABLE "
                + "FROM ALL_TAB_COLUMNS WHERE OWNER = ? AND TABLE_NAME = ? ORDER BY COLUMN_ID";
        Map<String, JdbcBatchSyncService.Column> out = new LinkedHashMap<>();
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setQueryTimeout(60);
            ps.setString(1, ref.schema());
            ps.setString(2, ref.table());
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String name = rs.getString(1);
                    quoteIdentifier(name);
                    String rawType = rs.getString(2).toUpperCase(Locale.ROOT);
                    int dataLen = rs.getInt(3);
                    boolean lenNull = rs.wasNull();
                    int prec = rs.getInt(4);
                    boolean precNull = rs.wasNull();
                    int scale = rs.getInt(5);
                    boolean scaleNull = rs.wasNull();
                    String nullable = "N".equalsIgnoreCase(rs.getString(6)) ? "NO" : "YES";
                    out.put(
                            name,
                            oracle
                                    ? normalizeOracleColumn(
                                            rawType,
                                            lenNull ? null : dataLen,
                                            precNull ? null : prec,
                                            scaleNull ? null : scale,
                                            nullable)
                                    : normalizeDamengColumn(
                                            rawType,
                                            lenNull ? null : dataLen,
                                            precNull ? null : prec,
                                            scaleNull ? null : scale,
                                            nullable));
                }
            }
        }
        if (out.isEmpty()) {
            throw new IllegalArgumentException(
                    (oracle ? "Oracle" : "达梦") + "源表不存在或无权读取字段元数据: " + ref.schema() + "." + ref.table());
        }
        return out;
    }

    private List<String> loadDamengOrOraclePrimaryKeys(Connection conn, SourceTableRef ref) throws SQLException {
        String sql = "SELECT cols.COLUMN_NAME "
                + "FROM ALL_CONSTRAINTS cons "
                + "JOIN ALL_CONS_COLUMNS cols "
                + "  ON cons.OWNER = cols.OWNER AND cons.CONSTRAINT_NAME = cols.CONSTRAINT_NAME "
                + "WHERE cons.CONSTRAINT_TYPE = 'P' AND cons.OWNER = ? AND cons.TABLE_NAME = ? "
                + "ORDER BY cols.POSITION";
        List<String> keys = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setQueryTimeout(60);
            ps.setString(1, ref.schema());
            ps.setString(2, ref.table());
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    keys.add(rs.getString(1));
                }
            }
        }
        if (keys.isEmpty()) {
            throw new IllegalArgumentException("源表缺少物理主键: " + ref.schema() + "." + ref.table());
        }
        return keys;
    }

    /** 将 PostgreSQL / KingbaseES 字段类型归一化为标准批同步列模型（可供单测直接验证）。 */
    static JdbcBatchSyncService.Column normalizePostgresColumn(
            String rawType, Integer charLen, Integer precision, Integer scale, String nullable, boolean autoIncrement) {
        String extra = autoIncrement ? "auto_increment" : "";
        return switch (rawType) {
            case "smallint", "int2" -> new JdbcBatchSyncService.Column("smallint", "smallint", nullable, extra, null);
            case "integer", "int4" -> new JdbcBatchSyncService.Column("int", "int", nullable, extra, null);
            case "bigint", "int8" -> new JdbcBatchSyncService.Column("bigint", "bigint", nullable, extra, null);
            case "numeric", "decimal" -> {
                int p = precision == null || precision <= 0 ? 18 : precision;
                int s = scale == null || scale < 0 ? 0 : scale;
                yield new JdbcBatchSyncService.Column("decimal", "decimal(" + p + "," + s + ")", nullable, extra, null);
            }
            case "real", "float4" -> new JdbcBatchSyncService.Column("float", "float", nullable, extra, null);
            case "double precision", "float8" -> new JdbcBatchSyncService.Column(
                    "double", "double", nullable, extra, null);
            case "character varying", "varchar", "character", "char" -> {
                int len = charLen == null || charLen <= 0 ? 255 : Math.min(charLen, 65535);
                yield new JdbcBatchSyncService.Column("varchar", "varchar(" + len + ")", nullable, extra, null);
            }
            case "text" -> new JdbcBatchSyncService.Column("text", "text", nullable, extra, null);
            case "bytea" -> new JdbcBatchSyncService.Column("blob", "blob", nullable, extra, null);
            case "date" -> new JdbcBatchSyncService.Column("date", "date", nullable, extra, null);
            case "timestamp without time zone" -> new JdbcBatchSyncService.Column(
                    "datetime", "datetime(6)", nullable, extra, null);
            case "timestamp with time zone" -> new JdbcBatchSyncService.Column(
                    "timestamp", "timestamp", nullable, extra, null);
            case "time without time zone" -> new JdbcBatchSyncService.Column("time", "time", nullable, extra, null);
            case "boolean", "bool" -> new JdbcBatchSyncService.Column("tinyint", "tinyint", nullable, extra, null);
            default -> throw new IllegalArgumentException("PostgreSQL/金仓源表暂不支持字段类型: " + rawType);
        };
    }

    /** 将达梦 8 字段类型归一化为标准批同步列模型（可供单测直接验证）。 */
    static JdbcBatchSyncService.Column normalizeDamengColumn(
            String rawType, Integer dataLen, Integer precision, Integer scale, String nullable) {
        String upper = rawType == null ? "" : rawType.trim().toUpperCase(Locale.ROOT);
        if (upper.startsWith("TIMESTAMP")) {
            int frac = (scale != null && scale >= 0) ? Math.min(6, scale) : 6;
            String def = frac > 0 ? "datetime(" + frac + ")" : "datetime";
            return new JdbcBatchSyncService.Column("datetime", def, nullable, "", null);
        }
        return switch (upper) {
            case "TINYINT", "BYTE", "BIT" -> new JdbcBatchSyncService.Column("tinyint", "tinyint", nullable, "", null);
            case "SMALLINT" -> new JdbcBatchSyncService.Column("smallint", "smallint", nullable, "", null);
            case "INT", "INTEGER", "PLS_INTEGER" -> new JdbcBatchSyncService.Column("int", "int", nullable, "", null);
            case "BIGINT" -> new JdbcBatchSyncService.Column("bigint", "bigint", nullable, "", null);
            case "DECIMAL", "DEC", "NUMERIC", "NUMBER" -> {
                int p = precision == null || precision <= 0 ? 18 : precision;
                int s = scale == null || scale < 0 ? 0 : scale;
                if (s == 0 && p <= 9) {
                    yield new JdbcBatchSyncService.Column("int", "int", nullable, "", null);
                }
                if (s == 0 && p <= 18) {
                    yield new JdbcBatchSyncService.Column("bigint", "bigint", nullable, "", null);
                }
                yield new JdbcBatchSyncService.Column("decimal", "decimal(" + p + "," + s + ")", nullable, "", null);
            }
            case "FLOAT", "REAL" -> new JdbcBatchSyncService.Column("float", "float", nullable, "", null);
            case "DOUBLE", "DOUBLE PRECISION" -> new JdbcBatchSyncService.Column(
                    "double", "double", nullable, "", null);
            case "VARCHAR", "VARCHAR2", "NVARCHAR", "NVARCHAR2", "CHAR", "CHARACTER" -> {
                int len = dataLen == null || dataLen <= 0 ? 255 : Math.min(dataLen, 65535);
                yield new JdbcBatchSyncService.Column("varchar", "varchar(" + len + ")", nullable, "", null);
            }
            case "TEXT", "CLOB", "LONGVARCHAR" -> new JdbcBatchSyncService.Column("text", "text", nullable, "", null);
            case "BLOB", "BINARY", "VARBINARY", "IMAGE" -> new JdbcBatchSyncService.Column(
                    "blob", "blob", nullable, "", null);
            case "DATE" -> new JdbcBatchSyncService.Column("date", "date", nullable, "", null);
            case "DATETIME" -> new JdbcBatchSyncService.Column("datetime", "datetime", nullable, "", null);
            case "TIME" -> new JdbcBatchSyncService.Column("time", "time", nullable, "", null);
            default -> throw new IllegalArgumentException("达梦 8 源表暂不支持字段类型: " + rawType);
        };
    }

    /** 将 SQL Server 字段类型归一化为标准批同步列模型（可供单测直接验证）。 */
    static JdbcBatchSyncService.Column normalizeSqlServerColumn(
            String rawType, Integer charLen, Integer precision, Integer scale, String nullable) {
        String lower = rawType == null ? "" : rawType.trim().toLowerCase(Locale.ROOT);
        return switch (lower) {
            case "bit", "tinyint" -> new JdbcBatchSyncService.Column("tinyint", "tinyint", nullable, "", null);
            case "smallint" -> new JdbcBatchSyncService.Column("smallint", "smallint", nullable, "", null);
            case "int" -> new JdbcBatchSyncService.Column("int", "int", nullable, "", null);
            case "bigint" -> new JdbcBatchSyncService.Column("bigint", "bigint", nullable, "", null);
            case "decimal", "numeric" -> {
                int p = precision == null || precision <= 0 ? 18 : precision;
                int s = scale == null || scale < 0 ? 0 : scale;
                yield new JdbcBatchSyncService.Column("decimal", "decimal(" + p + "," + s + ")", nullable, "", null);
            }
            case "money" -> new JdbcBatchSyncService.Column("decimal", "decimal(19,4)", nullable, "", null);
            case "smallmoney" -> new JdbcBatchSyncService.Column("decimal", "decimal(10,4)", nullable, "", null);
            case "real" -> new JdbcBatchSyncService.Column("float", "float", nullable, "", null);
            case "float" -> new JdbcBatchSyncService.Column("double", "double", nullable, "", null);
            case "varchar", "nvarchar", "char", "nchar" -> {
                if (charLen != null && charLen < 0) {
                    yield new JdbcBatchSyncService.Column("text", "text", nullable, "", null);
                }
                int len = charLen == null || charLen <= 0 ? 255 : Math.min(charLen, 65535);
                yield new JdbcBatchSyncService.Column("varchar", "varchar(" + len + ")", nullable, "", null);
            }
            case "text", "ntext" -> new JdbcBatchSyncService.Column("text", "text", nullable, "", null);
            case "binary", "varbinary", "image" -> new JdbcBatchSyncService.Column("blob", "blob", nullable, "", null);
            case "date" -> new JdbcBatchSyncService.Column("date", "date", nullable, "", null);
            case "datetime", "datetime2", "smalldatetime" -> new JdbcBatchSyncService.Column(
                    "datetime", "datetime2".equals(lower) ? "datetime(6)" : "datetime(3)", nullable, "", null);
            case "time" -> new JdbcBatchSyncService.Column("time", "time", nullable, "", null);
            default -> throw new IllegalArgumentException("SQL Server 源表暂不支持字段类型: " + rawType);
        };
    }

    /** 将 Oracle 字段类型归一化为标准批同步列模型（可供单测直接验证）。 */
    static JdbcBatchSyncService.Column normalizeOracleColumn(
            String rawType, Integer dataLen, Integer precision, Integer scale, String nullable) {
        String upper = rawType == null ? "" : rawType.trim().toUpperCase(Locale.ROOT);
        if (upper.startsWith("TIMESTAMP")) {
            int frac = (scale != null && scale >= 0) ? Math.min(6, scale) : 6;
            String def = frac > 0 ? "datetime(" + frac + ")" : "datetime";
            return new JdbcBatchSyncService.Column("datetime", def, nullable, "", null);
        }
        return switch (upper) {
            case "NUMBER", "DECIMAL", "NUMERIC", "INTEGER", "INT", "SMALLINT" -> {
                if ("INTEGER".equals(upper) || "INT".equals(upper)) {
                    yield new JdbcBatchSyncService.Column("int", "int", nullable, "", null);
                }
                if ("SMALLINT".equals(upper)) {
                    yield new JdbcBatchSyncService.Column("smallint", "smallint", nullable, "", null);
                }
                int p = precision == null || precision <= 0 ? 18 : precision;
                int s = scale == null || scale < 0 ? 0 : scale;
                if (s == 0 && p <= 9) {
                    yield new JdbcBatchSyncService.Column("int", "int", nullable, "", null);
                }
                if (s == 0 && p <= 18) {
                    yield new JdbcBatchSyncService.Column("bigint", "bigint", nullable, "", null);
                }
                yield new JdbcBatchSyncService.Column("decimal", "decimal(" + p + "," + s + ")", nullable, "", null);
            }
            case "BINARY_FLOAT", "FLOAT" -> new JdbcBatchSyncService.Column("float", "float", nullable, "", null);
            case "BINARY_DOUBLE" -> new JdbcBatchSyncService.Column("double", "double", nullable, "", null);
            case "VARCHAR2", "NVARCHAR2", "VARCHAR", "CHAR", "NCHAR" -> {
                int len = dataLen == null || dataLen <= 0 ? 255 : Math.min(dataLen, 65535);
                yield new JdbcBatchSyncService.Column("varchar", "varchar(" + len + ")", nullable, "", null);
            }
            case "CLOB", "NCLOB", "LONG" -> new JdbcBatchSyncService.Column("text", "text", nullable, "", null);
            case "BLOB", "RAW", "LONG RAW" -> new JdbcBatchSyncService.Column("blob", "blob", nullable, "", null);
            case "DATE" -> new JdbcBatchSyncService.Column("datetime", "datetime", nullable, "", null);
            default -> throw new IllegalArgumentException("Oracle 源表暂不支持字段类型: " + rawType);
        };
    }
}
