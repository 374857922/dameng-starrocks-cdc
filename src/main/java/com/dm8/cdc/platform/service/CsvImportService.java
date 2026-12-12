package com.dm8.cdc.platform.service;

import com.dm8.cdc.platform.model.PlatformModels.DataSourceConfig;
import com.dm8.cdc.platform.store.PlatformStore;
import com.dm8.cdc.sink.jdbc.JdbcDialect;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.PushbackReader;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVParser;
import org.apache.commons.csv.CSVPrinter;
import org.apache.commons.csv.CSVRecord;

/** Stages a bounded UTF-8 CSV and imports into an existing table using explicit mappings. */
public final class CsvImportService implements AutoCloseable {
    public static final Set<String> TARGET_TYPES = Set.of(
            "mysql", "mariadb", "postgres", "postgresql", "kingbase", "dameng", "sqlserver", "tidb", "starrocks");
    public static final long MAX_UPLOAD_BYTES = 32L * 1024 * 1024;
    private static final int MAX_COLUMNS = 256;
    private static final int MAX_FIELD_CHARS = 1024 * 1024;
    private static final int MAX_HISTORY = 50;
    private static final long DRAFT_TTL = TimeUnit.MINUTES.toMillis(30);
    private static final CSVFormat FORMAT =
            CSVFormat.RFC4180.builder().setIgnoreEmptyLines(true).build();
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final org.slf4j.Logger LOG = org.slf4j.LoggerFactory.getLogger(CsvImportService.class);

    public record Target(String sinkId, String database, String table) {}

    public record Column(String name, int jdbcType, String type, int precision, int scale, boolean autoIncrement) {}

    public record Preview(
            String token, List<String> headers, List<Column> columns, List<List<String>> sample, List<String> sheets) {}

    public record Start(String token, List<String> mapping, String mode) {
        public Start(String token, List<String> mapping) {
            this(token, mapping, null);
        }
    }

    public record Batch(
            String id,
            Target target,
            String actor,
            long createdAt,
            String status,
            long totalRows,
            long committedRows,
            Long fromRecord,
            Long toRecord,
            String message,
            boolean retryAvailable,
            String writeMode) {
        public Batch {
            if (writeMode == null) writeMode = "INSERT";
        }

        Batch(
                String id,
                Target target,
                String actor,
                long createdAt,
                String status,
                long totalRows,
                long committedRows,
                Long fromRecord,
                Long toRecord,
                String message) {
            this(
                    id,
                    target,
                    actor,
                    createdAt,
                    status,
                    totalRows,
                    committedRows,
                    fromRecord,
                    toRecord,
                    message,
                    false,
                    "INSERT");
        }

        Batch withRetry(boolean available) {
            return new Batch(
                    id,
                    target,
                    actor,
                    createdAt,
                    status,
                    totalRows,
                    committedRows,
                    fromRecord,
                    toRecord,
                    message,
                    available,
                    writeMode);
        }

        Batch progress(String state, long total, long committed, Long from, Long to, String detail) {
            return new Batch(id, target, actor, createdAt, state, total, committed, from, to, detail, false, writeMode);
        }
    }

    private record Draft(
            Target target,
            String actor,
            long until,
            List<String> headers,
            List<Column> columns,
            JsonNode configuration) {}

    private record Binding(int index, Column column) {}

    private final Map<String, Draft> drafts = new LinkedHashMap<>();
    private final Path directory;
    private final PlatformStore store;
    private final TaskRunnerService runner;
    private final DiagnosticService diagnostics;
    private final Semaphore upload = new Semaphore(1);
    private final ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor(r -> {
        var thread = new Thread(r, "csv-import");
        thread.setDaemon(true);
        return thread;
    });
    private final LinkedHashMap<String, Batch> history = new LinkedHashMap<>();
    private String active;

    public CsvImportService(
            Path directory, PlatformStore store, TaskRunnerService runner, DiagnosticService diagnostics)
            throws IOException {
        this.directory = directory;
        this.store = store;
        this.runner = runner;
        this.diagnostics = diagnostics;
        Files.createDirectories(directory);
        try (var files = Files.list(directory)) {
            for (var file : files.toList()) {
                String name = file.getFileName().toString();
                if (name.matches("[0-9a-f-]{36}\\.(csv|tmp|excel)")) Files.deleteIfExists(file);
                if (!name.matches("[0-9a-f-]{36}\\.json")) continue;
                var batch = JSON.readValue(file.toFile(), Batch.class);
                if (Set.of("QUEUED", "VALIDATING", "IMPORTING").contains(batch.status())) {
                    batch = batch.progress(
                            "INTERRUPTED",
                            batch.totalRows(),
                            batch.committedRows(),
                            batch.fromRecord(),
                            batch.toRecord(),
                            "服务重启，写入中的批次可能已提交，请先核对目标表");
                    save(batch);
                } else {
                    history.put(batch.id(), batch);
                }
            }
        }
        pruneHistory();
        pruneRetries();
        try (var files = Files.list(directory)) {
            for (var file : files.toList()) {
                String name = file.getFileName().toString();
                if (!name.matches("[0-9a-f-]{36}\\.retry")) continue;
                var batch = history.get(name.substring(0, 36));
                if (batch == null || !batch.retryAvailable()) Files.deleteIfExists(file);
            }
        }
        executor.scheduleWithFixedDelay(this::cleanDrafts, 1, 1, TimeUnit.MINUTES);
    }

    public synchronized List<Batch> history() {
        return history.values().stream()
                .sorted(Comparator.comparingLong(Batch::createdAt).reversed())
                .toList();
    }

    public synchronized InputStream retryFile(String id, String actor) throws IOException {
        var batch = history.get(id);
        if (batch == null
                || !batch.actor().equals(actor)
                || !batch.retryAvailable()
                || System.currentTimeMillis() - batch.createdAt() >= TimeUnit.HOURS.toMillis(24))
            throw new IllegalArgumentException("没有可下载的重导文件");
        Path file = retryPath(id);
        if (!Files.isRegularFile(file)) throw new IllegalArgumentException("重导文件已过期");
        return Files.newInputStream(file);
    }

    public Preview preview(Target target, String actor, InputStream input, String format, String sheet)
            throws IOException {
        if (!Set.of("csv", "xls", "xlsx").contains(format)) throw new IllegalArgumentException("仅支持 CSV、XLS 和 XLSX");
        boolean excel = !"csv".equals(format);
        if (!upload.tryAcquire()) throw new IllegalStateException("正在接收其他文件，请稍后重试");
        String token = UUID.randomUUID().toString();
        boolean retained = false;
        var workbook = directory.resolve(token + ".excel");
        try {
            cleanDrafts();
            synchronized (this) {
                if (drafts.size() >= 4) throw new IllegalStateException("待导入文件已达上限，请取消预览后重试");
            }
            var ds = targetConfig(target);
            if (!diagnostics.listPreviewTargetTables(ds, target.database()).contains(target.table()))
                throw new IllegalArgumentException("请选择已存在的目标表");
            List<Column> columns;
            try (var conn = connect(ds)) {
                columns = columns(conn, ds, target);
            }
            var stagedFile = excel ? workbook : csv(token);
            createPrivateFile(stagedFile);
            try (var out = Files.newOutputStream(stagedFile)) {
                byte[] buffer = new byte[65536];
                long bytes = 0;
                long limit = excel ? ExcelImportFile.MAX_UPLOAD_BYTES : MAX_UPLOAD_BYTES;
                for (int count; (count = input.read(buffer)) != -1; ) {
                    bytes += count;
                    if (bytes > limit)
                        throw new IllegalArgumentException(excel ? "Excel 文件不能超过 8 MiB" : "CSV 文件不能超过 32 MiB");
                    out.write(buffer, 0, count);
                }
            }
            List<String> sheets = List.of();
            if (excel) {
                if (sheet != null) createPrivateFile(csv(token));
                sheets = ExcelImportFile.convert(workbook, csv(token), format, sheet);
                if (sheet == null) return new Preview(null, List.of(), List.of(), List.of(), sheets);
            }
            try (var parser = parse(csv(token))) {
                var rows = parser.iterator();
                var headers = headers(rows);
                var sample = new ArrayList<List<String>>();
                while (rows.hasNext() && sample.size() < 5) {
                    CSVRecord record = rows.next();
                    validateWidth(record, headers.size());
                    var values = new ArrayList<String>();
                    for (var field : record) values.add(field.length() <= 100 ? field : field.substring(0, 100) + "…");
                    sample.add(values);
                }
                if (sample.isEmpty()) throw new IllegalArgumentException("CSV 没有数据行");
                synchronized (this) {
                    if (executor.isShutdown()) throw new IllegalStateException("导入服务已停止");
                    drafts.put(
                            token,
                            new Draft(
                                    target,
                                    actor,
                                    System.currentTimeMillis() + DRAFT_TTL,
                                    headers,
                                    columns,
                                    JSON.valueToTree(ds)));
                }
                retained = true;
                return new Preview(token, headers, columns, sample, sheets);
            }
        } catch (SQLException e) {
            throw new IllegalArgumentException("无法读取目标表元数据，请检查连接和权限");
        } catch (UncheckedIOException | java.nio.charset.CharacterCodingException e) {
            throw new IllegalArgumentException("CSV 格式错误或文件不是有效的 UTF-8");
        } finally {
            try {
                Files.deleteIfExists(workbook);
                if (!retained) Files.deleteIfExists(csv(token));
            } finally {
                upload.release();
            }
        }
    }

    public synchronized void discard(String token, String actor) throws IOException {
        var draft = drafts.get(token);
        if (draft != null && draft.actor().equals(actor)) {
            Files.deleteIfExists(csv(token));
            drafts.remove(token);
        }
    }

    public synchronized Batch start(Start request, String actor) throws IOException {
        if (request == null || executor.isShutdown()) throw new IllegalStateException("导入服务不可用");
        var draft = drafts.get(request.token());
        if (draft == null || !draft.actor().equals(actor) || draft.until() <= System.currentTimeMillis())
            throw new IllegalArgumentException("预览已过期，请重新上传");
        if (active != null) throw new IllegalStateException("已有 CSV 批次运行，请等待完成");
        var bindings = bindings(draft, request.mapping());
        String mode = request.mode() == null ? "INSERT" : request.mode();
        if (!Set.of("INSERT", "UPSERT").contains(mode)) throw new IllegalArgumentException("未知的文件导入模式");
        TaskRunnerService.RepairLease lease;
        DataSourceConfig target;
        synchronized (runner) {
            target = targetConfig(draft.target());
            if ("starrocks".equals(target.type)
                    && bindings.size()
                            != draft.columns().stream()
                                    .filter(column -> !column.autoIncrement())
                                    .count())
                throw new IllegalArgumentException("StarRocks 导入须映射所有非自增目标列，避免同键写入时覆盖未映射字段");
            if (!draft.configuration().equals(JSON.valueToTree(target)))
                throw new IllegalArgumentException("目标数据源配置已变化，请重新预览");
            lease = runner.reserveRepair(null, target);
        }
        try {
            var batch = new Batch(
                    request.token(),
                    draft.target(),
                    actor,
                    System.currentTimeMillis(),
                    "QUEUED",
                    0,
                    0,
                    null,
                    null,
                    null,
                    false,
                    mode);
            save(batch);
            active = batch.id();
            executor.execute(() -> run(batch, draft, bindings, target, lease));
            drafts.remove(batch.id());
            return batch;
        } catch (IOException | RuntimeException e) {
            active = null;
            lease.close();
            throw e;
        }
    }

    private void run(
            Batch initial,
            Draft draft,
            List<Binding> bindings,
            DataSourceConfig target,
            TaskRunnerService.RepairLease lease) {
        Batch batch = initial;
        try (lease;
                var conn = connect(target)) {
            if (!diagnostics
                            .listPreviewTargetTables(target, draft.target().database())
                            .contains(draft.target().table())
                    || !draft.columns().equals(columns(conn, target, draft.target())))
                throw new IllegalArgumentException("目标结构已变化，请重新预览");
            batch = batch.progress("VALIDATING", 0, 0, null, null, null);
            save(batch);
            boolean upsert = "UPSERT".equals(batch.writeMode());
            boolean starRocks = "starrocks".equals(target.type);
            var dialect = dialect(target);
            var table = org.apache.flink.cdc.common.event.TableId.tableId(
                    draft.target().database(), draft.target().table());
            List<String> keys = upsert ? JdbcTargetWrites.primaryKeys(conn, target.type, table) : List.of();
            if (upsert) {
                if (keys.isEmpty()
                        || !bindings.stream()
                                .map(binding -> binding.column().name())
                                .toList()
                                .containsAll(keys)) throw new IllegalArgumentException("按主键更新要求目标存在物理主键，并映射所有主键字段");
                if (Set.of("mysql", "mariadb", "tidb").contains(target.type))
                    JdbcTargetWrites.requireNoSecondaryUniqueKeys(conn, table);
            }
            long total = validateFile(csv(batch.id()), draft, bindings, keys);
            batch = batch.progress("IMPORTING", total, 0, null, null, null);
            save(batch);
            prepareConnection(conn, target, draft.target(), starRocks);
            String values = bindings.stream().map(ignored -> "?").collect(Collectors.joining(", ", "(", ")"));
            String insert = "INSERT INTO " + qualified(dialect, draft.target())
                    + bindings.stream()
                            .map(b -> dialect.quoteIdentifier(b.column().name()))
                            .collect(Collectors.joining(", ", " (", ") VALUES "));
            if (upsert && !starRocks)
                insert = upsertSql(
                        dialect,
                        table,
                        bindings.stream().map(b -> b.column().name()).toList(),
                        keys);
            else if (!starRocks) insert += values;
            int batchLimit = starRocks ? Math.min(500, 8000 / bindings.size()) : 200;
            try (var parser = parse(csv(batch.id()))) {
                var iterator = parser.iterator();
                headers(iterator);
                var rows = new ArrayList<Object[]>();
                long units = 0;
                long last = 1;
                while (iterator.hasNext()) {
                    if (Thread.currentThread().isInterrupted()) throw new InterruptedException();
                    var record = iterator.next();
                    var valuesForRow = convert(record, draft.headers().size(), bindings, keys);
                    rows.add(valuesForRow);
                    for (Object value : valuesForRow) units += value instanceof String text ? 4L * text.length() : 16;
                    last = record.getRecordNumber();
                    if (rows.size() < batchLimit && units < 1024 * 1024 && iterator.hasNext()) continue;
                    batch = batch.progress(
                            "IMPORTING", total, batch.committedRows(), last - rows.size() + 1, last, "本批次正在写入");
                    save(batch);
                    write(
                            conn,
                            starRocks,
                            upsert,
                            upsert && dialect instanceof JdbcDialect.DamengDialect,
                            insert,
                            values,
                            rows,
                            bindings);
                    batch = batch.progress("IMPORTING", total, batch.committedRows() + rows.size(), null, null, null);
                    save(batch);
                    rows.clear();
                    units = 0;
                }
            }
            save(batch.progress("COMPLETED", total, batch.committedRows(), null, null, null));
        } catch (Exception e) {
            boolean possibleCommit = batch.fromRecord() != null && !(e instanceof RolledBack);
            String error = e instanceof IllegalArgumentException
                    ? e.getMessage()
                    : e instanceof SQLException sql
                            ? "目标库处理失败" + sqlState(sql)
                            : e instanceof UncheckedIOException ? "CSV 解析失败" : "导入中断或无法保存进度";
            String status = possibleCommit ? "UNCONFIRMED" : "FAILED";
            var failed = batch.progress(
                    status, batch.totalRows(), batch.committedRows(), batch.fromRecord(), batch.toRecord(), error);
            if (!possibleCommit && (batch.totalRows() == 0 || batch.committedRows() < batch.totalRows())) {
                try {
                    writeRetry(csv(batch.id()), retryPath(batch.id()), batch.committedRows());
                    if (Files.size(retryPath(batch.id())) > MAX_UPLOAD_BYTES)
                        throw new IOException("Retry file too large");
                    failed = failed.withRetry(true);
                } catch (IOException | RuntimeException copyFailure) {
                    LOG.warn("Cannot save retry file for CSV batch {}", batch.id());
                    try {
                        Files.deleteIfExists(retryPath(batch.id()));
                    } catch (IOException ignored) {
                        /* startup cleanup will remove it */
                    }
                }
            }
            try {
                save(failed);
            } catch (IOException failure) {
                LOG.warn("Unable to persist CSV batch result {}", initial.id());
            }
            if (e instanceof InterruptedException) Thread.currentThread().interrupt();
        } finally {
            try {
                Files.deleteIfExists(csv(initial.id()));
            } catch (IOException e) {
                LOG.warn("Unable to remove temporary CSV {}", initial.id());
            }
            synchronized (this) {
                active = null;
                try {
                    pruneHistory();
                    pruneRetries();
                } catch (IOException e) {
                    LOG.warn("Unable to truncate CSV import history");
                }
            }
        }
    }

    private static void prepareConnection(Connection conn, DataSourceConfig ds, Target target, boolean starRocks)
            throws SQLException {
        if (starRocks) {
            try (var statement = conn.createStatement()) {
                statement.execute("SET enable_insert_strict = true");
            }
            return;
        }
        if (!conn.getMetaData().supportsTransactions()) throw new IllegalArgumentException("目标库不支持事务批次");
        if (Set.of("mysql", "mariadb", "tidb").contains(ds.type)) {
            try (var statement = conn.createStatement()) {
                statement.execute(
                        "SET SESSION sql_mode = CONCAT_WS(',', NULLIF(@@SESSION.sql_mode, ''), 'STRICT_ALL_TABLES')");
            }
        }
        if (Set.of("mysql", "mariadb").contains(ds.type)) {
            try (var stmt = conn.prepareStatement(
                    "SELECT ENGINE FROM information_schema.TABLES WHERE TABLE_SCHEMA=? AND TABLE_NAME=?")) {
                stmt.setString(1, target.database());
                stmt.setString(2, target.table());
                try (var row = stmt.executeQuery()) {
                    if (!row.next() || !"InnoDB".equalsIgnoreCase(row.getString(1)))
                        throw new IllegalArgumentException("MySQL 和 MariaDB 目标表必须使用 InnoDB");
                }
            }
        }
        conn.setAutoCommit(false);
    }

    static String upsertSql(
            JdbcDialect dialect,
            org.apache.flink.cdc.common.event.TableId table,
            List<String> columns,
            List<String> keys) {
        var schema = org.apache.flink.cdc.common.schema.Schema.newBuilder();
        // The dialects only use mapped column names and key membership when constructing DML.
        columns.forEach(column -> schema.physicalColumn(column, org.apache.flink.cdc.common.types.DataTypes.STRING()));
        return JdbcTargetWrites.upsert(dialect, table, schema.primaryKey(keys).build());
    }

    private static void write(
            Connection conn,
            boolean starRocks,
            boolean upsert,
            boolean perRow,
            String prefix,
            String placeholders,
            List<Object[]> rows,
            List<Binding> bindings)
            throws SQLException {
        String sql = starRocks ? prefix + String.join(", ", Collections.nCopies(rows.size(), placeholders)) : prefix;
        boolean commitAttempted = starRocks;
        try (var statement = conn.prepareStatement(sql)) {
            statement.setQueryTimeout(60);
            int parameter = 1;
            for (var row : rows) {
                for (int i = 0; i < row.length; i++)
                    bind(statement, parameter++, row[i], bindings.get(i).column());
                if (!starRocks) {
                    if (perRow) statement.executeUpdate();
                    else statement.addBatch();
                    parameter = 1;
                }
            }
            if (starRocks) {
                if (statement.executeUpdate() != rows.size())
                    throw new SQLException("StarRocks write affected an unexpected number of rows");
                if (statement.getWarnings() != null) {
                    LOG.warn("StarRocks file import returned a SQL warning");
                }
            } else {
                if (!perRow) {
                    int[] results = statement.executeBatch();
                    if (results.length != rows.size()
                            || java.util.Arrays.stream(results)
                                    .anyMatch(count ->
                                            count != Statement.SUCCESS_NO_INFO && (count < 0 || count == 0 && !upsert)))
                        throw new SQLException("Incomplete JDBC batch");
                }
                commitAttempted = true;
                conn.commit();
            }
        } catch (SQLException e) {
            if (!starRocks) {
                try {
                    conn.rollback();
                } catch (SQLException rollbackError) {
                    e.addSuppressed(rollbackError);
                    throw e;
                }
                if (!commitAttempted
                        && (e.getSQLState() == null || !e.getSQLState().startsWith("08"))) throw new RolledBack(e);
            }
            throw e;
        }
    }

    private static final class RolledBack extends SQLException {
        RolledBack(SQLException cause) {
            super("CSV batch rolled back", cause.getSQLState(), cause);
        }
    }

    private static void bind(PreparedStatement statement, int parameter, Object value, Column column)
            throws SQLException {
        if (value == null) statement.setNull(parameter, column.jdbcType());
        else if (value instanceof String text) statement.setString(parameter, text);
        else if (value instanceof java.sql.Timestamp timestamp) statement.setTimestamp(parameter, timestamp);
        else if (value instanceof java.sql.Date date) statement.setDate(parameter, date);
        else statement.setObject(parameter, value);
    }

    static CSVParser parse(Path file) throws IOException {
        // Files.newBufferedReader reports invalid UTF-8; remove a BOM only at the start.
        var reader = new PushbackReader(Files.newBufferedReader(file, StandardCharsets.UTF_8), 1);
        try {
            int first = reader.read();
            if (first != -1 && first != 0xfeff) reader.unread(first);
            return FORMAT.parse(reader);
        } catch (IOException | RuntimeException e) {
            reader.close();
            throw e;
        }
    }

    static List<String> headers(Iterator<CSVRecord> rows) {
        if (!rows.hasNext()) throw new IllegalArgumentException("CSV 缺少表头");
        var headers = rows.next().toList().stream().map(String::strip).toList();
        if (headers.size() > MAX_COLUMNS
                || new HashSet<>(headers).size() != headers.size()
                || headers.stream().anyMatch(value -> value.isEmpty() || value.length() > 128))
            throw new IllegalArgumentException("表头须唯一且非空，最多 256 列，每个列名不超过 128 字符");
        return headers;
    }

    private static void validateWidth(CSVRecord record, int width) {
        if (record.size() != width) throw new IllegalArgumentException("记录 " + record.getRecordNumber() + " 的列数与表头不一致");
        for (String value : record) {
            if (value.length() > MAX_FIELD_CHARS)
                throw new IllegalArgumentException("记录 " + record.getRecordNumber() + " 的字段超过 1048576 字符");
        }
    }

    private static long validateFile(Path file, Draft draft, List<Binding> bindings, List<String> keys)
            throws IOException, InterruptedException {
        try (var parser = parse(file)) {
            var rows = parser.iterator();
            if (!headers(rows).equals(draft.headers())) throw new IllegalArgumentException("CSV 表头已改变");
            long total = 0;
            while (rows.hasNext()) {
                if (Thread.currentThread().isInterrupted()) throw new InterruptedException();
                convert(rows.next(), draft.headers().size(), bindings, keys);
                total++;
            }
            return total;
        }
    }

    private static Object[] convert(CSVRecord row, int width, List<Binding> bindings, List<String> keys) {
        validateWidth(row, width);
        var values = new Object[bindings.size()];
        for (int index = 0; index < values.length; index++) {
            var binding = bindings.get(index);
            try {
                values[index] = value(row.get(binding.index()), binding.column());
                if (keys.contains(binding.column().name())
                        && (values[index] == null || values[index] instanceof String value && value.isEmpty()))
                    throw new IllegalArgumentException();
            } catch (IllegalArgumentException | java.time.DateTimeException | ArithmeticException e) {
                throw new IllegalArgumentException("记录 " + row.getRecordNumber() + " 的字段 "
                        + binding.column().name() + " 无法转换为 " + binding.column().type());
            }
        }
        return values;
    }

    static Object value(String text, Column column) {
        if ("\\N".equals(text)) return null;
        return switch (column.jdbcType()) {
            case Types.CHAR,
                    Types.VARCHAR,
                    Types.LONGVARCHAR,
                    Types.NCHAR,
                    Types.NVARCHAR,
                    Types.LONGNVARCHAR,
                    Types.CLOB,
                    Types.NCLOB -> text;
            case Types.TINYINT -> {
                long n = Long.parseLong(text.strip());
                if (n < -128 || n > 255) throw new IllegalArgumentException();
                yield BigDecimal.valueOf(n);
            }
            case Types.SMALLINT -> Short.valueOf(text.strip());
            case Types.INTEGER -> Integer.valueOf(text.strip());
            case Types.BIGINT -> Long.valueOf(text.strip());
            case Types.DECIMAL, Types.NUMERIC -> {
                var number = new BigDecimal(text.strip());
                if (column.precision() > 0 && column.scale() >= 0) {
                    number = number.setScale(column.scale(), java.math.RoundingMode.UNNECESSARY);
                    if (number.precision() > column.precision()) throw new IllegalArgumentException();
                }
                yield number;
            }
            case Types.FLOAT, Types.REAL, Types.DOUBLE -> {
                double number = Double.parseDouble(text.strip());
                if (!Double.isFinite(number)) throw new IllegalArgumentException();
                yield number;
            }
            case Types.BOOLEAN, Types.BIT -> switch (text.strip().toLowerCase(java.util.Locale.ROOT)) {
                case "true", "1" -> true;
                case "false", "0" -> false;
                default -> throw new IllegalArgumentException();
            };
            case Types.DATE -> java.sql.Date.valueOf(LocalDate.parse(text.strip()));
            case Types.TIME -> java.sql.Time.valueOf(LocalTime.parse(text.strip()));
            case Types.TIMESTAMP -> {
                String timestamp = text.strip().replace(' ', 'T');
                yield java.sql.Timestamp.valueOf(
                        timestamp.length() == 10
                                ? LocalDate.parse(timestamp).atStartOfDay()
                                : LocalDateTime.parse(timestamp));
            }
            default -> throw new IllegalArgumentException("不支持该目标字段类型");
        };
    }

    private static List<Binding> bindings(Draft draft, List<String> mapping) {
        if (mapping == null || mapping.size() != draft.headers().size()) throw new IllegalArgumentException("字段映射无效");
        var seen = new HashSet<String>();
        var result = new ArrayList<Binding>();
        for (int index = 0; index < mapping.size(); index++) {
            String name = mapping.get(index);
            if (name == null || name.isBlank()) continue;
            var column = draft.columns().stream()
                    .filter(c -> name.equals(c.name()))
                    .findFirst()
                    .orElseThrow(() -> new IllegalArgumentException("目标字段不存在"));
            if (column.autoIncrement() || !seen.add(name)) throw new IllegalArgumentException("目标字段重复或为自增字段");
            result.add(new Binding(index, column));
        }
        if (result.isEmpty()) throw new IllegalArgumentException("至少映射一个目标字段");
        return List.copyOf(result);
    }

    private DataSourceConfig targetConfig(Target target) {
        if (target == null || !identifier(target.database()) || !identifier(target.table()))
            throw new IllegalArgumentException("请选择目标库和目标表");
        if (target.sinkId() == null || target.sinkId().isBlank()) throw new IllegalArgumentException("请选择目标数据源");
        var config = store.findDataSource(target.sinkId());
        if (config == null || !TARGET_TYPES.contains(config.type)) throw new IllegalArgumentException("不支持的 CSV 导入目标");
        return config;
    }

    private static boolean identifier(String value) {
        return value != null && value.matches("[A-Za-z0-9_]{1,128}");
    }

    private static JdbcDialect dialect(DataSourceConfig target) {
        return JdbcDialect.of("starrocks".equals(target.type) ? "mysql" : target.type);
    }

    private static Connection connect(DataSourceConfig ds) throws SQLException {
        return DriverManager.getConnection(DiagnosticService.buildJdbcUrl(ds), ds.username, ds.password);
    }

    private static String qualified(JdbcDialect dialect, Target target) {
        return dialect.quoteIdentifier(target.database()) + "." + dialect.quoteIdentifier(target.table());
    }

    private static List<Column> columns(Connection connection, DataSourceConfig ds, Target target) throws SQLException {
        var result = new ArrayList<Column>();
        try (var statement = connection.createStatement()) {
            statement.setQueryTimeout(15);
            try (var rows = statement.executeQuery("SELECT * FROM " + qualified(dialect(ds), target) + " WHERE 1=0")) {
                var metadata = rows.getMetaData();
                for (int i = 1; i <= metadata.getColumnCount(); i++)
                    result.add(new Column(
                            metadata.getColumnName(i),
                            metadata.getColumnType(i),
                            metadata.getColumnTypeName(i),
                            metadata.getPrecision(i),
                            metadata.getScale(i),
                            metadata.isAutoIncrement(i)));
            }
        }
        return List.copyOf(result);
    }

    private static String sqlState(SQLException sql) {
        return sql.getSQLState() != null && sql.getSQLState().matches("[A-Z0-9]{5}")
                ? "（SQLSTATE " + sql.getSQLState() + "）"
                : "";
    }

    static void writeRetry(Path source, Path destination, long committed) throws IOException {
        createPrivateFile(destination);
        if (committed == 0) {
            try (var out = Files.newOutputStream(destination)) {
                Files.copy(source, out);
            }
            return;
        }
        try (var parser = parse(source);
                var writer = Files.newBufferedWriter(destination, StandardCharsets.UTF_8);
                var printer = new CSVPrinter(writer, FORMAT)) {
            var rows = parser.iterator();
            printer.printRecord(rows.next());
            for (long i = 0; i < committed; i++) rows.next();
            while (rows.hasNext()) printer.printRecord(rows.next());
        }
    }

    private Path retryPath(String token) {
        return directory.resolve(token + ".retry");
    }

    private synchronized void pruneRetries() throws IOException {
        long cutoff = System.currentTimeMillis() - TimeUnit.HOURS.toMillis(24);
        int kept = 0;
        for (var batch : history()) {
            if (!batch.retryAvailable()) continue;
            var path = retryPath(batch.id());
            if (kept < 4 && batch.createdAt() > cutoff && Files.isRegularFile(path)) {
                kept++;
                continue;
            }
            Files.deleteIfExists(path);
            save(batch.withRetry(false));
        }
    }

    private static void createPrivateFile(Path file) throws IOException {
        if (file.getFileSystem().supportedFileAttributeViews().contains("posix"))
            Files.createFile(file, PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")));
        else Files.createFile(file);
    }

    private Path csv(String token) {
        return directory.resolve(token + ".csv");
    }

    private synchronized void save(Batch batch) throws IOException {
        var tmp = directory.resolve(batch.id() + ".tmp");
        try (var out = new FileOutputStream(tmp.toFile())) {
            out.write(JSON.writeValueAsBytes(batch));
            out.getFD().sync();
        }
        Files.move(
                tmp,
                directory.resolve(batch.id() + ".json"),
                StandardCopyOption.ATOMIC_MOVE,
                StandardCopyOption.REPLACE_EXISTING);
        history.put(batch.id(), batch);
    }

    private void pruneHistory() throws IOException {
        var sorted = history();
        for (int i = MAX_HISTORY; i < sorted.size(); i++) {
            var batch = sorted.get(i);
            Files.deleteIfExists(directory.resolve(batch.id() + ".json"));
            Files.deleteIfExists(retryPath(batch.id()));
            history.remove(batch.id());
        }
    }

    private synchronized void cleanDrafts() {
        try {
            pruneRetries();
        } catch (IOException e) {
            LOG.warn("Unable to prune file import retries");
        }
        long now = System.currentTimeMillis();
        var iterator = drafts.entrySet().iterator();
        while (iterator.hasNext()) {
            var entry = iterator.next();
            if (entry.getValue().until() > now) continue;
            try {
                Files.deleteIfExists(csv(entry.getKey()));
                iterator.remove();
            } catch (IOException e) {
                LOG.warn("Unable to remove expired CSV {}", entry.getKey());
            }
        }
    }

    @Override
    public void close() {
        synchronized (this) {
            executor.shutdownNow();
        }
        try {
            executor.awaitTermination(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        synchronized (this) {
            for (String token : List.copyOf(drafts.keySet())) {
                try {
                    discard(token, drafts.get(token).actor());
                } catch (IOException e) {
                    LOG.warn("Unable to remove staged CSV {}", token);
                }
            }
        }
    }
}
