package com.dm8.cdc.tidb;

import com.dm8.cdc.platform.model.PlatformModels.DataSourceConfig;
import com.dm8.cdc.platform.service.DiagnosticService;
import com.dm8.cdc.tidb.TiDbPipelineSourceFactory.ColumnSpec;
import com.dm8.cdc.tidb.TiDbPipelineSourceFactory.TableSpec;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/** Reads exact table names from information_schema, without treating underscores as wildcards. */
public final class TiDbSchemaCapture {
    private TiDbSchemaCapture() {}

    public static List<TableSpec> capture(DataSourceConfig source, List<String> tables) throws SQLException {
        if (!"tidb".equalsIgnoreCase(source.type) || tables == null || tables.isEmpty()) {
            throw new IllegalArgumentException("请选择 TiDB 源表");
        }
        var result = new ArrayList<TableSpec>();
        try (var conn = DriverManager.getConnection(
                        DiagnosticService.buildJdbcUrl(source), source.username, source.password);
                var columns = conn.prepareStatement(
                        """
                        SELECT COLUMN_NAME, DATA_TYPE, COLUMN_TYPE, IS_NULLABLE, NUMERIC_PRECISION, NUMERIC_SCALE
                        FROM information_schema.COLUMNS
                        WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?
                        ORDER BY ORDINAL_POSITION
                        """);
                var keys = conn.prepareStatement(
                        """
                        SELECT COLUMN_NAME
                        FROM information_schema.KEY_COLUMN_USAGE
                        WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND CONSTRAINT_NAME = 'PRIMARY'
                        ORDER BY ORDINAL_POSITION
                        """)) {
            for (String name : tables) {
                String[] parts = name.split("\\.", -1);
                if (parts.length != 2 || parts[0].isBlank() || parts[1].isBlank()) {
                    throw new IllegalArgumentException("TiDB 表名须为 database.table: " + name);
                }
                var specs = new ArrayList<ColumnSpec>();
                columns.setString(1, parts[0]);
                columns.setString(2, parts[1]);
                try (var rs = columns.executeQuery()) {
                    while (rs.next()) {
                        specs.add(column(
                                rs.getString(1),
                                rs.getString(2),
                                rs.getString(3),
                                "YES".equalsIgnoreCase(rs.getString(4)),
                                rs.getInt(5),
                                rs.getInt(6)));
                    }
                }
                var primaryKeys = new ArrayList<String>();
                keys.setString(1, parts[0]);
                keys.setString(2, parts[1]);
                try (var rs = keys.executeQuery()) {
                    while (rs.next()) primaryKeys.add(rs.getString(1));
                }
                if (specs.isEmpty() || primaryKeys.isEmpty()) {
                    throw new IllegalArgumentException("TiDB 表不存在、不可读取或缺少主键: " + name);
                }
                result.add(new TableSpec(parts[0], parts[1], List.copyOf(specs), List.copyOf(primaryKeys)));
            }
        }
        return List.copyOf(result);
    }

    static ColumnSpec column(
            String name, String dataType, String columnType, boolean nullable, int precision, int scale) {
        boolean unsigned = columnType.toLowerCase(Locale.ROOT).contains("unsigned");
        String type =
                switch (dataType.toLowerCase(Locale.ROOT)) {
                    case "tinyint" -> unsigned ? "SMALLINT" : "TINYINT";
                    case "smallint" -> unsigned ? "INT" : "SMALLINT";
                    case "mediumint" -> "INT";
                    case "int", "integer" -> unsigned ? "BIGINT" : "INT";
                    case "bigint" -> unsigned ? "DECIMAL" : "BIGINT";
                    case "decimal", "numeric" -> "DECIMAL";
                    case "char", "varchar", "tinytext", "text", "mediumtext", "longtext" -> "STRING";
                    default -> throw new IllegalArgumentException("TiDB 列 " + name + " 类型尚未支持: " + dataType);
                };
        if (type.equals("DECIMAL")) {
            if ("bigint".equalsIgnoreCase(dataType)) {
                precision = 20;
                scale = 0;
            }
            if (precision < 1 || precision > 38 || scale < 0 || scale > precision) {
                throw new IllegalArgumentException("TiDB 列 " + name + " 超出 Flink DECIMAL 精度范围");
            }
        } else {
            precision = 0;
            scale = 0;
        }
        return new ColumnSpec(name, type, nullable, precision, scale, columnType);
    }
}
