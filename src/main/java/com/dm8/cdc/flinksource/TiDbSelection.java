package com.dm8.cdc.flinksource;

import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.regex.Pattern;

/** Exact identifiers only: the same names also feed the pipeline's regex selectors. */
public final class TiDbSelection {
    private static final Pattern TABLE = Pattern.compile("[\\p{L}\\p{N}_-]{1,64}\\.[\\p{L}\\p{N}_-]{1,64}");

    private TiDbSelection() {}

    public static String database(List<String> tables) {
        if (tables == null || tables.isEmpty() || tables.size() > 100) {
            throw new IllegalArgumentException("TiDB CDC 请选择同一库中的 1 至 100 张表");
        }
        String database = null;
        var seen = new HashSet<String>();
        for (String name : tables) {
            if (name == null || !TABLE.matcher(name).matches()) {
                throw new IllegalArgumentException("TiDB CDC 源表须为明确的 库名.表名，不能包含通配符: " + name);
            }
            String schema = name.substring(0, name.indexOf('.'));
            if (database == null) database = schema;
            if (!database.equals(schema) || !seen.add(name.toLowerCase(Locale.ROOT))) {
                throw new IllegalArgumentException("TiDB CDC 须选同一库中不重复的表: " + name);
            }
        }
        return database;
    }
}
