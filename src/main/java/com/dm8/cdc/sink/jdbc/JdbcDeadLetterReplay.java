package com.dm8.cdc.sink.jdbc;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.flink.cdc.composer.definition.SinkDef;

/**
 * Legacy files have no comparable source ordering token. Raw replay could overwrite later rows
 * or resurrect deleted rows. Fail closed; inspect the incident and repair from authoritative source.
 */
public final class JdbcDeadLetterReplay {
    private JdbcDeadLetterReplay() {}

    public static void replay(Path file, SinkDef sink) throws IOException {
        throw new IllegalStateException(
                "Unsafe historical dead-letter replay is disabled. Use --inspect-dlq and source reconciliation, or fix the error and resume from checkpoint.");
    }

    /** Inspection performs no JDBC connection and never prints full row images or driver messages. */
    public static Map<String, Object> inspect(Path file) throws IOException {
        if (java.nio.file.Files.size(file) > 64L * 1024 * 1024) {
            throw new IOException("Dead-letter file exceeds inspection size limit");
        }
        JsonNode entry = new ObjectMapper().readTree(file.toFile());
        if (entry == null || !entry.isObject()) throw new IOException("Invalid dead-letter JSON");
        int version = entry.path("version").asInt();
        if (version != 1 && version != 2) throw new IOException("Unsupported dead-letter version");
        var report = new LinkedHashMap<String, Object>();
        for (String name : java.util.List.of(
                "version",
                "incidentId",
                "timestamp",
                "table",
                "operation",
                "sqlState",
                "vendorCode",
                "targetFingerprint",
                "schemaFingerprint",
                "primaryKeys")) {
            if (entry.has(name)) report.put(name, entry.get(name));
        }
        var keys = new LinkedHashMap<String, Object>();
        for (String image : java.util.List.of("before", "after")) {
            var values = new LinkedHashMap<String, JsonNode>();
            for (JsonNode key : entry.path("primaryKeys")) {
                var value = entry.path(image).path(key.asText());
                if (!value.isMissingNode()) values.put(key.asText(), value);
            }
            keys.put(image, values);
        }
        report.put("keys", keys);
        report.put("recoveryPolicy", version == 2 ? "FIX_AND_RESUME_CHECKPOINT" : "RECONCILE_FROM_CURRENT_SOURCE");
        return report;
    }
}
